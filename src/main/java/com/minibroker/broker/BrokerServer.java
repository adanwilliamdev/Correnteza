package com.minibroker.broker;

import com.minibroker.consumer.GroupCoordinator;
import com.minibroker.protocol.BrokerException;
import com.minibroker.protocol.Commands;
import com.minibroker.protocol.ErrorCode;
import com.minibroker.protocol.Framing;
import com.minibroker.protocol.PayloadReader;
import com.minibroker.protocol.PayloadWriter;
import com.minibroker.storage.OffsetStore;
import com.minibroker.storage.PartitionLog;
import com.minibroker.storage.TopicStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Servidor TCP: uma virtual thread por conexão.
 *
 * Backpressure em dois níveis: limite de conexões e orçamento de bytes em voo,
 * reservado antes de alocar memória para o frame.
 */
public final class BrokerServer implements AutoCloseable {
    private static final long RESERVE_WAIT_MILLIS = 1_000;

    private final BrokerConfig config;
    private final FileChannel lockChannel;
    private final TopicStore topics;
    private final OffsetStore offsets;
    private final RequestHandler handler;
    private final Metrics metrics = new Metrics();
    private final Semaphore connections;
    private final Semaphore inFlight;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("retention").factory());
    private ServerSocket server;
    private MetricsServer metricsServer;
    private volatile boolean running;

    public BrokerServer(BrokerConfig config) throws IOException {
        this.config = config;
        Files.createDirectories(config.dataDir());
        this.lockChannel = lockDataDir(config);
        this.topics = new TopicStore(config.dataDir().resolve("topics"), config.log());
        this.offsets = new OffsetStore(config.dataDir().resolve("offsets"));
        this.handler = new RequestHandler(topics, offsets,
                new GroupCoordinator(config.sessionTimeoutMillis(), System::currentTimeMillis), metrics);
        this.connections = new Semaphore(config.maxConnections());
        this.inFlight = new Semaphore(config.maxInFlightBytes());
    }

    /** Impede dois brokers gravando no mesmo diretório, o que corromperia os logs. */
    private static FileChannel lockDataDir(BrokerConfig config) throws IOException {
        FileChannel ch = FileChannel.open(config.dataDir().resolve(".lock"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock lock = null;
        try {
            lock = ch.tryLock();
        } catch (java.nio.channels.OverlappingFileLockException e) {
            // mesmo processo
        }
        if (lock == null) {
            ch.close();
            throw new IOException("Diretório de dados em uso por outro broker: " + config.dataDir());
        }
        return ch;
    }

    public void start() throws IOException {
        server = new ServerSocket();
        server.bind(new InetSocketAddress(config.host(), config.port()));
        if (config.metricsPort() >= 0) {
            metricsServer = new MetricsServer(config.host(), config.metricsPort(), this::renderMetrics);
        }
        running = true;
        maintenance.scheduleWithFixedDelay(() -> {
            try {
                topics.enforceRetention();
            } catch (IOException | RuntimeException e) {
                System.err.println("Falha na retenção: " + e.getMessage());
            }
        }, 30, 30, TimeUnit.SECONDS);
        Thread.ofPlatform().name("accept-loop").start(this::acceptLoop);
    }

    public int port() {
        return server.getLocalPort();
    }

    public int metricsPort() {
        return metricsServer == null ? -1 : metricsServer.port();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                if (!connections.tryAcquire()) {
                    reject(s);
                    continue;
                }
                sockets.add(s);
                workers.execute(() -> serve(s));
            } catch (IOException | RuntimeException e) {
                if (running) System.err.println("Erro no accept: " + e.getMessage());
            }
        }
    }

    private void reject(Socket s) {
        metrics.rejectedConnections.increment();
        try (s; var out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            writeError(out, ErrorCode.BACKPRESSURE, "Limite de conexões atingido");
        } catch (IOException ignored) {
            // o cliente já foi embora
        }
    }

    private void serve(Socket socket) {
        try (socket;
             var in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            socket.setSoTimeout(config.idleTimeoutMillis());
            socket.setTcpNoDelay(true);
            while (running) {
                int length = in.readInt();
                if (length < 1 || length > config.maxRequestBytes()) {
                    writeError(out, ErrorCode.INVALID_REQUEST, "Tamanho de frame inválido: " + length);
                    return; // não há como ressincronizar o stream
                }
                if (!inFlight.tryAcquire(length, RESERVE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                    in.skipNBytes(length);
                    writeError(out, ErrorCode.BACKPRESSURE, "Broker sobrecarregado; tente de novo");
                    continue;
                }
                byte[] frame;
                try {
                    frame = new byte[length];
                    in.readFully(frame);
                } catch (IOException | RuntimeException e) {
                    inFlight.release(length);
                    throw e;
                }
                process(frame, out);
            }
        } catch (IOException e) {
            // conexão encerrada ou ociosa
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            sockets.remove(socket);
            connections.release();
        }
    }

    /** Executa o comando, libera o orçamento e só então responde. */
    private void process(byte[] frame, DataOutputStream out) throws IOException, InterruptedException {
        byte[] response = null;
        ErrorCode error = null;
        String message = null;
        try {
            var payload = new PayloadReader(ByteBuffer.wrap(frame, 1, frame.length - 1).slice());
            response = handler.handle(frame[0], payload);
        } catch (BrokerException e) {
            error = e.code();
            message = e.getMessage();
        } catch (IllegalArgumentException e) {
            error = ErrorCode.INVALID_REQUEST;
            message = e.getMessage();
        } catch (IOException | RuntimeException e) {
            if (running) System.err.println("Erro interno: " + e);
            error = ErrorCode.INTERNAL;
            message = "Erro interno do broker";
        } finally {
            inFlight.release(frame.length);
        }
        if (error == null) {
            Framing.writeFrame(out, Commands.OK, response);
        } else {
            writeError(out, error, message);
        }
    }

    private void writeError(DataOutputStream out, ErrorCode code, String message) throws IOException {
        metrics.requestErrors.increment();
        Framing.writeFrame(out, Commands.ERROR,
                new PayloadWriter().putShort(code.ordinal()).putString(message).toByteArray());
    }

    private String renderMetrics() {
        StringBuilder sb = new StringBuilder();
        sb.append("minibroker_records_produced_total ").append(metrics.recordsProduced.sum()).append('\n');
        sb.append("minibroker_records_fetched_total ").append(metrics.recordsFetched.sum()).append('\n');
        sb.append("minibroker_request_errors_total ").append(metrics.requestErrors.sum()).append('\n');
        sb.append("minibroker_rejected_connections_total ")
                .append(metrics.rejectedConnections.sum()).append('\n');
        sb.append("minibroker_active_connections ").append(sockets.size()).append('\n');
        sb.append("minibroker_append_seconds_sum ").append(metrics.appendNanos.sum() / 1e9).append('\n');
        sb.append("minibroker_append_seconds_count ").append(metrics.appendBatches.sum()).append('\n');
        topics.list().forEach((topic, partitions) -> {
            for (int p = 0; p < partitions; p++) {
                sb.append("minibroker_partition_end_offset{topic=\"").append(topic)
                        .append("\",partition=\"").append(p).append("\"} ")
                        .append(topics.log(topic, p).endOffset()).append('\n');
            }
        });
        offsets.snapshot().forEach((group, byPartition) -> byPartition.forEach((key, committed) -> {
            int i = key.lastIndexOf(':');
            String topic = key.substring(0, i);
            int partition = Integer.parseInt(key.substring(i + 1));
            PartitionLog log = topics.log(topic, partition);
            if (log == null) return;
            sb.append("minibroker_consumer_lag{group=\"").append(group)
                    .append("\",topic=\"").append(topic)
                    .append("\",partition=\"").append(partition).append("\"} ")
                    .append(log.endOffset() - committed).append('\n');
        }));
        return sb.toString();
    }

    @Override
    public void close() throws IOException {
        running = false;
        maintenance.shutdownNow();
        if (server != null) server.close();
        if (metricsServer != null) metricsServer.close();
        for (Socket s : sockets) s.close();
        // Fechar os logs acorda os long polls; depois esperamos os workers saírem.
        topics.close();
        workers.close();
        lockChannel.close();
    }
}
