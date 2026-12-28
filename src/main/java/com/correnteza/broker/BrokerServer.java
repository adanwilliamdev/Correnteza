package com.correnteza.broker;

import com.correnteza.consumer.GroupCoordinator;
import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.Commands;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.protocol.Framing;
import com.correnteza.protocol.PayloadReader;
import com.correnteza.protocol.PayloadWriter;
import com.correnteza.storage.OffsetStore;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.TopicStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import javax.net.ssl.SSLSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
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
    private static final int MAX_UNAUTHENTICATED_FRAME = 1024;

    private static final System.Logger LOG = System.getLogger(BrokerServer.class.getName());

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
    /** Derruba conexões que não leem a resposta no prazo. */
    private final ScheduledThreadPoolExecutor watchdog = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("watchdog").factory());
    private ServerSocket server;
    private Thread acceptThread;
    private Replicator replicator;
    private MetricsServer metricsServer;
    private volatile boolean running;

    public BrokerServer(BrokerConfig config) throws IOException {
        this.config = config;
        Files.createDirectories(config.dataDir());
        this.lockChannel = lockDataDir(config);
        this.topics = new TopicStore(config.dataDir().resolve("topics"), config.log(),
                config.compactedTopics());
        this.offsets = new OffsetStore(config.dataDir().resolve("offsets"));
        offsets.clamp((topic, partition) -> {
            PartitionLog log = topics.log(topic, partition);
            return log == null ? -1 : log.endOffset();
        });
        watchdog.setRemoveOnCancelPolicy(true);
        this.handler = new RequestHandler(topics, offsets,
                new GroupCoordinator(config.sessionTimeoutMillis(), System::currentTimeMillis), metrics,
                config.maxInFlightBytes(), config.replica() != null);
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
            metricsServer = new MetricsServer(config.host(), config.metricsPort(), config.token(), config.tls(),
                    this::renderMetrics, this::renderStatus);
        }
        running = true;
        maintenance.scheduleWithFixedDelay(() -> {
            try {
                topics.enforceRetention();
            } catch (IOException | RuntimeException e) {
                LOG.log(System.Logger.Level.ERROR, "Falha na retenção", e);
            }
        }, 30, 30, TimeUnit.SECONDS);
        if (config.replica() != null) {
            replicator = new Replicator(config.replica(), config.token(), topics, offsets);
        }
        maintenance.scheduleWithFixedDelay(() -> {
            try {
                topics.compact();
            } catch (IOException | RuntimeException e) {
                LOG.log(System.Logger.Level.ERROR, "Falha na compactação", e);
            }
        }, 30, 30, TimeUnit.SECONDS);
        acceptThread = Thread.ofPlatform().name("accept-loop").start(this::acceptLoop);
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
                if (running) LOG.log(System.Logger.Level.ERROR, "Erro no accept", e);
            }
        }
    }

    private void reject(Socket s) {
        metrics.rejectedConnections.increment();
        if (config.tls() != null) {
            // Responder exigiria um handshake, que travaria a thread de accept.
            try {
                s.close();
            } catch (IOException ignored) {
                // o cliente já foi embora
            }
            return;
        }
        try (s; var out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            writeError(out, ErrorCode.BACKPRESSURE, "Limite de conexões atingido");
        } catch (IOException ignored) {
            // o cliente já foi embora
        }
    }

    /** O socket original é o que o watchdog e o close() derrubam, mesmo com TLS por cima. */
    private Socket secure(Socket raw) throws IOException {
        if (config.tls() == null) return raw;
        raw.setSoTimeout(config.requestTimeoutMillis()); // prazo do handshake
        SSLSocket tls = (SSLSocket) config.tls().getSocketFactory().createSocket(raw, null, true);
        tls.startHandshake();
        return tls;
    }

    private void serve(Socket raw) {
        try (raw;
             var socket = secure(raw);
             var in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            socket.setSoTimeout(config.idleTimeoutMillis());
            socket.setTcpNoDelay(true);
            boolean authenticated = config.token().isEmpty();
            while (running) {
                socket.setSoTimeout(config.idleTimeoutMillis()); // entre requisições
                int length = in.readInt();
                long deadline = System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(config.requestTimeoutMillis());
                int limit = authenticated ? config.maxRequestBytes() : MAX_UNAUTHENTICATED_FRAME;
                if (length < 1 || length > limit) {
                    writeError(out, ErrorCode.INVALID_REQUEST, "Tamanho de frame inválido: " + length);
                    return; // não há como ressincronizar o stream
                }
                if (!inFlight.tryAcquire(length, RESERVE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                    receive(socket, in, null, length, deadline);
                    writeError(out, ErrorCode.BACKPRESSURE, "Broker sobrecarregado; tente de novo");
                    continue;
                }
                byte[] frame;
                try {
                    frame = new byte[length];
                    receive(socket, in, frame, length, deadline);
                } catch (IOException | RuntimeException e) {
                    inFlight.release(length);
                    throw e;
                }
                if (!authenticated) {
                    inFlight.release(length);
                    if (!authenticate(frame)) {
                        writeError(out, ErrorCode.UNAUTHORIZED, "Token ausente ou inválido");
                        return;
                    }
                    authenticated = true;
                    Framing.writeFrame(out, Commands.OK, new byte[0]);
                } else if (frame[0] == Commands.AUTH) {
                    inFlight.release(length); // cliente com token, broker sem autenticação
                    Framing.writeFrame(out, Commands.OK, new byte[0]);
                } else {
                    process(raw, frame, out);
                }
            }
        } catch (IOException e) {
            // conexão encerrada ou ociosa
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            sockets.remove(raw);
            connections.release();
        }
    }

    /**
     * Lê {@code length} bytes até o prazo. O timeout do socket sozinho não basta: ele vale
     * por leitura, e um cliente que manda um byte de vez em quando nunca o estoura.
     * Com {@code target} nulo, os bytes são descartados.
     */
    private static void receive(Socket socket, DataInputStream in, byte[] target, int length,
                                long deadline) throws IOException {
        byte[] scratch = target == null ? new byte[8192] : null;
        for (int read = 0; read < length; ) {
            long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (left <= 0) throw new SocketTimeoutException("Prazo da requisição esgotado");
            socket.setSoTimeout((int) Math.min(left, Integer.MAX_VALUE));
            int n = target != null
                    ? in.read(target, read, length - read)
                    : in.read(scratch, 0, Math.min(scratch.length, length - read));
            if (n < 0) throw new EOFException();
            read += n;
        }
    }

    private boolean authenticate(byte[] frame) {
        if (frame[0] != Commands.AUTH) return false;
        try {
            var in = new PayloadReader(ByteBuffer.wrap(frame, 1, frame.length - 1).slice());
            // Comparação em tempo constante, para não revelar o token pelo tempo de resposta.
            return MessageDigest.isEqual(in.getString().getBytes(StandardCharsets.UTF_8),
                    config.token().getBytes(StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** Executa o comando, libera o orçamento do frame e só então responde. */
    private void process(Socket socket, byte[] frame, DataOutputStream out) throws IOException, InterruptedException {
        var reservation = new RequestHandler.Reservation();
        byte[] response = null;
        ErrorCode error = null;
        String message = null;
        try {
            var payload = new PayloadReader(ByteBuffer.wrap(frame, 1, frame.length - 1).slice());
            response = handler.handle(frame[0], payload, reservation);
        } catch (BrokerException e) {
            error = e.code();
            message = e.getMessage();
        } catch (IllegalArgumentException e) {
            error = ErrorCode.INVALID_REQUEST;
            message = e.getMessage();
        } catch (IOException | RuntimeException e) {
            if (running) LOG.log(System.Logger.Level.ERROR, "Erro interno", e);
            error = ErrorCode.INTERNAL;
            message = "Erro interno do broker";
        } finally {
            inFlight.release(frame.length);
        }
        var timeout = watchdog.schedule(() -> {
            try {
                socket.close();
            } catch (IOException ignored) {
                // já fechado
            }
        }, config.requestTimeoutMillis(), TimeUnit.MILLISECONDS);
        try (reservation) {
            if (error == null) {
                Framing.writeFrame(out, Commands.OK, response);
            } else {
                writeError(out, error, message);
            }
        } finally {
            timeout.cancel(false);
        }
    }

    private void writeError(DataOutputStream out, ErrorCode code, String message) throws IOException {
        metrics.requestErrors.increment();
        Framing.writeFrame(out, Commands.ERROR,
                new PayloadWriter().putShort(code.ordinal()).putString(message).toByteArray());
    }

    private String renderMetrics() {
        StringBuilder sb = new StringBuilder();
        sb.append("correnteza_records_produced_total ").append(metrics.recordsProduced.sum()).append('\n');
        sb.append("correnteza_records_fetched_total ").append(metrics.recordsFetched.sum()).append('\n');
        sb.append("correnteza_duplicate_records_total ").append(metrics.duplicates.sum()).append('\n');
        sb.append("correnteza_request_errors_total ").append(metrics.requestErrors.sum()).append('\n');
        sb.append("correnteza_rejected_connections_total ")
                .append(metrics.rejectedConnections.sum()).append('\n');
        sb.append("correnteza_active_connections ").append(sockets.size()).append('\n');
        sb.append("correnteza_append_seconds_sum ").append(metrics.appendNanos.sum() / 1e9).append('\n');
        sb.append("correnteza_append_seconds_count ").append(metrics.appendBatches.sum()).append('\n');
        topics.list().forEach((topic, partitions) -> {
            for (int p = 0; p < partitions; p++) {
                sb.append("correnteza_partition_end_offset{topic=\"").append(topic)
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
            sb.append("correnteza_consumer_lag{group=\"").append(group)
                    .append("\",topic=\"").append(topic)
                    .append("\",partition=\"").append(partition).append("\"} ")
                    .append(log.endOffset() - committed).append('\n');
        }));
        return sb.toString();
    }

    /** JSON do painel. Os nomes são validados, então não precisam de escape. */
    private String renderStatus() {
        StringJoiner topicList = new StringJoiner(",", "[", "]");
        topics.list().forEach((name, count) -> {
            StringJoiner partitions = new StringJoiner(",", "[", "]");
            for (int p = 0; p < count; p++) {
                PartitionLog log = topics.log(name, p);
                partitions.add("{\"start\":" + log.startOffset() + ",\"end\":" + log.endOffset() + "}");
            }
            topicList.add("{\"name\":\"" + name + "\",\"partitions\":" + partitions + "}");
        });
        StringJoiner lags = new StringJoiner(",", "[", "]");
        offsets.snapshot().forEach((group, byPartition) -> byPartition.forEach((key, committed) -> {
            int i = key.lastIndexOf(':');
            String topic = key.substring(0, i);
            int partition = Integer.parseInt(key.substring(i + 1));
            PartitionLog log = topics.log(topic, partition);
            if (log == null) return;
            lags.add("{\"group\":\"" + group + "\",\"topic\":\"" + topic + "\",\"partition\":"
                    + partition + ",\"committed\":" + committed + ",\"lag\":"
                    + Math.max(0, log.endOffset() - committed) + "}");
        }));
        return "{\"produced\":" + metrics.recordsProduced.sum()
                + ",\"fetched\":" + metrics.recordsFetched.sum()
                + ",\"duplicates\":" + metrics.duplicates.sum()
                + ",\"errors\":" + metrics.requestErrors.sum()
                + ",\"connections\":" + sockets.size()
                + ",\"topics\":" + topicList + ",\"groups\":" + lags + "}";
    }

    @Override
    public void close() throws IOException {
        running = false;
        maintenance.shutdownNow();
        if (replicator != null) replicator.close();
        if (server != null) server.close();
        // A porta só é liberada de fato quando o accept termina.
        if (acceptThread != null) {
            try {
                acceptThread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (metricsServer != null) metricsServer.close();
        for (Socket s : sockets) s.close();
        // Fechar os logs acorda os long polls; depois esperamos os workers saírem.
        topics.close();
        workers.close();
        watchdog.shutdownNow();
        lockChannel.close();
    }
}
