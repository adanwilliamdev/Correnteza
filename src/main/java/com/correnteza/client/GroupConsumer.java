package com.correnteza.client;

import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.storage.Record;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * Consumidor em grupo com entrega <b>pelo menos uma vez</b>: o offset é confirmado
 * depois que o handler processa o registro. Numa falha ou rebalanceamento, um
 * registro pode ser entregue de novo, então o handler deve ser idempotente.
 *
 * O heartbeat roda em uma thread própria, com outra conexão, então um handler lento não
 * derruba a sessão. Se um {@link #poll} não avançar por mais que {@code maxPollInterval},
 * o heartbeat para e as partições passam para outro membro.
 * {@code poll} deve ser chamado por uma só thread; {@code close} pode vir de outra.
 */
public final class GroupConsumer implements AutoCloseable {
    private final Client client;
    private final String group;
    private final String topic;
    private final Map<Integer, Long> positions = new HashMap<>();
    private volatile Client.Membership membership;
    private final Client heartbeatClient;
    private final ScheduledExecutorService heartbeats;
    private final long maxPollIntervalNanos;
    private volatile long lastProgress = System.nanoTime();
    private volatile boolean closed;

    public GroupConsumer(Client client, String group, String topic) throws IOException {
        this(client, group, topic, Duration.ofSeconds(2), Duration.ofMinutes(5));
    }

    /** @param heartbeatInterval deve ser bem menor que o timeout de sessão do broker */
    public GroupConsumer(Client client, String group, String topic,
                         Duration heartbeatInterval, Duration maxPollInterval) throws IOException {
        this.client = client;
        this.group = group;
        this.topic = topic;
        this.maxPollIntervalNanos = maxPollInterval.toNanos();
        rejoin();
        this.heartbeatClient = client.duplicate();
        this.heartbeats = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("heartbeat-" + group).factory());
        long millis = heartbeatInterval.toMillis();
        heartbeats.scheduleWithFixedDelay(this::beat, millis, millis, TimeUnit.MILLISECONDS);
    }

    private void beat() {
        if (System.nanoTime() - lastProgress > maxPollIntervalNanos) return;
        try {
            heartbeatClient.heartbeat(group, topic, membership.memberId());
        } catch (IOException | RuntimeException e) {
            // o próximo poll() detecta a sessão expirada ou o broker fora do ar
        }
    }

    /**
     * Uma rodada de consumo nas partições atribuídas.
     *
     * @param handler recebe (partição, registro)
     * @return quantos registros foram processados
     */
    public int poll(int maxWaitMillis, BiConsumer<Integer, Record> handler) throws IOException {
        if (closed) return 0;
        lastProgress = System.nanoTime();
        refresh();
        int processed = 0;
        List<Integer> partitions = membership.partitions();
        if (partitions.isEmpty()) {
            sleep(maxWaitMillis); // mais membros do que partições
            return 0;
        }
        for (int partition : partitions) {
            long position = positions.containsKey(partition)
                    ? positions.get(partition)
                    : client.fetchOffset(group, topic, partition);
            // Só faz long polling com uma partição, para uma vazia não atrasar as outras.
            int wait = partitions.size() == 1 ? maxWaitMillis : 0;
            var records = client.fetch(topic, partition, position, 1 << 20, wait).records();
            if (records.isEmpty()) continue;
            for (Record r : records) {
                handler.accept(partition, r);
                lastProgress = System.nanoTime();
            }
            long next = records.getLast().offset() + 1;
            try {
                client.commit(group, topic, partition, next,
                        membership.memberId(), membership.generation());
            } catch (BrokerException e) {
                if (e.code() != ErrorCode.REBALANCE_REQUIRED) throw e;
                positions.clear(); // o novo dono retoma do último offset confirmado
                return processed + records.size();
            }
            positions.put(partition, next);
            processed += records.size();
        }
        if (processed == 0 && partitions.size() > 1) sleep(Math.min(maxWaitMillis, 100));
        return processed;
    }

    public List<Integer> assignedPartitions() {
        return membership.partitions();
    }

    private void refresh() throws IOException {
        try {
            var current = client.heartbeat(group, topic, membership.memberId());
            if (current.generation() != membership.generation()) positions.clear();
            membership = current;
        } catch (BrokerException e) {
            if (e.code() != ErrorCode.UNKNOWN_MEMBER) throw e;
            rejoin();
        }
    }

    private void rejoin() throws IOException {
        if (closed) return;
        membership = client.joinGroup(group, topic, "");
        positions.clear();
    }

    private static void sleep(long millis) throws IOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Consumo interrompido", e);
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) return;
        closed = true;
        heartbeats.shutdownNow();
        try {
            client.leaveGroup(group, topic, membership.memberId());
        } finally {
            heartbeatClient.close();
        }
    }
}
