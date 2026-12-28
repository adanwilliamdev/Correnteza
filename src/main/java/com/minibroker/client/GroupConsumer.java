package com.minibroker.client;

import com.minibroker.protocol.BrokerException;
import com.minibroker.protocol.ErrorCode;
import com.minibroker.storage.Record;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Consumidor em grupo com entrega <b>pelo menos uma vez</b>: o offset é confirmado
 * depois que o handler processa o registro. Numa falha ou rebalanceamento, um
 * registro pode ser entregue de novo, então o handler deve ser idempotente.
 *
 * Chame {@link #poll} em laço, com intervalo menor que o timeout de sessão do broker.
 * Não é thread-safe.
 */
public final class GroupConsumer implements AutoCloseable {
    private final MiniClient client;
    private final String group;
    private final String topic;
    private final Map<Integer, Long> positions = new HashMap<>();
    private MiniClient.Membership membership;

    public GroupConsumer(MiniClient client, String group, String topic) throws IOException {
        this.client = client;
        this.group = group;
        this.topic = topic;
        rejoin();
    }

    /**
     * Uma rodada de consumo nas partições atribuídas.
     *
     * @param handler recebe (partição, registro)
     * @return quantos registros foram processados
     */
    public int poll(int maxWaitMillis, BiConsumer<Integer, Record> handler) throws IOException {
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
            for (Record r : records) handler.accept(partition, r);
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
        client.leaveGroup(group, topic, membership.memberId());
    }
}
