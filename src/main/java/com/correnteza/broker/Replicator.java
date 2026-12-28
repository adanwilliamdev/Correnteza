package com.correnteza.broker;

import com.correnteza.client.Client;
import com.correnteza.storage.OffsetStore;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.Record;
import com.correnteza.storage.TopicStore;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * Copia tópicos, registros e offsets do líder. A replicação é assíncrona: o líder não
 * espera o seguidor, então o que foi gravado pouco antes de ele cair pode não ter chegado.
 */
final class Replicator implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(Replicator.class.getName());
    private static final int FETCH_BYTES = 1 << 20;

    private final BrokerConfig.Replica leader;
    private final String token;
    private final TopicStore topics;
    private final OffsetStore offsets;
    private final Thread thread;
    private volatile boolean running = true;
    private String lastError = "";

    Replicator(BrokerConfig.Replica leader, String token, TopicStore topics, OffsetStore offsets) {
        this.leader = leader;
        this.token = token;
        this.topics = topics;
        this.offsets = offsets;
        this.thread = Thread.ofPlatform().daemon().name("replicator").start(this::run);
    }

    private void run() {
        Client client = null;
        while (running) {
            boolean copied = false;
            try {
                if (client == null) client = new Client(leader.host(), leader.port(), token, leader.tls());
                copied = sync(client);
                lastError = "";
            } catch (IOException | RuntimeException e) {
                String message = String.valueOf(e.getMessage());
                if (running && !message.equals(lastError)) { // não repete o mesmo aviso sem parar
                    LOG.log(System.Logger.Level.WARNING, "Falha na replicação: " + message);
                    lastError = message;
                }
            }
            if (!copied) {
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    break;
                }
            }
        }
        if (client != null) {
            try {
                client.close();
            } catch (IOException ignored) {
                // encerrando
            }
        }
    }

    /** @return true se chegou algum registro novo */
    private boolean sync(Client client) throws IOException {
        // Lidos antes dos registros, para os offsets não ficarem à frente da cópia.
        var groups = client.groupOffsets();
        boolean copied = false;
        IOException failure = null; // uma partição com problema não para as outras
        for (var topic : client.listTopics().entrySet()) {
            topics.create(topic.getKey(), topic.getValue());
            for (int p = 0; p < topic.getValue() && running; p++) {
                try {
                    copied |= copy(client, topic.getKey(), p);
                } catch (IOException e) {
                    failure = e;
                }
            }
        }
        for (var group : groups.entrySet()) {
            for (var entry : group.getValue().entrySet()) {
                int i = entry.getKey().lastIndexOf(':');
                String topic = entry.getKey().substring(0, i);
                int partition = Integer.parseInt(entry.getKey().substring(i + 1));
                PartitionLog log = topics.log(topic, partition);
                if (log == null) continue;
                long offset = Math.min(entry.getValue(), log.endOffset());
                if (offset != offsets.fetch(group.getKey(), topic, partition)) {
                    offsets.commit(group.getKey(), topic, partition, offset);
                }
            }
        }
        if (failure != null) throw failure;
        return copied;
    }

    private boolean copy(Client client, String topic, int partition) throws IOException {
        PartitionLog log = topics.log(topic, partition);
        long end = log.endOffset();
        // Relê o último registro local para conferir que os dois logs são o mesmo.
        List<Record> mine = end == 0 ? List.of() : log.read(end - 1, 1);
        var fetched = client.fetch(topic, partition, mine.isEmpty() ? end : end - 1, FETCH_BYTES, 0);
        List<Record> records = fetched.records();
        boolean diverged = fetched.endOffset() < end;
        if (!mine.isEmpty() && !records.isEmpty() && records.getFirst().offset() == end - 1) {
            diverged |= !Arrays.equals(mine.getFirst().serialize(), records.getFirst().serialize());
        }
        if (diverged) {
            throw new IOException("Log de " + topic + "/" + partition
                    + " divergiu do líder; apague o diretório de dados do seguidor");
        }
        List<Record> fresh = records.stream().filter(r -> r.offset() >= end).toList();
        if (fresh.isEmpty()) return false;
        log.appendReplica(fresh);
        return true;
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
