package com.correnteza.client;

import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.storage.PartitionLog.Entry;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;

/**
 * Produtor idempotente: se a conexão cair antes da resposta, ele reconecta e reenvia
 * com o mesmo número de sequência, e o broker não grava duas vezes.
 *
 * A garantia vale dentro de uma instância. Se todas as tentativas falharem, não dá para
 * saber se o lote foi gravado; reenviar pela aplicação pode duplicar.
 */
public final class Producer implements AutoCloseable {
    private static final int ATTEMPTS = 5;

    private final String host;
    private final int port;
    private final String token;
    private final SSLContext tls;
    private final Map<String, Integer> sequences = new HashMap<>();
    private final Map<String, Integer> partitionCounts = new HashMap<>();
    private Client client;
    private long producerId;
    private int roundRobin;

    public Producer(String host, int port) {
        this(host, port, "");
    }

    public Producer(String host, int port, String token) {
        this(host, port, token, null);
    }

    /** @param tls null para conexão sem criptografia */
    public Producer(String host, int port, String token, SSLContext tls) {
        this.tls = tls;
        this.host = host;
        this.port = port;
        this.token = token;
    }

    /** Envia texto ({@code value} null apaga a chave em tópicos compactados). A mesma chave vai sempre para a mesma partição; sem chave, alterna. */
    public synchronized Client.ProduceResult send(String topic, String key, String value)
            throws IOException {
        int partitions = partitionCount(topic);
        byte[] k = key == null ? null : key.getBytes(StandardCharsets.UTF_8);
        int partition = k == null
                ? Math.floorMod(roundRobin++, partitions)
                : Client.partitionFor(k, partitions);
        return send(topic, partition, List.of(new Entry(k, value == null ? null : value.getBytes(StandardCharsets.UTF_8))));
    }

    private int partitionCount(String topic) throws IOException {
        Integer cached = partitionCounts.get(topic);
        if (cached != null) return cached;
        IOException failure = null;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            if (attempt > 0) backOff(attempt);
            try {
                Integer count = connection().listTopics().get(topic);
                if (count == null) {
                    throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Tópico inexistente: " + topic);
                }
                partitionCounts.put(topic, count);
                return count;
            } catch (BrokerException e) {
                if (e.code() != ErrorCode.BACKPRESSURE) throw e;
                failure = e;
                disconnect();
            } catch (IOException e) {
                failure = e;
                disconnect();
            }
        }
        throw failure;
    }

    /** Envia um lote para uma partição, aguardando o fsync. */
    public synchronized Client.ProduceResult send(String topic, int partition, List<Entry> batch)
            throws IOException {
        IOException failure = null;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            if (attempt > 0) backOff(attempt);
            try {
                Client c = connection();
                String key = topic + ":" + partition;
                int sequence = sequences.getOrDefault(key, 0);
                var result = c.produce(topic, partition, 1, batch, producerId, sequence);
                sequences.put(key, sequence + batch.size());
                return result;
            } catch (BrokerException e) {
                if (e.code() != ErrorCode.BACKPRESSURE) {
                    // Num erro interno o lote pode ter sido gravado: não reaproveite a sequência.
                    resetIdentity();
                    throw e;
                }
                failure = e;
                disconnect();
            } catch (IOException e) {
                failure = e;
                disconnect();
            }
        }
        // Resultado desconhecido: começa uma identidade nova, para o próximo envio não
        // reaproveitar sequências e ser descartado como se fosse repetido.
        resetIdentity();
        throw failure;
    }

    private void resetIdentity() {
        disconnect();
        producerId = 0;
        sequences.clear();
    }

    private Client connection() throws IOException {
        if (client == null) {
            Client c = new Client(host, port, token, tls);
            try {
                if (producerId == 0) producerId = c.initProducer();
            } catch (IOException e) {
                c.close();
                throw e;
            }
            client = c;
        }
        return client;
    }

    private void disconnect() {
        if (client == null) return;
        try {
            client.close();
        } catch (IOException ignored) {
            // a conexão já estava quebrada
        }
        client = null;
    }

    private static void backOff(int attempt) throws IOException {
        try {
            Thread.sleep(100L << attempt);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Envio interrompido", e);
        }
    }

    @Override
    public synchronized void close() {
        disconnect();
    }
}
