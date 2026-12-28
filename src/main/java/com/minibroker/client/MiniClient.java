package com.minibroker.client;

import com.minibroker.protocol.BrokerException;
import com.minibroker.protocol.Commands;
import com.minibroker.protocol.ErrorCode;
import com.minibroker.protocol.Framing;
import com.minibroker.protocol.PayloadReader;
import com.minibroker.protocol.PayloadWriter;
import com.minibroker.storage.PartitionLog.Entry;
import com.minibroker.storage.Record;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.zip.CRC32;

/** Cliente do broker. Uma requisição por vez em uma conexão; thread-safe. */
public final class MiniClient implements AutoCloseable {
    public record ProduceResult(long firstOffset, long lastOffset) {}
    /** @param endOffset offset do próximo registro a ser gravado na partição */
    public record FetchResult(long endOffset, List<Record> records) {}
    public record Membership(String memberId, int generation, List<Integer> partitions) {}

    private final Socket socket = new Socket();
    private final DataInputStream in;
    private final DataOutputStream out;

    public MiniClient(String host, int port) throws IOException {
        socket.connect(new InetSocketAddress(host, port), 5_000);
        socket.setSoTimeout(60_000);
        socket.setTcpNoDelay(true);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    /** Partição para uma chave: a mesma chave cai sempre na mesma partição. */
    public static int partitionFor(byte[] key, int partitions) {
        CRC32 crc = new CRC32();
        crc.update(key);
        return (int) (crc.getValue() % partitions);
    }

    public void createTopic(String topic, int partitions) throws IOException {
        call(Commands.CREATE_TOPIC, new PayloadWriter().putString(topic).putInt(partitions));
    }

    public SortedMap<String, Integer> listTopics() throws IOException {
        PayloadReader r = call(Commands.LIST_TOPICS, new PayloadWriter());
        SortedMap<String, Integer> topics = new TreeMap<>();
        for (int n = r.getInt(); n > 0; n--) topics.put(r.getString(), r.getInt());
        return topics;
    }

    /** @param acks 1 espera o fsync; 0 responde assim que o sistema operacional recebe */
    public ProduceResult produce(String topic, int partition, int acks, List<Entry> batch)
            throws IOException {
        PayloadWriter w = new PayloadWriter()
                .putString(topic).putInt(partition).putInt(acks).putInt(batch.size());
        for (Entry e : batch) w.putBytes(e.key()).putBytes(e.value());
        PayloadReader r = call(Commands.PRODUCE, w);
        return new ProduceResult(r.getLong(), r.getLong());
    }

    /** Envia uma mensagem de texto, escolhendo a partição pela chave. */
    public ProduceResult send(String topic, String key, String value) throws IOException {
        Integer partitions = listTopics().get(topic);
        if (partitions == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Tópico inexistente: " + topic);
        }
        byte[] k = key == null ? null : key.getBytes(StandardCharsets.UTF_8);
        int partition = k == null ? 0 : partitionFor(k, partitions);
        return produce(topic, partition, 1,
                List.of(new Entry(k, value.getBytes(StandardCharsets.UTF_8))));
    }

    /** @param maxWaitMillis quanto o broker pode segurar a resposta esperando dados */
    public FetchResult fetch(String topic, int partition, long offset, int maxBytes,
                             int maxWaitMillis) throws IOException {
        PayloadReader r = call(Commands.FETCH, new PayloadWriter()
                .putString(topic).putInt(partition).putLong(offset)
                .putInt(maxBytes).putInt(maxWaitMillis));
        long end = r.getLong();
        int n = r.getInt();
        List<Record> records = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Record record = Record.deserialize(ByteBuffer.wrap(r.getBytes()));
            if (record == null) throw new IOException("Registro corrompido na resposta");
            records.add(record);
        }
        return new FetchResult(end, records);
    }

    /** Commit sem consumer group ativo (consumidor manual). */
    public void commit(String group, String topic, int partition, long offset) throws IOException {
        commit(group, topic, partition, offset, "", 0);
    }

    void commit(String group, String topic, int partition, long offset,
                String memberId, int generation) throws IOException {
        call(Commands.COMMIT_OFFSET, new PayloadWriter()
                .putString(group).putString(topic).putInt(partition).putLong(offset)
                .putString(memberId).putInt(generation));
    }

    public long fetchOffset(String group, String topic, int partition) throws IOException {
        return call(Commands.FETCH_OFFSET, new PayloadWriter()
                .putString(group).putString(topic).putInt(partition)).getLong();
    }

    public Membership joinGroup(String group, String topic, String memberId) throws IOException {
        return membership(call(Commands.JOIN_GROUP,
                new PayloadWriter().putString(group).putString(topic).putString(memberId)));
    }

    public Membership heartbeat(String group, String topic, String memberId) throws IOException {
        return membership(call(Commands.HEARTBEAT,
                new PayloadWriter().putString(group).putString(topic).putString(memberId)));
    }

    public void leaveGroup(String group, String topic, String memberId) throws IOException {
        call(Commands.LEAVE_GROUP,
                new PayloadWriter().putString(group).putString(topic).putString(memberId));
    }

    private static Membership membership(PayloadReader r) {
        String id = r.getString();
        int generation = r.getInt();
        int n = r.getCount(4);
        List<Integer> partitions = new ArrayList<>(n);
        for (int i = 0; i < n; i++) partitions.add(r.getInt());
        return new Membership(id, generation, partitions);
    }

    private synchronized PayloadReader call(byte cmd, PayloadWriter payload) throws IOException {
        Framing.writeFrame(out, cmd, payload.toByteArray());
        int length = in.readInt();
        if (length < 1 || length > Framing.MAX_FRAME) throw new IOException("Frame inválido: " + length);
        byte status = in.readByte();
        byte[] body = new byte[length - 1];
        in.readFully(body);
        PayloadReader reader = new PayloadReader(ByteBuffer.wrap(body));
        if (status != Commands.OK) {
            throw new BrokerException(ErrorCode.fromWire(reader.getShort()), reader.getString());
        }
        return reader;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
