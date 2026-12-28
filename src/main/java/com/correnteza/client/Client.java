package com.correnteza.client;

import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.Commands;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.protocol.Framing;
import com.correnteza.protocol.PayloadReader;
import com.correnteza.protocol.PayloadWriter;
import com.correnteza.storage.PartitionLog.Entry;
import com.correnteza.storage.Record;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.zip.CRC32;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

/** Cliente do broker. Uma requisição por vez em uma conexão; thread-safe. */
public final class Client implements AutoCloseable {
    public record ProduceResult(long firstOffset, long lastOffset) {}
    /** @param endOffset offset do próximo registro a ser gravado na partição */
    public record FetchResult(long endOffset, List<Record> records) {}
    public record Membership(String memberId, int generation, List<Integer> partitions) {}

    private final String host;
    private final int port;
    private final String token;
    private final SSLContext tls;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private boolean closed;

    public Client(String host, int port) throws IOException {
        this(host, port, "");
    }

    /** @param token o mesmo de CORRENTEZA_TOKEN no broker; vazio se não houver */
    public Client(String host, int port, String token) throws IOException {
        this(host, port, token, null);
    }

    /** @param tls null para conexão sem criptografia */
    public Client(String host, int port, String token, SSLContext tls) throws IOException {
        this.tls = tls;
        this.host = host;
        this.port = port;
        this.token = token;
        connect();
    }

    /** Abre outra conexão com o mesmo broker e token. */
    Client duplicate() throws IOException {
        return new Client(host, port, token, tls);
    }

    private void connect() throws IOException {
        Socket s = new Socket();
        try {
            s.connect(new InetSocketAddress(host, port), 5_000);
            s.setSoTimeout(60_000);
            s.setTcpNoDelay(true);
            if (tls != null) {
                SSLSocket secure = (SSLSocket) tls.getSocketFactory().createSocket(s, host, port, true);
                var parameters = secure.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS"); // confere o nome do certificado
                secure.setSSLParameters(parameters);
                s = secure;
                secure.startHandshake();
            }
            in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
            socket = s;
            if (!token.isEmpty()) exchange(Commands.AUTH, new PayloadWriter().putString(token));
        } catch (IOException e) {
            socket = null;
            s.close();
            throw e;
        }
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
        return produce(topic, partition, acks, batch, 0, 0);
    }

    ProduceResult produce(String topic, int partition, int acks, List<Entry> batch,
                          long producerId, int baseSequence) throws IOException {
        PayloadWriter w = new PayloadWriter()
                .putString(topic).putInt(partition).putInt(acks)
                .putLong(producerId).putInt(baseSequence).putInt(batch.size());
        for (Entry e : batch) w.putBytes(e.key()).putBytes(e.value());
        PayloadReader r = call(Commands.PRODUCE, w);
        return new ProduceResult(r.getLong(), r.getLong());
    }

    long initProducer() throws IOException {
        return call(Commands.INIT_PRODUCER, new PayloadWriter()).getLong();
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

    /** Offsets confirmados de todos os grupos: grupo → ("topico:particao" → offset). */
    public SortedMap<String, SortedMap<String, Long>> groupOffsets() throws IOException {
        PayloadReader r = call(Commands.GROUP_OFFSETS, new PayloadWriter());
        SortedMap<String, SortedMap<String, Long>> groups = new TreeMap<>();
        for (int g = r.getInt(); g > 0; g--) {
            SortedMap<String, Long> offsets = new TreeMap<>();
            groups.put(r.getString(), offsets);
            for (int n = r.getInt(); n > 0; n--) offsets.put(r.getString(), r.getLong());
        }
        return groups;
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

    /**
     * Uma falha de rede é devolvida a quem chamou (a requisição não é repetida sozinha);
     * a chamada seguinte abre uma conexão nova.
     */
    private synchronized PayloadReader call(byte cmd, PayloadWriter payload) throws IOException {
        if (closed) throw new IOException("Cliente fechado");
        if (socket == null) connect();
        try {
            return exchange(cmd, payload);
        } catch (BrokerException e) {
            throw e;
        } catch (IOException e) {
            socket.close();
            socket = null;
            throw e;
        }
    }

    private PayloadReader exchange(byte cmd, PayloadWriter payload) throws IOException {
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
    public synchronized void close() throws IOException {
        closed = true;
        if (socket != null) socket.close();
    }
}
