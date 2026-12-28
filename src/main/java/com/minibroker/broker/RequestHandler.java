package com.minibroker.broker;

import com.minibroker.consumer.GroupCoordinator;
import com.minibroker.protocol.BrokerException;
import com.minibroker.protocol.Commands;
import com.minibroker.protocol.ErrorCode;
import com.minibroker.protocol.PayloadReader;
import com.minibroker.protocol.PayloadWriter;
import com.minibroker.storage.Names;
import com.minibroker.storage.OffsetStore;
import com.minibroker.storage.PartitionLog;
import com.minibroker.storage.Record;
import com.minibroker.storage.TopicStore;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Executa um comando e devolve o payload da resposta. Não conhece sockets. */
final class RequestHandler {
    static final int MAX_FETCH_BYTES = 8 << 20;
    static final int MAX_WAIT_MILLIS = 30_000;

    private final TopicStore topics;
    private final OffsetStore offsets;
    private final GroupCoordinator groups;
    private final Metrics metrics;

    RequestHandler(TopicStore topics, OffsetStore offsets, GroupCoordinator groups, Metrics metrics) {
        this.topics = topics;
        this.offsets = offsets;
        this.groups = groups;
        this.metrics = metrics;
    }

    byte[] handle(byte cmd, PayloadReader in) throws IOException, InterruptedException {
        return switch (cmd) {
            case Commands.PRODUCE -> produce(in);
            case Commands.FETCH -> fetch(in);
            case Commands.COMMIT_OFFSET -> commit(in);
            case Commands.FETCH_OFFSET -> fetchOffset(in);
            case Commands.CREATE_TOPIC -> createTopic(in);
            case Commands.LIST_TOPICS -> listTopics();
            case Commands.JOIN_GROUP -> join(in);
            case Commands.HEARTBEAT -> heartbeat(in);
            case Commands.LEAVE_GROUP -> leave(in);
            default -> throw new BrokerException(ErrorCode.INVALID_REQUEST, "Comando desconhecido: " + cmd);
        };
    }

    private byte[] produce(PayloadReader in) throws IOException {
        String topic = in.getString();
        int partition = in.getInt();
        int acks = in.getInt();
        if (acks != 0 && acks != 1) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "acks deve ser 0 ou 1");
        }
        int count = in.getCount(8);
        // O lote inteiro é validado antes de gravar qualquer registro.
        List<PartitionLog.Entry> batch = new ArrayList<>(count);
        for (int i = 0; i < count; i++) batch.add(new PartitionLog.Entry(in.getBytes(), in.getBytes()));
        PartitionLog log = log(topic, partition);

        long t0 = System.nanoTime();
        long base = log.append(batch, acks == 1);
        metrics.appendNanos.add(System.nanoTime() - t0);
        metrics.appendBatches.increment();
        metrics.recordsProduced.add(count);
        log.enforceRetention();
        return new PayloadWriter().putLong(base).putLong(base + count - 1).toByteArray();
    }

    private byte[] fetch(PayloadReader in) throws IOException, InterruptedException {
        String topic = in.getString();
        int partition = in.getInt();
        long offset = in.getLong();
        int maxBytes = in.getInt();
        int maxWait = in.getInt();
        if (offset < 0 || maxBytes <= 0 || maxWait < 0) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "offset, maxBytes ou maxWait inválido");
        }
        PartitionLog log = log(topic, partition);
        if (maxWait > 0) log.awaitOffset(offset, Math.min(maxWait, MAX_WAIT_MILLIS));
        List<Record> records = log.read(offset, Math.min(maxBytes, MAX_FETCH_BYTES));
        metrics.recordsFetched.add(records.size());
        PayloadWriter out = new PayloadWriter().putLong(log.endOffset()).putInt(records.size());
        for (Record r : records) out.putBytes(r.serialize());
        return out.toByteArray();
    }

    private byte[] commit(PayloadReader in) throws IOException {
        String group = Names.validate(in.getString());
        String topic = in.getString();
        int partition = in.getInt();
        long offset = in.getLong();
        String memberId = in.getString();
        int generation = in.getInt();
        PartitionLog log = log(topic, partition);
        if (offset < 0 || offset > log.endOffset()) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "Offset fora do log: " + offset);
        }
        if (!groups.canCommit(group, topic, partition, memberId, generation,
                topics.partitionCount(topic))) {
            throw new BrokerException(ErrorCode.REBALANCE_REQUIRED,
                    "A partição não pertence mais a este membro");
        }
        offsets.commit(group, topic, partition, offset);
        return new byte[0];
    }

    private byte[] fetchOffset(PayloadReader in) throws BrokerException {
        String group = Names.validate(in.getString());
        String topic = in.getString();
        int partition = in.getInt();
        log(topic, partition);
        return new PayloadWriter().putLong(offsets.fetch(group, topic, partition)).toByteArray();
    }

    private byte[] createTopic(PayloadReader in) throws IOException {
        topics.create(in.getString(), in.getInt());
        return new byte[0];
    }

    private byte[] listTopics() {
        var list = topics.list();
        PayloadWriter out = new PayloadWriter().putInt(list.size());
        list.forEach((name, partitions) -> out.putString(name).putInt(partitions));
        return out.toByteArray();
    }

    private byte[] join(PayloadReader in) throws BrokerException {
        String group = Names.validate(in.getString());
        String topic = in.getString();
        String memberId = in.getString();
        if (!memberId.isEmpty()) Names.validate(memberId);
        return assignment(groups.join(group, topic, memberId, partitions(topic)));
    }

    private byte[] heartbeat(PayloadReader in) throws BrokerException {
        String group = in.getString();
        String topic = in.getString();
        String memberId = in.getString();
        var a = groups.heartbeat(group, topic, memberId, partitions(topic));
        if (a == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_MEMBER, "Sessão expirada; entre no grupo de novo");
        }
        return assignment(a);
    }

    private byte[] leave(PayloadReader in) {
        groups.leave(in.getString(), in.getString(), in.getString());
        return new byte[0];
    }

    private static byte[] assignment(GroupCoordinator.Assignment a) {
        PayloadWriter out = new PayloadWriter()
                .putString(a.memberId()).putInt(a.generation()).putInt(a.partitions().size());
        a.partitions().forEach(out::putInt);
        return out.toByteArray();
    }

    private int partitions(String topic) throws BrokerException {
        int n = topics.partitionCount(topic);
        if (n == 0) throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Tópico inexistente: " + topic);
        return n;
    }

    private PartitionLog log(String topic, int partition) throws BrokerException {
        PartitionLog log = topics.log(topic, partition);
        if (log == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_TOPIC,
                    "Tópico ou partição inexistente: " + topic + "/" + partition);
        }
        return log;
    }
}
