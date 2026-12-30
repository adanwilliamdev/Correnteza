package com.correnteza.broker;

import com.correnteza.consumer.GroupCoordinator;
import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.Commands;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.protocol.PayloadReader;
import com.correnteza.protocol.PayloadWriter;
import com.correnteza.storage.Names;
import com.correnteza.storage.OffsetStore;
import com.correnteza.storage.OutOfOrderSequenceException;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.Record;
import com.correnteza.storage.TopicStore;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/** Executa um comando e devolve o payload da resposta. Não conhece sockets. */
final class RequestHandler {
    static final int MAX_FETCH_BYTES = 8 << 20;
    static final int MAX_WAIT_MILLIS = 30_000;

    private final TopicStore topics;
    private final OffsetStore offsets;
    private final GroupCoordinator groups;
    private final Metrics metrics;
    private final Semaphore responseBudget;
    private final boolean follower;
    private final int responseBudgetTotal;

    /** Bytes do orçamento presos a uma requisição; liberados depois que a resposta é enviada. */
    static final class Reservation implements AutoCloseable {
        private Semaphore budget;
        private int bytes;

        @Override
        public void close() {
            if (budget != null) budget.release(bytes);
            budget = null;
            bytes = 0;
        }
    }

    RequestHandler(TopicStore topics, OffsetStore offsets, GroupCoordinator groups, Metrics metrics,
                   int responseBudgetBytes, boolean follower) {
        this.follower = follower;
        this.topics = topics;
        this.offsets = offsets;
        this.groups = groups;
        this.metrics = metrics;
        this.responseBudget = new Semaphore(responseBudgetBytes);
        this.responseBudgetTotal = responseBudgetBytes;
    }

    byte[] handle(byte cmd, PayloadReader in, Reservation reservation) throws IOException, InterruptedException {
        if (follower && cmd != Commands.FETCH && cmd != Commands.FETCH_OFFSET
                && cmd != Commands.LIST_TOPICS && cmd != Commands.GROUP_OFFSETS) {
            throw new BrokerException(ErrorCode.NOT_LEADER, "Este broker é um seguidor (somente leitura)");
        }
        return switch (cmd) {
            case Commands.GROUP_OFFSETS -> groupOffsets();
            case Commands.PRODUCE -> produce(in);
            case Commands.INIT_PRODUCER -> new PayloadWriter()
                    .putLong(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)).toByteArray();
            case Commands.FETCH -> fetch(in, reservation);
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
        long producerId = in.getLong();
        int baseSequence = in.getInt();
        int count = in.getCount(8);
        if (count == 0 || producerId < 0 || baseSequence < 0
                || baseSequence > Integer.MAX_VALUE - count) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "Lote, producerId ou sequência inválidos");
        }
        // O lote inteiro é validado antes de gravar qualquer registro.
        List<PartitionLog.Entry> batch = new ArrayList<>(count);
        for (int i = 0; i < count; i++) batch.add(new PartitionLog.Entry(in.getBytes(), in.getBytes()));
        PartitionLog log = log(topic, partition);

        long t0 = System.nanoTime();
        PartitionLog.Appended result;
        try {
            result = log.append(batch, acks == 1, producerId, baseSequence);
        } catch (OutOfOrderSequenceException e) {
            throw new BrokerException(ErrorCode.OUT_OF_ORDER_SEQUENCE, e.getMessage());
        }
        metrics.appendNanos.add(System.nanoTime() - t0);
        metrics.appendBatches.increment();
        metrics.recordsProduced.add(count - result.duplicates());
        metrics.duplicates.add(result.duplicates());
        log.enforceRetention();
        return new PayloadWriter()
                .putLong(result.firstOffset()).putLong(result.lastOffset()).toByteArray();
    }

    private byte[] fetch(PayloadReader in, Reservation reservation) throws IOException, InterruptedException {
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
        int limit = Math.min(Math.min(maxBytes, MAX_FETCH_BYTES), responseBudgetTotal);
        reserve(reservation, limit); // depois do long poll, para a espera não prender orçamento
        List<Record> records = log.readDurable(offset, limit);
        // Um único registro maior que o limite é sempre devolvido: conta o excedente.
        long actual = records.stream().mapToLong(Record::serializedSize).sum();
        if (actual > limit) reserve(reservation, (int) Math.min(actual, responseBudgetTotal) - limit);
        metrics.recordsFetched.add(records.size());
        PayloadWriter out = new PayloadWriter().putLong(log.durableEndOffset()).putInt(records.size());
        for (Record r : records) out.putBytes(r.serialize());
        return out.toByteArray();
    }

    private void reserve(Reservation r, int bytes) throws BrokerException, InterruptedException {
        if (bytes <= 0) return;
        if (!responseBudget.tryAcquire(bytes, 1, TimeUnit.SECONDS)) {
            throw new BrokerException(ErrorCode.BACKPRESSURE, "Broker sobrecarregado; tente de novo");
        }
        r.budget = responseBudget;
        r.bytes += bytes;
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
        log.sync(offset); // um offset confirmado nunca pode passar do que está em disco
        int partitions = topics.partitionCount(topic);
        if (!offsets.commitIf(group, topic, partition, offset,
                () -> groups.canCommit(group, topic, partition, memberId, generation, partitions))) {
            throw new BrokerException(ErrorCode.REBALANCE_REQUIRED,
                    "A partição não pertence mais a este membro");
        }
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

    private byte[] groupOffsets() {
        var groups = offsets.snapshot();
        PayloadWriter out = new PayloadWriter().putInt(groups.size());
        groups.forEach((group, entries) -> {
            out.putString(group).putInt(entries.size());
            entries.forEach((key, offset) -> out.putString(key).putLong(offset));
        });
        return out.toByteArray();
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
