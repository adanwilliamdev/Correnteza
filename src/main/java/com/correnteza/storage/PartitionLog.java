package com.correnteza.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Predicate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Log de uma partição: uma sequência de segmentos. Todos os métodos são thread-safe.
 */
public final class PartitionLog implements AutoCloseable {
    /** Dados de um registro ainda sem offset. */
    public record Entry(byte[] key, byte[] value) {}

    /** @param duplicates quantos registros do lote já estavam gravados */
    public record Appended(long firstOffset, long lastOffset, int duplicates) {}

    private final Path dir;
    private final LogConfig config;
    private final List<Segment> segments = new ArrayList<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition appended = lock.newCondition();
    private boolean closed;
    private final ProducerStates producers = new ProducerStates();
    /** Só uma thread faz fsync por vez; as outras aproveitam o resultado (group commit). */
    private final ReentrantLock syncLock = new ReentrantLock();
    private volatile long durableEndOffset;
    /** Depois de um fsync que falhou não dá para saber o que chegou ao disco: a partição para. */
    private volatile IOException syncFailure;

    public PartitionLog(Path dir, LogConfig config) throws IOException {
        this.dir = dir;
        this.config = config;
        Files.createDirectories(dir);
        List<Long> bases;
        try (var files = Files.list(dir)) {
            bases = files.map(p -> p.getFileName().toString())
                    .filter(n -> n.matches("\\d{20}\\.log"))
                    .map(n -> Long.parseLong(n.substring(0, 20)))
                    .sorted()
                    .toList();
        }
        // Sobras de uma compactação interrompida: o segmento original continua intacto.
        try (var leftovers = Files.newDirectoryStream(dir, "*.compacting")) {
            for (Path p : leftovers) Files.delete(p);
        }
        for (long base : bases) segments.add(openSegment(base, base == bases.getLast()));
        if (segments.isEmpty()) segments.add(openSegment(0, true));
    }

    private Segment openSegment(long baseOffset, boolean last) throws IOException {
        return new Segment(dir, baseOffset, config.indexInterval(), last, producers::track);
    }

    /** Grava um lote sem idempotência. */
    public Appended append(List<Entry> batch, boolean durable) throws IOException {
        return append(batch, durable, 0, 0);
    }

    /**
     * Grava um lote com offsets contíguos.
     *
     * @param durable      se true, só retorna depois do fsync
     * @param producerId   0 desliga a idempotência
     * @param baseSequence sequência do primeiro registro do lote; em um reenvio, o que
     *                     já está gravado não é gravado de novo
     */
    public Appended append(List<Entry> batch, boolean durable, long producerId, int baseSequence)
            throws IOException {
        if (batch.isEmpty()) throw new IllegalArgumentException("Lote vazio");
        Appended result;
        lock.lock();
        try {
            ensureWritable();
            int skip = 0;
            long first = -1;
            ProducerStates.Run run = producerId == 0 ? null : producers.get(producerId);
            // Depois de compactar e reiniciar, só sobra o último registro do último lote.
            // Um lote que termina exatamente nele é o reenvio desse lote.
            boolean resentLastBatch = run != null && baseSequence < run.firstSequence()
                    && baseSequence + batch.size() - 1 == run.lastSequence();
            if (run != null) {
                if (!resentLastBatch
                        && (baseSequence < run.firstSequence() || baseSequence > run.lastSequence() + 1)) {
                    throw new OutOfOrderSequenceException("Sequência " + baseSequence
                            + " fora de ordem; esperada " + (run.lastSequence() + 1));
                }
                skip = Math.min(batch.size(), run.lastSequence() + 1 - baseSequence);
                if (skip > 0) first = run.offsetOf(baseSequence);
            }
            long last = skip > 0 ? first + skip - 1 : -1;
            for (int i = skip; i < batch.size(); i++) {
                if (active().size() >= config.maxSegmentBytes()) roll();
                Entry e = batch.get(i);
                Record record = new Record(active().nextOffset(), System.currentTimeMillis(),
                        producerId, producerId == 0 ? 0 : baseSequence + i, e.key(), e.value());
                active().append(record);
                producers.track(record);
                if (first < 0) first = record.offset();
                last = record.offset();
            }
            if (skip < batch.size()) appended.signalAll();
            result = new Appended(first, last, skip);
        } finally {
            lock.unlock();
        }
        // O fsync fica fora do lock de escrita: outros produtores continuam gravando.
        if (durable) awaitDurable(result.lastOffset());
        return result;
    }

    private void awaitDurable(long offset) throws IOException {
        if (durableEndOffset > offset) return;
        syncLock.lock();
        try {
            if (durableEndOffset > offset) return; // o fsync de outra thread já cobriu
            Segment segment;
            long end;
            lock.lock();
            try {
                ensureOpen();
                segment = active();
                end = segment.nextOffset();
            } finally {
                lock.unlock();
            }
            ensureHealthy();
            try {
                segment.flush();
            } catch (IOException e) {
                lock.lock();
                try {
                    ensureOpen();
                    // Canal fechado só é inofensivo se a retenção apagou o segmento
                    // (ele já tinha passado por fsync ao ser fechado).
                    if (!(e instanceof ClosedChannelException) || segments.contains(segment)) {
                        syncFailure = e;
                        throw e;
                    }
                } finally {
                    lock.unlock();
                }
            }
            durableEndOffset = end;
        } finally {
            syncLock.unlock();
        }
    }

    /**
     * Lê a partir de {@code startOffset}. Se o offset já foi removido pela retenção,
     * a leitura começa no mais antigo disponível.
     */
    public List<Record> read(long startOffset, int maxBytes) throws IOException {
        while (true) {
            // Sob o lock só se tira um retrato; o disco é lido fora dele, sem travar produtores.
            List<View> views = new ArrayList<>();
            lock.lock();
            try {
                ensureOpen();
                for (Segment s : segments) {
                    if (s.nextOffset() > startOffset) views.add(new View(s, s.size()));
                }
            } finally {
                lock.unlock();
            }
            try {
                List<Record> out = new ArrayList<>();
                int remaining = maxBytes;
                for (View v : views) {
                    remaining = v.segment().read(startOffset, remaining, v.size(), out);
                    if (remaining <= 0) break;
                }
                return out;
            } catch (ClosedChannelException e) {
                // A retenção apagou um segmento durante a leitura (ou o log foi fechado):
                // tira um novo retrato; ensureOpen() encerra o laço se o log fechou.
                // Só repete se algum segmento do retrato foi mesmo trocado ou removido.
                lock.lock();
                try {
                    ensureOpen();
                    if (views.stream().allMatch(v -> segments.contains(v.segment()))) throw e;
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    private record View(Segment segment, long size) {}

    /**
     * Como {@link #read}, mas só devolve o que já passou por fsync: um consumidor ou seguidor
     * nunca vê um registro que uma queda de energia possa apagar.
     */
    public List<Record> readDurable(long startOffset, int maxBytes) throws IOException {
        if (syncFailure == null) sync(endOffset());
        long limit = durableEndOffset;
        List<Record> records = read(startOffset, maxBytes);
        return records.stream().filter(r -> r.offset() < limit).toList();
    }

    /** Offset até onde o log está garantido em disco. */
    public long durableEndOffset() {
        return durableEndOffset;
    }

    /** Garante em disco todos os registros anteriores a {@code endOffset}. */
    public void sync(long endOffset) throws IOException {
        if (endOffset > 0) awaitDurable(endOffset - 1);
    }

    /** Espera até existir um registro em {@code offset} ou o prazo acabar (long polling). */
    public void awaitOffset(long offset, long timeoutMillis) throws InterruptedException {
        long nanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        lock.lock();
        try {
            while (!closed && active().nextOffset() <= offset && nanos > 0) {
                nanos = appended.awaitNanos(nanos);
            }
        } finally {
            lock.unlock();
        }
    }

    /** Grava registros vindos do líder, mantendo offset, horário e produtor originais. */
    public void appendReplica(List<Record> records) throws IOException {
        lock.lock();
        try {
            ensureWritable();
            for (Record r : records) {
                if (r.offset() < active().nextOffset()) {
                    throw new IOException("Offset replicado fora de ordem: " + r.offset());
                }
                if (active().size() >= config.maxSegmentBytes()) roll();
                active().append(r);
                producers.track(r);
            }
            appended.signalAll();
        } finally {
            lock.unlock();
        }
        sync(records.getLast().offset() + 1);
    }

    private static final long TOMBSTONE_RETENTION_MILLIS = 24L * 3600 * 1000;
    private long compactedUpTo;

    /**
     * Mantém, nos segmentos fechados, só o registro mais recente de cada chave. Ficam também
     * os registros sem chave e, por 24 h, os tombstones e o último registro de cada produtor
     * (para a idempotência sobreviver a um reinício). Os offsets não mudam.
     * Só segmentos fechados são considerados, porque já passaram por fsync.
     * Não chame de mais de uma thread ao mesmo tempo.
     */
    public void compact() throws IOException {
        List<Segment> closedSegments;
        long upTo;
        lock.lock();
        try {
            if (closed) return;
            upTo = active().baseOffset();
            if (upTo == compactedUpTo) return; // nada novo desde a última vez
            closedSegments = List.copyOf(segments.subList(0, segments.size() - 1));
        } finally {
            lock.unlock();
        }
        Map<ByteBuffer, Long> latestByKey = new HashMap<>();
        Map<Long, Long> latestByProducer = new HashMap<>();
        for (Segment s : closedSegments) {
            s.scan(r -> {
                if (r.key() != null) latestByKey.put(ByteBuffer.wrap(r.key()), r.offset());
                if (r.producerId() != 0) latestByProducer.put(r.producerId(), r.offset());
            });
        }
        long recent = System.currentTimeMillis() - TOMBSTONE_RETENTION_MILLIS;
        for (Segment s : closedSegments) { // do mais antigo ao mais novo
            rewrite(s, r -> {
                boolean isLatest = r.key() == null || latestByKey.get(ByteBuffer.wrap(r.key())) == r.offset();
                boolean producerState = r.producerId() != 0 && r.timestamp() > recent
                        && latestByProducer.get(r.producerId()) == r.offset();
                boolean expiredTombstone = r.key() != null && r.isTombstone() && r.timestamp() <= recent;
                return producerState || (isLatest && !expiredTombstone);
            });
        }
        compactedUpTo = upTo;
    }

    private void rewrite(Segment old, Predicate<Record> keep) throws IOException {
        Path temp = old.path().resolveSibling(old.path().getFileName() + ".compacting");
        long[] dropped = {0};
        long[] written = {0};
        try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            old.scan(r -> {
                if (!keep.test(r)) {
                    dropped[0]++;
                    return;
                }
                ByteBuffer bytes = ByteBuffer.wrap(r.serialize());
                written[0] += bytes.remaining();
                while (bytes.hasRemaining()) out.write(bytes);
            });
            out.force(true);
        }
        lock.lock();
        try {
            int i = segments.indexOf(old);
            if (closed || dropped[0] == 0 || i < 0) {
                Files.delete(temp);
                return;
            }
            old.close(); // leituras em andamento recebem ClosedChannelException e repetem
            if (written[0] == 0) {
                Files.delete(temp);
                Files.delete(old.path());
                segments.remove(i);
            } else {
                try {
                    Files.move(temp, old.path(), StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING);
                } finally {
                    // Se o rename falhar, reabre o original, que continua no lugar.
                    segments.set(i, new Segment(dir, old.baseOffset(), config.indexInterval(), false, r -> {}));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Fecha o segmento ativo se ele envelheceu e apaga os fechados que passaram do limite
     * de idade ou de tamanho.
     */
    public void enforceRetention() throws IOException {
        lock.lock();
        try {
            if (closed) return;
            if (syncFailure == null && config.segmentMillis() > 0 && active().size() > 0
                    && System.currentTimeMillis() - active().firstAppendMillis() >= config.segmentMillis()) {
                roll();
            }
            long total = segments.stream().mapToLong(Segment::size).sum();
            long now = System.currentTimeMillis();
            while (segments.size() > 1) {
                Segment oldest = segments.getFirst();
                boolean expired = config.retentionMillis() > 0
                        && now - oldest.lastAppendMillis() > config.retentionMillis();
                boolean tooBig = config.retentionBytes() > 0 && total > config.retentionBytes();
                if (!expired && !tooBig) return;
                total -= oldest.size();
                oldest.delete();
                segments.removeFirst();
            }
        } finally {
            lock.unlock();
        }
    }

    private void roll() throws IOException {
        Segment old = active();
        try {
            old.flush();
        } catch (IOException e) {
            syncFailure = e;
            throw e;
        }
        segments.add(openSegment(old.nextOffset(), true));
    }

    private Segment active() {
        return segments.getLast();
    }

    private void ensureOpen() throws IOException {
        if (closed) throw new IOException("Log fechado: " + dir);
    }

    private void ensureHealthy() throws IOException {
        if (syncFailure != null) {
            throw new IOException("Falha anterior de fsync em " + dir + "; reinicie o broker", syncFailure);
        }
    }

    private void ensureWritable() throws IOException {
        ensureOpen();
        ensureHealthy();
    }

    /** Offset mais antigo ainda armazenado. */
    public long startOffset() {
        lock.lock();
        try { return segments.getFirst().baseOffset(); } finally { lock.unlock(); }
    }

    /** Offset que o próximo registro receberá. */
    public long endOffset() {
        lock.lock();
        try { return active().nextOffset(); } finally { lock.unlock(); }
    }

    public int segmentCount() {
        lock.lock();
        try { return segments.size(); } finally { lock.unlock(); }
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            if (closed) return;
            closed = true;
            appended.signalAll();
            for (Segment s : segments) s.close();
        } finally {
            lock.unlock();
        }
    }
}
