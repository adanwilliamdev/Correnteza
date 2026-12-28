package com.correnteza.storage;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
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
            ensureOpen();
            int skip = 0;
            long first = -1;
            ProducerStates.Run run = producerId == 0 ? null : producers.get(producerId);
            if (run != null) {
                if (baseSequence < run.firstSequence() || baseSequence > run.lastSequence() + 1) {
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
            try {
                segment.flush();
            } catch (ClosedChannelException e) {
                // A retenção apagou o segmento; ele já tinha passado por fsync ao ser fechado.
                lock.lock();
                try { ensureOpen(); } finally { lock.unlock(); }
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
                if (Thread.currentThread().isInterrupted()) throw e;
            }
        }
    }

    private record View(Segment segment, long size) {}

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

    /** Apaga segmentos fechados que passaram do limite de idade ou de tamanho. */
    public void enforceRetention() throws IOException {
        lock.lock();
        try {
            if (closed) return;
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
        old.flush();
        segments.add(openSegment(old.nextOffset(), true));
    }

    private Segment active() {
        return segments.getLast();
    }

    private void ensureOpen() throws IOException {
        if (closed) throw new IOException("Log fechado: " + dir);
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
