package com.minibroker.storage;

import java.io.IOException;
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

    private final Path dir;
    private final LogConfig config;
    private final List<Segment> segments = new ArrayList<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition appended = lock.newCondition();
    private boolean closed;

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
        for (long base : bases) segments.add(new Segment(dir, base, config.indexInterval()));
        if (segments.isEmpty()) segments.add(new Segment(dir, 0, config.indexInterval()));
    }

    /**
     * Grava um lote com offsets contíguos.
     *
     * @param durable se true, só retorna depois do fsync
     * @return o offset do primeiro registro do lote
     */
    public long append(List<Entry> batch, boolean durable) throws IOException {
        if (batch.isEmpty()) throw new IllegalArgumentException("Lote vazio");
        lock.lock();
        try {
            ensureOpen();
            long first = active().nextOffset();
            for (Entry e : batch) {
                if (active().size() >= config.maxSegmentBytes()) roll();
                active().append(new Record(active().nextOffset(), System.currentTimeMillis(),
                        e.key(), e.value()));
            }
            if (durable) active().flush();
            appended.signalAll();
            return first;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Lê a partir de {@code startOffset}. Se o offset já foi removido pela retenção,
     * a leitura começa no mais antigo disponível.
     */
    public List<Record> read(long startOffset, int maxBytes) throws IOException {
        lock.lock();
        try {
            ensureOpen();
            List<Record> out = new ArrayList<>();
            int remaining = maxBytes;
            for (Segment s : segments) {
                if (s.nextOffset() <= startOffset) continue;
                remaining = s.read(startOffset, remaining, out);
                if (remaining <= 0) break;
            }
            return out;
        } finally {
            lock.unlock();
        }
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
        segments.add(new Segment(dir, old.nextOffset(), config.indexInterval()));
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
