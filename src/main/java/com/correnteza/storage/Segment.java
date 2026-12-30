package com.correnteza.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;

/**
 * Um arquivo {@code <baseOffset>.log} somente de acréscimo, com um índice esparso
 * em memória (offset → posição). O índice é reconstruído na abertura, junto com a
 * validação dos registros.
 *
 * Não é thread-safe: a sincronização é responsabilidade do {@link PartitionLog}.
 */
final class Segment implements AutoCloseable {
    private static final int LENGTH_PREFIX = Record.KEY_LENGTH_AT + 4; // tudo até o keyLen, inclusive

    private final long baseOffset;
    private final Path path;
    private final FileChannel channel;
    private final int indexInterval;
    private static final System.Logger LOG = System.getLogger(Segment.class.getName());
    /** Concorrente: é consultado por leituras que não seguram o lock da partição. */
    private final ConcurrentNavigableMap<Long, Long> index = new ConcurrentSkipListMap<>();
    private long nextOffset;
    private long size;
    private long count;
    private long lastAppendMillis;
    private long firstAppendMillis;

    Segment(Path dir, long baseOffset, int indexInterval, boolean last, Consumer<Record> onRecover)
            throws IOException {
        this.baseOffset = baseOffset;
        this.indexInterval = indexInterval;
        this.path = dir.resolve(String.format("%020d.log", baseOffset));
        this.lastAppendMillis = Files.exists(path)
                ? Files.getLastModifiedTime(path).toMillis()
                : System.currentTimeMillis();
        this.channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        this.nextOffset = baseOffset;
        try {
            recover(last, onRecover);
        } catch (IOException e) {
            channel.close();
            throw e;
        }
    }

    /**
     * Valida o arquivo do início ao fim. No último segmento, o trecho a partir do primeiro
     * registro inválido é copiado para um arquivo {@code .corrupt-*} e removido do log.
     * Um segmento já fechado passou por fsync, então um erro nele é corrupção de verdade:
     * o arquivo não é alterado e a abertura falha.
     */
    private void recover(boolean last, Consumer<Record> onRecover) throws IOException {
        long fileSize = channel.size();
        Record r;
        while (size < fileSize && (r = readAt(size, fileSize)) != null) {
            if (size == 0) firstAppendMillis = r.timestamp();
            indexIfNeeded(r.offset(), size);
            onRecover.accept(r);
            nextOffset = r.offset() + 1;
            size += r.serializedSize();
        }
        if (size < fileSize) {
            if (!last) {
                throw new IOException("Segmento fechado corrompido em " + path + " @" + size
                        + "; restaure ou remova o arquivo antes de iniciar");
            }
            Path backup = path.resolveSibling(
                    path.getFileName() + ".corrupt-" + System.currentTimeMillis() + "-" + size);
            try (FileChannel copy = FileChannel.open(backup,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                for (long at = size; at < fileSize; ) {
                    long n = channel.transferTo(at, fileSize - at, copy);
                    if (n <= 0) throw new IOException("Não foi possível copiar o fim de " + path);
                    at += n;
                }
                copy.force(true);
            }
            LOG.log(System.Logger.Level.WARNING, "Registro inválido em " + path + " @" + size + ": "
                    + (fileSize - size) + " bytes movidos para " + backup);
            channel.truncate(size);
            channel.force(true);
        }
    }

    void append(Record record) throws IOException {
        ByteBuffer bytes = ByteBuffer.wrap(record.serialize());
        long position = size;
        try {
            while (bytes.hasRemaining()) {
                channel.write(bytes, position + bytes.position());
            }
        } catch (IOException e) {
            channel.truncate(position); // não deixa registro pela metade no meio do log
            throw e;
        }
        if (position == 0) firstAppendMillis = record.timestamp();
        indexIfNeeded(record.offset(), position);
        size += bytes.capacity();
        nextOffset = record.offset() + 1;
        lastAppendMillis = System.currentTimeMillis();
    }

    /**
     * Acrescenta em {@code out} os registros com offset {@code >= startOffset} até o
     * limite de bytes. O primeiro registro de {@code out} é sempre aceito, para que um
     * registro maior que o limite não trave o consumidor.
     *
     * @return os bytes que ainda cabem, ou -1 se o limite foi atingido
     */
    int read(long startOffset, int remaining, long limit, List<Record> out) throws IOException {
        Map.Entry<Long, Long> floor = index.floorEntry(startOffset);
        long position = floor == null ? 0 : floor.getValue();
        while (position < limit) {
            Record r = readAt(position, limit);
            if (r == null) throw new IOException("Registro corrompido em " + path + " @" + position);
            int length = r.serializedSize();
            position += length;
            if (r.offset() < startOffset) continue;
            if (length > remaining && !out.isEmpty()) return -1;
            out.add(r);
            remaining = Math.max(0, remaining - length);
        }
        return remaining;
    }

    private Record readAt(long position, long limit) throws IOException {
        long available = limit - position;
        if (available < Record.OVERHEAD) return null;
        ByteBuffer head = readFully(position, LENGTH_PREFIX);
        int keyLen = Math.max(head.getInt(Record.KEY_LENGTH_AT), 0);
        if (keyLen > available - Record.OVERHEAD) return null;
        int valLen = Math.max(readFully(position + LENGTH_PREFIX + keyLen, 4).getInt(0), 0);
        if (valLen > available - Record.OVERHEAD - keyLen) return null;
        return Record.deserialize(readFully(position, Record.OVERHEAD + keyLen + valLen));
    }

    private ByteBuffer readFully(long position, int length) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(length);
        while (buf.hasRemaining()) {
            if (channel.read(buf, position + buf.position()) < 0) {
                throw new IOException("Fim inesperado de " + path);
            }
        }
        return buf.flip();
    }

    private void indexIfNeeded(long offset, long position) {
        // Conta registros, não offsets: a compactação e a replicação deixam lacunas.
        if (count++ % indexInterval == 0) index.put(offset, position);
    }

    /** Visita os registros de um segmento fechado (imutável). */
    void scan(RecordVisitor visitor) throws IOException {
        for (long position = 0; position < size; ) {
            Record r = readAt(position, size);
            if (r == null) throw new IOException("Registro corrompido em " + path + " @" + position);
            visitor.visit(r);
            position += r.serializedSize();
        }
    }

    interface RecordVisitor {
        void visit(Record record) throws IOException;
    }

    Path path() { return path; }

    void flush() throws IOException {
        channel.force(true);
    }

    void delete() throws IOException {
        channel.close();
        Files.deleteIfExists(path);
    }

    long baseOffset() { return baseOffset; }
    long nextOffset() { return nextOffset; }
    long size() { return size; }
    long lastAppendMillis() { return lastAppendMillis; }
    long firstAppendMillis() { return firstAppendMillis; }

    @Override
    public void close() throws IOException {
        if (!channel.isOpen()) return;
        channel.force(true);
        channel.close();
    }
}
