package com.correnteza.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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
    private final TreeMap<Long, Long> index = new TreeMap<>();
    private long nextOffset;
    private long size;
    private long lastAppendMillis;

    Segment(Path dir, long baseOffset, int indexInterval, Consumer<Record> onRecover)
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
        recover(onRecover);
    }

    /** Valida o arquivo do início ao fim e trunca no primeiro registro inválido. */
    private void recover(Consumer<Record> onRecover) throws IOException {
        long fileSize = channel.size();
        Record r;
        while (size < fileSize && (r = readAt(size, fileSize)) != null) {
            indexIfNeeded(r.offset(), size);
            onRecover.accept(r);
            nextOffset = r.offset() + 1;
            size += r.serializedSize();
        }
        if (size < fileSize) {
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
    int read(long startOffset, int remaining, List<Record> out) throws IOException {
        Map.Entry<Long, Long> floor = index.floorEntry(startOffset);
        long position = floor == null ? 0 : floor.getValue();
        while (position < size) {
            Record r = readAt(position, size);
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
        if ((offset - baseOffset) % indexInterval == 0) index.put(offset, position);
    }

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

    @Override
    public void close() throws IOException {
        if (!channel.isOpen()) return;
        channel.force(true);
        channel.close();
    }
}
