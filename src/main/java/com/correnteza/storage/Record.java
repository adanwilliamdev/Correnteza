package com.correnteza.storage;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

/**
 * Formato binário de um registro no log:
 * [crc32(4) | magic(1) | flags(1) | timestamp(8) | offset(8) | producerId(8) | sequence(4)
 *  | keyLen(4) | key | valLen(4) | val]
 *
 * O CRC cobre tudo o que vem depois dele. Tamanho -1 significa null.
 * Um registro com value null é um tombstone.
 */
public record Record(long offset, long timestamp, long producerId, int sequence,
                     byte[] key, byte[] value) {
    public static final byte MAGIC = 0x02;
    public static final byte FLAG_TOMBSTONE = 0x01;
    /** Bytes ocupados por um registro sem key e sem value. */
    public static final int OVERHEAD = 4 + 1 + 1 + 8 + 8 + 8 + 4 + 4 + 4;
    /** Posição do campo keyLen. */
    static final int KEY_LENGTH_AT = 4 + 1 + 1 + 8 + 8 + 8 + 4;

    public boolean isTombstone() {
        return value == null;
    }

    public int serializedSize() {
        return OVERHEAD + length(key) + length(value);
    }

    public byte[] serialize() {
        ByteBuffer buf = ByteBuffer.allocate(serializedSize());
        buf.position(4);
        buf.put(MAGIC);
        buf.put(isTombstone() ? FLAG_TOMBSTONE : 0);
        buf.putLong(timestamp);
        buf.putLong(offset);
        buf.putLong(producerId);
        buf.putInt(sequence);
        putNullable(buf, key);
        putNullable(buf, value);
        buf.putInt(0, crc(buf.array()));
        return buf.array();
    }

    /**
     * Lê o próximo registro e avança o buffer. Devolve null, sem mover a posição,
     * se o registro estiver incompleto ou corrompido.
     */
    public static Record deserialize(ByteBuffer buf) {
        int start = buf.position();
        if (buf.remaining() < OVERHEAD) return null;
        int keyLen = buf.getInt(start + KEY_LENGTH_AT);
        if (keyLen < -1 || keyLen > buf.remaining() - OVERHEAD) return null;
        int keyBytes = Math.max(keyLen, 0);
        int valLen = buf.getInt(start + KEY_LENGTH_AT + 4 + keyBytes);
        if (valLen < -1 || valLen > buf.remaining() - OVERHEAD - keyBytes) return null;

        byte[] raw = new byte[OVERHEAD + keyBytes + Math.max(valLen, 0)];
        buf.get(start, raw);
        ByteBuffer r = ByteBuffer.wrap(raw);
        if (r.getInt() != crc(raw) || r.get() != MAGIC) return null;
        r.get(); // flags
        long timestamp = r.getLong();
        long offset = r.getLong();
        long producerId = r.getLong();
        int sequence = r.getInt();
        byte[] key = getNullable(r);
        byte[] value = getNullable(r);
        buf.position(start + raw.length);
        return new Record(offset, timestamp, producerId, sequence, key, value);
    }

    private static int crc(byte[] serialized) {
        CRC32 crc = new CRC32();
        crc.update(serialized, 4, serialized.length - 4);
        return (int) crc.getValue();
    }

    private static int length(byte[] b) {
        return b == null ? 0 : b.length;
    }

    private static void putNullable(ByteBuffer buf, byte[] b) {
        if (b == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(b.length).put(b);
        }
    }

    private static byte[] getNullable(ByteBuffer buf) {
        int len = buf.getInt();
        if (len < 0) return null;
        byte[] b = new byte[len];
        buf.get(b);
        return b;
    }
}
