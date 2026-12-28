package com.minibroker.protocol;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** Monta o payload de um frame, sem cálculo manual de tamanho. */
public final class PayloadWriter {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final DataOutputStream out = new DataOutputStream(bytes);

    public PayloadWriter putByte(int v) { return write(() -> out.writeByte(v)); }
    public PayloadWriter putShort(int v) { return write(() -> out.writeShort(v)); }
    public PayloadWriter putInt(int v) { return write(() -> out.writeInt(v)); }
    public PayloadWriter putLong(long v) { return write(() -> out.writeLong(v)); }

    public PayloadWriter putBytes(byte[] v) {
        if (v == null) return putInt(-1);
        putInt(v.length);
        return write(() -> out.write(v));
    }

    public PayloadWriter putString(String s) {
        return putBytes(s.getBytes(StandardCharsets.UTF_8));
    }

    public byte[] toByteArray() {
        return bytes.toByteArray();
    }

    private interface Action { void run() throws IOException; }

    private PayloadWriter write(Action a) {
        try {
            a.run();
        } catch (IOException e) {
            throw new UncheckedIOException(e); // impossível em memória
        }
        return this;
    }
}
