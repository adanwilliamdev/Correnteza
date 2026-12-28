package com.minibroker.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Lê um payload vindo da rede. Nenhum tamanho declarado é usado antes de ser
 * conferido contra os bytes realmente recebidos.
 */
public final class PayloadReader {
    private final ByteBuffer buf;

    public PayloadReader(ByteBuffer buf) {
        this.buf = buf;
    }

    public byte getByte() { require(1); return buf.get(); }
    public short getShort() { require(2); return buf.getShort(); }
    public int getInt() { require(4); return buf.getInt(); }
    public long getLong() { require(8); return buf.getLong(); }

    public byte[] getBytes() {
        int len = getInt();
        if (len == -1) return null;
        require(len);
        byte[] b = new byte[len];
        buf.get(b);
        return b;
    }

    public String getString() {
        byte[] b = getBytes();
        if (b == null) throw new IllegalArgumentException("String obrigatória ausente");
        return new String(b, StandardCharsets.UTF_8);
    }

    /** Lê uma contagem, sabendo que cada item ocupa ao menos {@code minItemBytes}. */
    public int getCount(int minItemBytes) {
        int n = getInt();
        if (n < 0 || n > buf.remaining() / minItemBytes) {
            throw new IllegalArgumentException("Contagem inválida: " + n);
        }
        return n;
    }

    private void require(int n) {
        if (n < 0 || n > buf.remaining()) {
            throw new IllegalArgumentException("Payload truncado ou tamanho inválido");
        }
    }
}
