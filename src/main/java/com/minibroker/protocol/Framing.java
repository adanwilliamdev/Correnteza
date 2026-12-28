package com.minibroker.protocol;

import java.io.DataOutputStream;
import java.io.IOException;

/** Frame: [len(4) | cmd(1) | payload(len-1)] */
public final class Framing {
    /** Maior frame que o cliente aceita como resposta. */
    public static final int MAX_FRAME = 64 * 1024 * 1024;

    private Framing() {}

    public static void writeFrame(DataOutputStream out, byte cmd, byte[] payload) throws IOException {
        out.writeInt(1 + payload.length);
        out.writeByte(cmd);
        out.write(payload);
        out.flush();
    }
}
