package com.correnteza.protocol;

/** Códigos de comando. O payload de cada um está descrito no README. */
public final class Commands {
    public static final byte OK = 0x00;
    public static final byte PRODUCE = 0x01;
    public static final byte FETCH = 0x02;
    public static final byte COMMIT_OFFSET = 0x03;
    public static final byte FETCH_OFFSET = 0x04;
    public static final byte CREATE_TOPIC = 0x05;
    public static final byte LIST_TOPICS = 0x06;
    public static final byte JOIN_GROUP = 0x07;
    public static final byte HEARTBEAT = 0x08;
    public static final byte LEAVE_GROUP = 0x09;
    public static final byte INIT_PRODUCER = 0x0A;
    public static final byte AUTH = 0x0B;
    public static final byte GROUP_OFFSETS = 0x0C;
    public static final byte ERROR = 0x7F;

    private Commands() {}
}
