package com.minibroker.protocol;

public enum ErrorCode {
    INVALID_REQUEST,
    UNKNOWN_TOPIC,
    BACKPRESSURE,
    UNKNOWN_MEMBER,
    REBALANCE_REQUIRED,
    INTERNAL;

    public static ErrorCode fromWire(int code) {
        return code >= 0 && code < values().length ? values()[code] : INTERNAL;
    }
}
