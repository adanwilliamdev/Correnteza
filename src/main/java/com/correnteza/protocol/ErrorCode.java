package com.correnteza.protocol;

public enum ErrorCode {
    INVALID_REQUEST,
    UNKNOWN_TOPIC,
    BACKPRESSURE,
    UNKNOWN_MEMBER,
    REBALANCE_REQUIRED,
    INTERNAL,
    UNAUTHORIZED,
    OUT_OF_ORDER_SEQUENCE,
    NOT_LEADER;

    public static ErrorCode fromWire(int code) {
        return code >= 0 && code < values().length ? values()[code] : INTERNAL;
    }
}
