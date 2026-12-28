package com.minibroker.protocol;

import java.io.IOException;

/** Erro devolvido pelo broker a uma requisição. */
public final class BrokerException extends IOException {
    private static final long serialVersionUID = 1L;
    private final ErrorCode code;

    public BrokerException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public ErrorCode code() {
        return code;
    }
}
