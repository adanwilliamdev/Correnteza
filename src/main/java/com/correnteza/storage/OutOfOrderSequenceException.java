package com.correnteza.storage;

/** O produtor pulou ou repetiu fora de hora um número de sequência. */
public final class OutOfOrderSequenceException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    OutOfOrderSequenceException(String message) {
        super(message);
    }
}
