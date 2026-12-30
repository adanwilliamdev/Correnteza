package com.correnteza.storage;

/**
 * @param maxSegmentBytes tamanho a partir do qual um novo segmento é aberto
 * @param indexInterval   uma entrada de índice a cada N registros
 * @param retentionMillis idade máxima de um segmento fechado (0 = sem limite)
 * @param retentionBytes  tamanho máximo de uma partição (0 = sem limite)
 * @param segmentMillis   idade a partir da qual o segmento ativo é fechado (0 = só por tamanho)
 */
public record LogConfig(long maxSegmentBytes, int indexInterval,
                        long retentionMillis, long retentionBytes, long segmentMillis) {
    private static final long DEFAULT_SEGMENT_MILLIS = 3600L * 1000;

    public LogConfig(long maxSegmentBytes, int indexInterval, long retentionMillis, long retentionBytes) {
        this(maxSegmentBytes, indexInterval, retentionMillis, retentionBytes, DEFAULT_SEGMENT_MILLIS);
    }

    public LogConfig {
        if (maxSegmentBytes <= 0 || indexInterval <= 0) {
            throw new IllegalArgumentException("maxSegmentBytes e indexInterval devem ser positivos");
        }
    }

    public static LogConfig defaults() {
        return new LogConfig(64L << 20, 100, 24L * 3600 * 1000, 512L << 20);
    }
}
