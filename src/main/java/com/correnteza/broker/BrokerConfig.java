package com.correnteza.broker;

import com.correnteza.storage.LogConfig;

import java.nio.file.Path;
import java.util.Map;

/**
 * @param port             porta TCP (0 = escolhida pelo sistema)
 * @param metricsPort      porta HTTP de /health e /metrics (0 = sistema, -1 = desligado)
 * @param maxRequestBytes  maior frame aceito de um cliente
 * @param maxInFlightBytes soma máxima dos frames sendo processados ao mesmo tempo
 * @param requestTimeoutMillis prazo total para receber um frame e para enviar a resposta
 * @param token            exigido de clientes e do painel; vazio desliga a autenticação
 */
public record BrokerConfig(String host, int port, int metricsPort, Path dataDir,
                           int maxConnections, int maxRequestBytes, int maxInFlightBytes,
                           long sessionTimeoutMillis, int idleTimeoutMillis, LogConfig log,
                           String token, int requestTimeoutMillis) {

    public BrokerConfig {
        if (requestTimeoutMillis <= 0) {
            throw new IllegalArgumentException("requestTimeoutMillis deve ser positivo");
        }
        if (maxRequestBytes > maxInFlightBytes) {
            throw new IllegalArgumentException("maxRequestBytes não pode passar de maxInFlightBytes");
        }
    }

    private static final int DEFAULT_REQUEST_TIMEOUT = 30_000;

    public BrokerConfig(String host, int port, int metricsPort, Path dataDir,
                        int maxConnections, int maxRequestBytes, int maxInFlightBytes,
                        long sessionTimeoutMillis, int idleTimeoutMillis, LogConfig log, String token) {
        this(host, port, metricsPort, dataDir, maxConnections, maxRequestBytes, maxInFlightBytes,
                sessionTimeoutMillis, idleTimeoutMillis, log, token, DEFAULT_REQUEST_TIMEOUT);
    }

    /** Padrões locais. Sem autenticação, por isso escuta só em 127.0.0.1. */
    public static BrokerConfig defaults(Path dataDir) {
        return new BrokerConfig("127.0.0.1", 9092, 9093, dataDir,
                1024, 8 << 20, 64 << 20, 10_000, 5 * 60_000, LogConfig.defaults(), "");
    }

    public static BrokerConfig fromEnv(Map<String, String> env) {
        BrokerConfig d = defaults(Path.of(env.getOrDefault("CORRENTEZA_DATA_DIR", "correnteza-data")));
        LogConfig l = d.log();
        return new BrokerConfig(
                env.getOrDefault("CORRENTEZA_HOST", d.host()),
                (int) number(env, "CORRENTEZA_PORT", d.port()),
                (int) number(env, "CORRENTEZA_METRICS_PORT", d.metricsPort()),
                d.dataDir(),
                (int) number(env, "CORRENTEZA_MAX_CONNECTIONS", d.maxConnections()),
                (int) number(env, "CORRENTEZA_MAX_REQUEST_BYTES", d.maxRequestBytes()),
                (int) number(env, "CORRENTEZA_MAX_IN_FLIGHT_BYTES", d.maxInFlightBytes()),
                number(env, "CORRENTEZA_SESSION_TIMEOUT_MS", d.sessionTimeoutMillis()),
                d.idleTimeoutMillis(),
                new LogConfig(
                        number(env, "CORRENTEZA_SEGMENT_BYTES", l.maxSegmentBytes()),
                        l.indexInterval(),
                        number(env, "CORRENTEZA_RETENTION_MS", l.retentionMillis()),
                        number(env, "CORRENTEZA_RETENTION_BYTES", l.retentionBytes())),
                env.getOrDefault("CORRENTEZA_TOKEN", ""),
                (int) number(env, "CORRENTEZA_REQUEST_TIMEOUT_MS", DEFAULT_REQUEST_TIMEOUT));
    }

    private static long number(Map<String, String> env, String name, long fallback) {
        String v = env.get(name);
        if (v == null || v.isBlank()) return fallback;
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " deve ser um número: " + v);
        }
    }
}
