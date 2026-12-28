package com.minibroker.broker;

import com.minibroker.storage.LogConfig;

import java.nio.file.Path;
import java.util.Map;

/**
 * @param port             porta TCP (0 = escolhida pelo sistema)
 * @param metricsPort      porta HTTP de /health e /metrics (0 = sistema, -1 = desligado)
 * @param maxRequestBytes  maior frame aceito de um cliente
 * @param maxInFlightBytes soma máxima dos frames sendo processados ao mesmo tempo
 */
public record BrokerConfig(String host, int port, int metricsPort, Path dataDir,
                           int maxConnections, int maxRequestBytes, int maxInFlightBytes,
                           long sessionTimeoutMillis, int idleTimeoutMillis, LogConfig log) {

    public BrokerConfig {
        if (maxRequestBytes > maxInFlightBytes) {
            throw new IllegalArgumentException("maxRequestBytes não pode passar de maxInFlightBytes");
        }
    }

    /** Padrões locais. Sem autenticação, por isso escuta só em 127.0.0.1. */
    public static BrokerConfig defaults(Path dataDir) {
        return new BrokerConfig("127.0.0.1", 9092, 9093, dataDir,
                1024, 8 << 20, 64 << 20, 10_000, 5 * 60_000, LogConfig.defaults());
    }

    public static BrokerConfig fromEnv(Map<String, String> env) {
        BrokerConfig d = defaults(Path.of(env.getOrDefault("MB_DATA_DIR", "data")));
        LogConfig l = d.log();
        return new BrokerConfig(
                env.getOrDefault("MB_HOST", d.host()),
                (int) number(env, "MB_PORT", d.port()),
                (int) number(env, "MB_METRICS_PORT", d.metricsPort()),
                d.dataDir(),
                (int) number(env, "MB_MAX_CONNECTIONS", d.maxConnections()),
                (int) number(env, "MB_MAX_REQUEST_BYTES", d.maxRequestBytes()),
                (int) number(env, "MB_MAX_IN_FLIGHT_BYTES", d.maxInFlightBytes()),
                number(env, "MB_SESSION_TIMEOUT_MS", d.sessionTimeoutMillis()),
                d.idleTimeoutMillis(),
                new LogConfig(
                        number(env, "MB_SEGMENT_BYTES", l.maxSegmentBytes()),
                        l.indexInterval(),
                        number(env, "MB_RETENTION_MS", l.retentionMillis()),
                        number(env, "MB_RETENTION_BYTES", l.retentionBytes())));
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
