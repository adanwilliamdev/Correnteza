package com.correnteza.broker;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import javax.net.ssl.SSLContext;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * HTTP somente leitura: painel em /, /api/status, /metrics (Prometheus) e /health.
 * Com token configurado, tudo menos /health pede HTTP Basic (senha = token).
 */
final class MetricsServer implements AutoCloseable {
    private final HttpServer http;
    private final String token;

    MetricsServer(String host, int port, String token, SSLContext tls,
                  Supplier<String> metrics, Supplier<String> status) throws IOException {
        this.token = token;
        byte[] dashboard = loadDashboard();
        if (tls == null) {
            http = HttpServer.create(new InetSocketAddress(host, port), 0);
        } else {
            HttpsServer https = HttpsServer.create(new InetSocketAddress(host, port), 0);
            https.setHttpsConfigurator(new HttpsConfigurator(tls));
            http = https;
        }
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/health", x -> reply(x, 200, "text/plain", bytes("OK\n")));
        http.createContext("/metrics", secured(x ->
                reply(x, 200, "text/plain; version=0.0.4", bytes(metrics.get()))));
        http.createContext("/api/status", secured(x ->
                reply(x, 200, "application/json", bytes(status.get()))));
        http.createContext("/", secured(x -> {
            if (x.getRequestURI().getPath().equals("/")) {
                reply(x, 200, "text/html", dashboard);
            } else {
                reply(x, 404, "text/plain", bytes("Não encontrado\n"));
            }
        }));
        http.start();
    }

    int port() {
        return http.getAddress().getPort();
    }

    private HttpHandler secured(HttpHandler next) {
        return x -> {
            if (token.isEmpty() || hasToken(x.getRequestHeaders().getFirst("Authorization"))) {
                next.handle(x);
            } else {
                x.getResponseHeaders().set("WWW-Authenticate", "Basic realm=\"correnteza\"");
                reply(x, 401, "text/plain", bytes("Não autorizado\n"));
            }
        };
    }

    private boolean hasToken(String header) {
        if (header == null || !header.startsWith("Basic ")) return false;
        try {
            String credentials = new String(
                    Base64.getDecoder().decode(header.substring(6)), StandardCharsets.UTF_8);
            String password = credentials.substring(credentials.indexOf(':') + 1);
            return MessageDigest.isEqual(bytes(password), bytes(token));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static byte[] loadDashboard() throws IOException {
        try (InputStream in = MetricsServer.class.getResourceAsStream("/dashboard.html")) {
            if (in == null) throw new IOException("dashboard.html não encontrado no classpath");
            return in.readAllBytes();
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void reply(HttpExchange x, int status, String type, byte[] body) throws IOException {
        x.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        x.sendResponseHeaders(status, body.length);
        try (var out = x.getResponseBody()) {
            out.write(body);
        }
    }

    @Override
    public void close() {
        http.stop(0);
    }
}
