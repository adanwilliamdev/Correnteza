package com.correnteza.protocol;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Map;

/** Contextos TLS a partir de arquivos PKCS12. */
public final class Tls {
    private Tls() {}

    /** Lado do broker: certificado e chave privada. */
    public static SSLContext server(Path keyStore, String password) throws IOException {
        try {
            var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keys.init(load(keyStore, password), password.toCharArray());
            var context = SSLContext.getInstance("TLS");
            context.init(keys.getKeyManagers(), null, null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException("Keystore TLS inválido: " + e.getMessage(), e);
        }
    }

    /** Lado do cliente: certificados em que confiar. */
    public static SSLContext client(Path trustStore, String password) throws IOException {
        try {
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(load(trustStore, password));
            var context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException("Truststore TLS inválido: " + e.getMessage(), e);
        }
    }

    /**
     * Configuração de cliente pelo ambiente: CORRENTEZA_TLS_TRUSTSTORE (e _PASSWORD), ou
     * CORRENTEZA_TLS=true para confiar nas autoridades padrão do Java.
     *
     * @return null se TLS não foi pedido
     */
    public static SSLContext clientFromEnv(Map<String, String> env) throws IOException {
        String store = env.getOrDefault("CORRENTEZA_TLS_TRUSTSTORE", "");
        if (!store.isEmpty()) {
            return client(Path.of(store), env.getOrDefault("CORRENTEZA_TLS_TRUSTSTORE_PASSWORD", ""));
        }
        if (!Boolean.parseBoolean(env.get("CORRENTEZA_TLS"))) return null;
        try {
            return SSLContext.getDefault();
        } catch (GeneralSecurityException e) {
            throw new IOException("TLS indisponível", e);
        }
    }

    private static KeyStore load(Path file, String password)
            throws IOException, GeneralSecurityException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(file)) {
            store.load(in, password.toCharArray());
        }
        return store;
    }
}
