package com.correnteza;

import com.correnteza.storage.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RegressionTest {
    @TempDir
    Path dir;

    private static PartitionLog.Entry entry(String key, int size) {
        return new PartitionLog.Entry(key.getBytes(), new byte[size]);
    }

    @Test
    void leituraDuravelSincronizaOQueFoiGravadoSemFsync() throws IOException {
        try (var log = new PartitionLog(dir, LogConfig.defaults())) {
            log.append(List.of(entry("a", 1)), false);
            assertEquals(0, log.durableEndOffset());
            assertEquals(1, log.readDurable(0, 1000).size());
            assertEquals(1, log.durableEndOffset());
        }
    }

    @Test
    void falhaDeFsyncBloqueiaAParticao() throws IOException {
        try (var log = new PartitionLog(dir, LogConfig.defaults())) {
            log.append(List.of(entry("a", 1)), false);
            // Com a thread interrompida, o force() falha e fecha o canal.
            Thread.currentThread().interrupt();
            try {
                assertThrows(IOException.class, () -> log.sync(1));
            } finally {
                Thread.interrupted();
            }
            assertEquals(0, log.durableEndOffset());
            assertThrows(IOException.class, () -> log.append(List.of(entry("b", 1)), false));
        }
    }

    @Test
    void retencaoPorTempoAlcancaTopicoParado() throws Exception {
        try (var log = new PartitionLog(dir, new LogConfig(1 << 20, 1, 50, 0, 10))) {
            log.append(List.of(entry("a", 1)), true);
            Thread.sleep(100);
            log.enforceRetention();
            assertEquals(1, log.startOffset());
            assertEquals(1, log.endOffset());
        }
    }

    @Test
    void commitRecusadoNaoGrava() throws IOException {
        var offsets = new OffsetStore(dir);
        offsets.commit("g", "t", 0, 10);
        assertFalse(offsets.commitIf("g", "t", 0, 3, () -> false));
        assertEquals(10, offsets.fetch("g", "t", 0));
    }

    @Test
    void nomesQueSoDiferemEmMaiusculasSaoRecusados() throws IOException {
        var offsets = new OffsetStore(dir.resolve("o"));
        offsets.commit("Vendas", "t", 0, 1);
        assertThrows(IllegalArgumentException.class, () -> offsets.commit("vendas", "t", 0, 2));
        try (var topics = new TopicStore(dir.resolve("t"), LogConfig.defaults())) {
            topics.create("Pedidos", 1);
            assertThrows(IllegalArgumentException.class, () -> topics.create("pedidos", 1));
        }
    }

    @Test
    void reenvioDoUltimoLoteAposCompactarEReiniciar() throws IOException {
        var config = new LogConfig(100, 1, 0, 0);
        var batch = List.of(entry("a", 1), entry("a", 1), entry("a", 1));
        try (var log = new PartitionLog(dir, config)) {
            log.append(batch, true, 7, 0);
            log.append(List.of(entry("z", 100)), true);
            log.append(List.of(entry("y", 1)), true);
            log.compact();
        }
        try (var log = new PartitionLog(dir, config)) {
            var again = log.append(batch, true, 7, 0);
            assertEquals(3, again.duplicates());
            assertEquals(0, again.firstOffset());
            assertEquals(2, again.lastOffset());
        }
    }
}
