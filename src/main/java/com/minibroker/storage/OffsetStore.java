package com.minibroker.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Offsets confirmados, um arquivo por consumer group. Cada commit reescreve o arquivo
 * do grupo com fsync + rename atômico.
 */
public final class OffsetStore {
    private static final String SUFFIX = ".offsets";

    private final Path dir;
    private final Map<String, SortedMap<String, Long>> groups = new HashMap<>();

    public OffsetStore(Path dir) throws IOException {
        this.dir = dir;
        Files.createDirectories(dir);
        try (var files = Files.list(dir)) {
            for (Path f : files.filter(p -> p.toString().endsWith(SUFFIX)).toList()) {
                String name = f.getFileName().toString();
                SortedMap<String, Long> offsets = new TreeMap<>();
                for (String line : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                    int i = line.lastIndexOf('=');
                    if (i > 0) offsets.put(line.substring(0, i), Long.parseLong(line.substring(i + 1)));
                }
                groups.put(name.substring(0, name.length() - SUFFIX.length()), offsets);
            }
        }
    }

    public synchronized void commit(String group, String topic, int partition, long offset)
            throws IOException {
        Names.validate(group);
        SortedMap<String, Long> offsets = new TreeMap<>(groups.getOrDefault(group, new TreeMap<>()));
        offsets.put(topic + ":" + partition, offset);
        persist(group, offsets);
        groups.put(group, offsets); // só atualiza a memória se o disco aceitou
    }

    /** @return o offset confirmado, ou 0 se o grupo nunca confirmou */
    public synchronized long fetch(String group, String topic, int partition) {
        SortedMap<String, Long> offsets = groups.get(group);
        return offsets == null ? 0 : offsets.getOrDefault(topic + ":" + partition, 0L);
    }

    /** Cópia de tudo: grupo → ("topico:particao" → offset). */
    public synchronized Map<String, SortedMap<String, Long>> snapshot() {
        Map<String, SortedMap<String, Long>> copy = new TreeMap<>();
        groups.forEach((g, o) -> copy.put(g, new TreeMap<>(o)));
        return copy;
    }

    private void persist(String group, SortedMap<String, Long> offsets) throws IOException {
        StringBuilder sb = new StringBuilder();
        offsets.forEach((k, v) -> sb.append(k).append('=').append(v).append('\n'));
        Path tmp = dir.resolve(group + SUFFIX + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = StandardCharsets.UTF_8.encode(sb.toString());
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(group + SUFFIX),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}
