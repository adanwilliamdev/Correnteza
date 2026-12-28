package com.correnteza.storage;

import java.util.HashMap;
import java.util.Map;

/**
 * Último trecho gravado por cada produtor idempotente numa partição. É o que permite
 * reconhecer um reenvio. O estado é reconstruído lendo o próprio log.
 *
 * Um trecho é contíguo tanto em sequência quanto em offset.
 */
final class ProducerStates {
    record Run(int firstSequence, int lastSequence, long firstOffset) {
        long offsetOf(int sequence) {
            return firstOffset + (sequence - firstSequence);
        }

        long lastOffset() {
            return offsetOf(lastSequence);
        }
    }

    private final Map<Long, Run> runs = new HashMap<>();

    Run get(long producerId) {
        return runs.get(producerId);
    }

    void track(Record r) {
        if (r.producerId() == 0) return;
        Run run = runs.get(r.producerId());
        boolean continues = run != null
                && r.sequence() == run.lastSequence() + 1
                && r.offset() == run.lastOffset() + 1;
        runs.put(r.producerId(), continues
                ? new Run(run.firstSequence(), r.sequence(), run.firstOffset())
                : new Run(r.sequence(), r.sequence(), r.offset()));
    }
}
