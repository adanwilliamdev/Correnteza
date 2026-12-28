package com.correnteza.broker;

import java.util.concurrent.atomic.LongAdder;

final class Metrics {
    final LongAdder recordsProduced = new LongAdder();
    final LongAdder recordsFetched = new LongAdder();
    final LongAdder duplicates = new LongAdder();
    final LongAdder requestErrors = new LongAdder();
    final LongAdder rejectedConnections = new LongAdder();
    final LongAdder appendNanos = new LongAdder();
    final LongAdder appendBatches = new LongAdder();
}
