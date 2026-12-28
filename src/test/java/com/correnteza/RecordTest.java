package com.correnteza;

import com.correnteza.storage.Record;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.*;

class RecordTest {
    @Test
    void roundTrip() {
        Record r = new Record(42, 1000, 7, 3, "abc".getBytes(), "hello".getBytes());
        Record back = Record.deserialize(ByteBuffer.wrap(r.serialize()));
        assertNotNull(back);
        assertEquals(42, back.offset());
        assertEquals(1000, back.timestamp());
        assertEquals(7, back.producerId());
        assertEquals(3, back.sequence());
        assertArrayEquals(r.key(), back.key());
        assertArrayEquals(r.value(), back.value());
    }

    @Test
    void nullKeyAndTombstone() {
        Record back = Record.deserialize(ByteBuffer.wrap(new Record(0, 1, 0, 0, null, null).serialize()));
        assertNotNull(back);
        assertNull(back.key());
        assertTrue(back.isTombstone());
    }

    @Test
    void anyFlippedByteIsDetected() {
        byte[] ser = new Record(1, 2, 7, 3, "k".getBytes(), "v".getBytes()).serialize();
        for (int i = 0; i < ser.length; i++) {
            byte[] bad = ser.clone();
            bad[i] ^= 0x55;
            assertNull(Record.deserialize(ByteBuffer.wrap(bad)), "byte " + i);
        }
    }

    @Test
    void truncatedInputDoesNotMoveBuffer() {
        byte[] ser = new Record(1, 2, 7, 3, "key".getBytes(), "value".getBytes()).serialize();
        for (int len = 0; len < ser.length; len++) {
            ByteBuffer buf = ByteBuffer.wrap(ser, 0, len);
            assertNull(Record.deserialize(buf));
            assertEquals(0, buf.position());
        }
    }
}
