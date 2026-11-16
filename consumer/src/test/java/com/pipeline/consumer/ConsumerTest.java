package com.pipeline.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class ConsumerTest {
    private static class TrackingConsumer extends MockConsumer<String, String> {
        int commits;
        TrackingConsumer() { super(OffsetResetStrategy.EARLIEST); }
        @Override public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, java.time.Duration timeout) {
            commits++;
            super.commitSync(offsets, timeout);
        }
    }
    private final TopicPartition p0 = new TopicPartition("test", 0);
    private final TopicPartition p1 = new TopicPartition("test", 1);
    @Test void commitsNextOffsetIndependentlyPerPartition() throws Exception {
        var batch = new ConsumerRecords<>(Map.of(
            p0, List.of(new ConsumerRecord<>("test", 0, 4, "key", "a"), new ConsumerRecord<>("test", 0, 5, "key", "b")),
            p1, List.of(new ConsumerRecord<>("test", 1, 2, "key", "c"))));
        var seen = new java.util.ArrayList<String>();
        var offsets = Consumer.processBatch(batch, r -> seen.add(r.value()));
        assertEquals(3, seen.size());
        assertEquals(6, offsets.get(p0).offset());
        assertEquals(3, offsets.get(p1).offset());
    }
    @Test void processingFailureClosesWithoutCommittingPastFailure() {
        var mock = new TrackingConsumer();
        mock.schedulePollTask(() -> {
            mock.rebalance(List.of(p0));
            mock.updateBeginningOffsets(Map.of(p0, 0L));
            mock.addRecord(new ConsumerRecord<>("test", 0, 0, "key", "ok"));
            mock.addRecord(new ConsumerRecord<>("test", 0, 1, "key", "bad"));
            mock.addRecord(new ConsumerRecord<>("test", 0, 2, "key", "unprocessed"));
        });
        var seen = new java.util.ArrayList<String>();
        assertThrows(IllegalStateException.class, () -> Consumer.run(mock, "test", new AtomicBoolean(), r -> {
            if (r.value().equals("bad")) throw new IllegalStateException("processing failed");
            seen.add(r.value());
        }));
        assertEquals(List.of("ok"), seen);
        assertEquals(0, mock.commits, "A failed batch must not commit even its earlier successful record");
        assertTrue(mock.closed());
    }
    @Test void shutdownWakeupIsExpectedButOtherWakeupsFail() throws Exception {
        var stopping = new AtomicBoolean();
        var mock = new MockConsumer<String, String>(OffsetResetStrategy.EARLIEST);
        mock.schedulePollTask(() -> { stopping.set(true); mock.wakeup(); });
        Consumer.run(mock, "test", stopping, r -> fail("No record expected"));
        assertTrue(mock.closed());
        var unexpected = new MockConsumer<String, String>(OffsetResetStrategy.EARLIEST);
        unexpected.wakeup();
        assertThrows(WakeupException.class, () -> Consumer.run(unexpected, "test", new AtomicBoolean(), r -> {}));
        assertTrue(unexpected.closed());
    }
    @Test void successfulRunCommitsAndCloses() throws Exception {
        var mock = new TrackingConsumer();
        var stopping = new AtomicBoolean();
        mock.schedulePollTask(() -> {
            mock.rebalance(List.of(p0));
            mock.updateBeginningOffsets(Map.of(p0, 0L));
            mock.addRecord(new ConsumerRecord<>("test", 0, 0, "key", "value"));
        });
        Consumer.run(mock, "test", stopping, r -> stopping.set(true));
        assertEquals(1, mock.commits);
        assertTrue(mock.closed());
    }
    @Test void validatesConfigAndDisablesAutoCommit() {
        var config = Consumer.Config.from(Map.of("KAFKA_GROUP_ID", "unique"));
        assertEquals("unique", config.properties().get("group.id"));
        assertEquals("false", config.properties().get("enable.auto.commit"));
        assertThrows(IllegalArgumentException.class, () -> Consumer.Config.from(Map.of("KAFKA_GROUP_ID", "")));
    }
}
