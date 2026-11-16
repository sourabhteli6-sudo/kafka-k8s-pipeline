package com.pipeline;

import com.pipeline.producer.Producer;
import com.pipeline.consumer.Consumer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.kafka.KafkaContainer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(120)
class DeliveryTest {
    @Test void deliveryFailureReplayAndCommittedRestart() throws Exception {
        try (var broker = new KafkaContainer("apache/kafka-native:4.0.0")) {
            broker.start();
            String topic = "delivery-" + UUID.randomUUID();
            String group = "group-" + UUID.randomUUID();
            String bootstrap = broker.getBootstrapServers();
            try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(15, TimeUnit.SECONDS);
            }
            var record = Producer.eventRecord(topic, 42);
            try (var producer = new KafkaProducer<String, String>(new Producer.Config(bootstrap, topic, 0, 1).properties())) {
                producer.send(record).get(15, TimeUnit.SECONDS);
            }
            var config = new Consumer.Config(bootstrap, topic, group);
            // Simulate processing failure before the source offset is committed.
            assertThrows(IllegalStateException.class, () -> Consumer.run(new KafkaConsumer<>(config.properties()), topic,
                    new AtomicBoolean(), r -> { throw new IllegalStateException("crash before commit"); }));
            var received = new AtomicBoolean();
            Consumer.run(new KafkaConsumer<>(config.properties()), topic, received, r -> {
                assertEquals(record.key(), r.key());
                assertEquals(record.value(), r.value());
                received.set(true);
            });
            assertTrue(received.get(), "Known producer event must replay after failure");
            try (var restarted = new KafkaConsumer<String, String>(config.properties())) {
                restarted.subscribe(List.of(topic));
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline) assertTrue(restarted.poll(Duration.ofMillis(500)).isEmpty(), "Committed event must not replay");
                assertFalse(restarted.assignment().isEmpty(), "Restarted consumer must actually join the group");
            }
        }
    }
    @Test void unavailableBrokerFailsWithinBound() throws Exception {
        try (var producer = new KafkaProducer<String, String>(new Producer.Config("127.0.0.1:1", "missing", 0, 1).properties())) {
            var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> producer.send(new ProducerRecord<>("missing", "key", "value")).get(15, TimeUnit.SECONDS));
            assertInstanceOf(org.apache.kafka.common.errors.TimeoutException.class, failure.getCause());
        }
    }
}
