package com.pipeline.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** At-least-once console processing; console output is not a durable sink. */
public class Consumer {
    @FunctionalInterface
    public interface RecordProcessor { void process(ConsumerRecord<String, String> record) throws Exception; }
    public record Config(String bootstrapServers, String topic, String groupId) {
        public static Config from(Map<String, String> env) {
            String bootstrap = env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka:9092");
            String topic = env.getOrDefault("KAFKA_TOPIC", "sample-events");
            String group = env.getOrDefault("KAFKA_GROUP_ID", "sample-consumer-group");
            if (bootstrap.isBlank() || topic.isBlank() || group.isBlank()) throw new IllegalArgumentException("Kafka configuration must not be blank");
            return new Config(bootstrap, topic, group);
        }
        public Properties properties() {
            Properties props = new Properties();
            props.put("bootstrap.servers", bootstrapServers);
            props.put("group.id", groupId);
            props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            props.put("auto.offset.reset", "earliest");
            props.put("enable.auto.commit", "false");
            props.put("allow.auto.create.topics", "false");
            props.put("max.poll.records", "100");
            props.put("default.api.timeout.ms", "5000");
            return props;
        }
    }
    /** Return next offsets only if the entire batch succeeds. A failure commits nothing. */
    public static Map<TopicPartition, OffsetAndMetadata> processBatch(
            ConsumerRecords<String, String> records, RecordProcessor processor) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            processor.process(record);
            offsets.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));
        }
        return offsets;
    }
    public static void printRecord(ConsumerRecord<String, String> record) {
        System.out.printf("Received: topic=%s partition=%d offset=%d key=%s | %s%n",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
        if (System.out.checkError()) throw new IllegalStateException("Console write failed");
    }
    public static void run(org.apache.kafka.clients.consumer.Consumer<String, String> consumer,
                           String topic, AtomicBoolean stopping, RecordProcessor processor) throws Exception {
        try {
            consumer.subscribe(Collections.singletonList(topic));
            while (!stopping.get()) {
                var records = consumer.poll(Duration.ofSeconds(1));
                var offsets = processBatch(records, processor);
                if (!offsets.isEmpty()) consumer.commitSync(offsets, Duration.ofSeconds(5));
            }
        } catch (WakeupException e) {
            if (!stopping.get()) throw e;
        } finally {
            consumer.close(Duration.ofSeconds(5));
        }
    }
    public static void main(String[] args) throws Exception {
        Config config = Config.from(System.getenv());
        AtomicBoolean stopping = new AtomicBoolean();
        CountDownLatch stopped = new CountDownLatch(1);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config.properties());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping.set(true);
            consumer.wakeup(); // The only KafkaConsumer operation allowed on the hook thread.
            try { stopped.await(20, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "consumer-shutdown"));
        try {
            run(consumer, config.topic(), stopping, Consumer::printRecord);
            System.out.println("Consumer stopped normally");
        } finally { stopped.countDown(); }
    }
}
