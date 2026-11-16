package com.pipeline.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class Producer {
    private static final ObjectMapper JSON = new ObjectMapper();
    public record Event(String eventId, long sequence, String type, String source, long timestamp) {}

    public record Config(String bootstrapServers, String topic, long intervalMs, long maxEvents) {
        public static Config from(Map<String, String> env) {
            String bootstrap = required(env, "KAFKA_BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka:9092");
            String topic = required(env, "KAFKA_TOPIC", "sample-events");
            long interval = Long.parseLong(env.getOrDefault("PUBLISH_INTERVAL_MS", "2000"));
            long maxEvents = Long.parseLong(env.getOrDefault("MAX_EVENTS", "0"));
            if (interval < 0 || maxEvents < 0) throw new IllegalArgumentException("Interval and max events must be nonnegative");
            return new Config(bootstrap, topic, interval, maxEvents);
        }
        public Properties properties() {
            Properties props = new Properties();
            props.put("bootstrap.servers", bootstrapServers);
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("acks", "all");
            props.put("enable.idempotence", "true");
            props.put("max.block.ms", "5000");
            props.put("request.timeout.ms", "5000");
            props.put("delivery.timeout.ms", "10000");
            return props;
        }
    }
    private static String required(Map<String, String> env, String name, String fallback) {
        String value = env.getOrDefault(name, fallback);
        if (value.isBlank()) throw new IllegalArgumentException(name + " must not be blank");
        return value;
    }
    public static ProducerRecord<String, String> eventRecord(String topic, long sequence) throws JsonProcessingException {
        Event event = new Event(UUID.randomUUID().toString(), sequence, "sample", "producer-v1", System.currentTimeMillis());
        // Kafka hashes keys: three keys do not guarantee three distinct partitions.
        return new ProducerRecord<>(topic, "event-" + (sequence % 3), JSON.writeValueAsString(event));
    }
    public static void main(String[] args) throws Exception {
        Config config = Config.from(System.getenv());
        CountDownLatch stopping = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping.countDown();
            try { stopped.await(25, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "producer-shutdown"));
        KafkaProducer<String, String> producer = null;
        try {
            producer = new KafkaProducer<>(config.properties());
            long sequence = 0;
            while (stopping.getCount() != 0 && (config.maxEvents() == 0 || sequence < config.maxEvents())) {
                var record = eventRecord(config.topic(), sequence++);
                var metadata = producer.send(record).get(12, TimeUnit.SECONDS);
                System.out.printf("Sent: topic=%s partition=%d offset=%d key=%s | %s%n",
                        metadata.topic(), metadata.partition(), metadata.offset(), record.key(), record.value());
                if (stopping.await(config.intervalMs(), TimeUnit.MILLISECONDS)) break;
            }
            System.out.println("Producer stopping normally");
        } finally {
            try { if (producer != null) producer.close(Duration.ofSeconds(5)); }
            finally { stopped.countDown(); }
        }
    }
}
