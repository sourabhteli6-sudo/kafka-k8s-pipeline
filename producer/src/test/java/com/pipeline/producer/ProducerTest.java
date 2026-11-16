package com.pipeline.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class ProducerTest {
    @Test void eventIdentityAndKeyOrdering() throws Exception {
        var mapper = new ObjectMapper();
        var first = Producer.eventRecord("test", 0);
        var restart = Producer.eventRecord("test", 0);
        var event = mapper.readValue(first.value(), Producer.Event.class);
        assertNotEquals(event.eventId(), mapper.readTree(restart.value()).get("eventId").asText());
        assertDoesNotThrow(() -> UUID.fromString(event.eventId()));
        assertEquals(0, event.sequence());
        assertEquals("sample", event.type());
        assertTrue(event.timestamp() > 0);
        assertEquals("test", first.topic());
        assertEquals(first.key(), Producer.eventRecord("test", 3).key());
        assertNull(first.partition(), "Kafka must hash keys rather than force partition rotation");
    }
    @Test void configurationIsValidated() {
        var config = Producer.Config.from(Map.of("PUBLISH_INTERVAL_MS", "5", "MAX_EVENTS", "2"));
        assertEquals(5, config.intervalMs());
        assertEquals(2, config.maxEvents());
        assertEquals("all", config.properties().get("acks"));
        assertEquals("true", config.properties().get("enable.idempotence"));
        assertThrows(IllegalArgumentException.class, () -> Producer.Config.from(Map.of("PUBLISH_INTERVAL_MS", "-1")));
        assertThrows(IllegalArgumentException.class, () -> Producer.Config.from(Map.of("MAX_EVENTS", "-1")));
        assertThrows(IllegalArgumentException.class, () -> Producer.Config.from(Map.of("KAFKA_TOPIC", " ")));
        assertThrows(NumberFormatException.class, () -> Producer.Config.from(Map.of("PUBLISH_INTERVAL_MS", "oops")));
    }
}
