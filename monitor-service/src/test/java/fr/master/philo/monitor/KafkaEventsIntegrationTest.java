package fr.master.philo.monitor;

import fr.master.philo.common.EventType;
import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Section 6 : les événements passent par Kafka. Un broker Kafka EMBARQUÉ est démarré pour le test ;
 * on publie comme le fait un philosophe (même sérialiseur JSON, sans en-têtes de type)
 * et on vérifie que le moniteur les reçoit dans l'ordre.
 */
@SpringBootTest(properties = {
        "monitor.kafka.enabled=true",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.consumer.auto-offset-reset=earliest"})
@EmbeddedKafka(partitions = 1, topics = "philo-events")
class KafkaEventsIntegrationTest {

    @Autowired
    MonitorStore store;
    @Autowired
    EmbeddedKafkaBroker broker;

    @Test
    @DisplayName("Un événement publié dans Kafka arrive au moniteur")
    void evenementsViaKafka() throws Exception {
        Map<String, Object> cfg = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class,
                JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        KafkaTemplate<String, Object> kafka = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(cfg));
        long now = System.currentTimeMillis();
        kafka.send("philo-events", "3", new PhilosopherEvent(3, EventType.HUNGRY, 1, List.of(3, 4), now, Mode.TOKEN, null)).get();
        kafka.send("philo-events", "3", new PhilosopherEvent(3, EventType.EATING, 2, List.of(3, 4), now + 5, Mode.TOKEN, null)).get();

        long deadline = System.currentTimeMillis() + 20_000;
        while (store.totalEvents() < 2 && System.currentTimeMillis() < deadline) Thread.sleep(100);
        assertThat(store.totalEvents()).isEqualTo(2);
        assertThat(store.isEating(3)).isTrue();
    }
}
