package fr.master.philo.philosopher.events;

import fr.master.philo.common.PhilosopherEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.TimeUnit;

/**
 * Section 6 : publication dans le topic Kafka "philo-events".
 * On attend l'accusé de réception du broker (get) pour garder l'ordre DONE(A) avant EATING(B).
 */
public class KafkaEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);
    private final KafkaTemplate<String, Object> kafka;
    private final String topic;

    public KafkaEventPublisher(KafkaTemplate<String, Object> kafka, String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @Override
    public void publish(PhilosopherEvent event) {
        try {
            kafka.send(topic, String.valueOf(event.philosopherId()), event).get(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Kafka indisponible : {}", e.getMessage());
        }
    }
}
