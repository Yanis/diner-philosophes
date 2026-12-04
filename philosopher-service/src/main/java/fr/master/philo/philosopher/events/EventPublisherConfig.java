package fr.master.philo.philosopher.events;

import fr.master.philo.philosopher.PhilosopherProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

/** Choix du transport des événements selon philo.events-transport (http | kafka | none). */
@Configuration
public class EventPublisherConfig {

    @Bean
    EventPublisher eventPublisher(PhilosopherProperties props, ObjectProvider<KafkaTemplate<String, Object>> kafka) {
        return switch (props.eventsTransport()) {
            case "kafka" -> new KafkaEventPublisher(kafka.getObject(), props.eventsTopic());
            case "none" -> event -> { };
            default -> new HttpEventPublisher(props.monitorUrl());
        };
    }
}
