package fr.master.philo.monitor;

import fr.master.philo.common.PhilosopherEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.stereotype.Component;

/**
 * Section 6 : réception ASYNCHRONE des événements via Kafka.
 * Activé seulement si monitor.kafka.enabled=true (sinon les événements arrivent en HTTP).
 *
 * Le topic n'a qu'UNE partition : Kafka garantit l'ordre à l'intérieur d'une partition,
 * et les philosophes envoient de façon synchrone (send().get()), donc le DONE de A
 * est dans le log avant le EATING de B qui récupère la fourchette de A.
 */
@Configuration
@ConditionalOnProperty(name = "monitor.kafka.enabled", havingValue = "true")
public class KafkaEventsConfig {

    @Bean
    NewTopic philoEventsTopic(@Value("${monitor.kafka.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).build();
    }

    @Component
    @ConditionalOnProperty(name = "monitor.kafka.enabled", havingValue = "true")
    static class Listener {
        private final MonitorStore store;

        Listener(MonitorStore store) {
            this.store = store;
        }

        @KafkaListener(topics = "${monitor.kafka.topic}")
        void onEvent(PhilosopherEvent event) {
            store.record(event);
        }
    }
}
