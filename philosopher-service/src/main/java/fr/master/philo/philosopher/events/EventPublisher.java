package fr.master.philo.philosopher.events;

import fr.master.philo.common.PhilosopherEvent;

/**
 * Publication des événements HUNGRY / EATING / DONE vers le moniteur.
 * Deux implémentations : HTTP (synchrone) et Kafka (asynchrone, section 6).
 * La publication est BLOQUANTE jusqu'à l'accusé de réception : c'est ce qui garantit
 * que le moniteur voit le DONE d'un philosophe avant le EATING du suivant.
 */
public interface EventPublisher {
    void publish(PhilosopherEvent event);
}
