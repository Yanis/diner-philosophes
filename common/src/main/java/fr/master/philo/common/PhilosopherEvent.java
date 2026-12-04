package fr.master.philo.common;

import java.util.List;

/**
 * Un événement émis par un philosophe.
 *
 * @param philosopherId identifiant du philosophe (0..N-1)
 * @param type          HUNGRY, EATING ou DONE
 * @param lamport       valeur de l'horloge logique du philosophe au moment de l'événement
 * @param forks         fourchettes concernées (vide en mode SPOILED)
 * @param wallTime      heure physique (ms), uniquement pour l'affichage et les durées
 * @param mode          mode dans lequel tournait le philosophe
 * @param url           adresse HTTP du philosophe (le moniteur s'en sert pour le piloter)
 */
public record PhilosopherEvent(
        int philosopherId,
        EventType type,
        long lamport,
        List<Integer> forks,
        long wallTime,
        Mode mode,
        String url) {

    public PhilosopherEvent {
        forks = forks == null ? List.of() : List.copyOf(forks);
    }
}
