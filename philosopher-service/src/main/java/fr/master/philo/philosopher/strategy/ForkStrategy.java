package fr.master.philo.philosopher.strategy;

import java.util.List;
import java.util.Map;

/**
 * "Comment j'obtiens mes fourchettes" : c'est la SEULE chose qui change d'une section à l'autre.
 * (Patron de conception Stratégie : la boucle du philosophe ne connaît que cette interface.)
 */
public interface ForkStrategy {

    /** Bloque jusqu'à ce que le philosophe possède toutes les fourchettes demandées. */
    void acquire(List<Integer> forks) throws InterruptedException;

    /** Rend les fourchettes après le repas. */
    void release(List<Integer> forks);

    /** État interne pour le tableau de bord. */
    default Map<String, Object> status() {
        return Map.of();
    }
}
