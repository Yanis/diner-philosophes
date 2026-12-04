package fr.master.philo.philosopher.strategy;

import java.util.List;

/** Section 1 : philosophes gâtés. Chacun a ses propres couverts, rien à attendre. */
public class SpoiledStrategy implements ForkStrategy {
    @Override
    public void acquire(List<Integer> forks) {
        // rien : aucune ressource partagée
    }

    @Override
    public void release(List<Integer> forks) {
        // rien
    }
}
