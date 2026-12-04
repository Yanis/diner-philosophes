package fr.master.philo.philosopher.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Sections 3.1 / 3.2 : le philosophe demande ses DEUX fourchettes en une seule requête.
 * Si le superviseur refuse, il ne garde rien et réessaie après un délai aléatoire
 * (le hasard évite que tous réessaient au même instant, comme dans Ethernet).
 * Que le superviseur utilise un verrou ou non est décidé côté superviseur (PAIR_LOCKED / PAIR_UNSAFE).
 */
public class PairSupervisorStrategy implements ForkStrategy {

    private static final Logger log = LoggerFactory.getLogger(PairSupervisorStrategy.class);
    private final SupervisorClient supervisor;
    private final int me;
    private final AtomicLong refusals = new AtomicLong();

    public PairSupervisorStrategy(SupervisorClient supervisor, int me) {
        this.supervisor = supervisor;
        this.me = me;
    }

    @Override
    public void acquire(List<Integer> forks) throws InterruptedException {
        while (true) {
            try {
                if (supervisor.acquirePair(me, forks.get(0), forks.get(1))) return;
                refusals.incrementAndGet();
            } catch (Exception e) {
                log.warn("Superviseur injoignable : {}", e.getMessage());
            }
            Thread.sleep(ThreadLocalRandom.current().nextLong(20, 120));
        }
    }

    @Override
    public void release(List<Integer> forks) {
        try {
            supervisor.releasePair(me, forks.get(0), forks.get(1));
        } catch (Exception e) {
            log.warn("Impossible de rendre {} : {}", forks, e.getMessage());
        }
    }

    @Override
    public Map<String, Object> status() {
        return Map.of("refusals", refusals.get());
    }
}
