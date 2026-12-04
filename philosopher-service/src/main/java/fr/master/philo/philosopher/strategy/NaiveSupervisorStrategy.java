package fr.master.philo.philosopher.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * Section 2 : implémentation NAÏVE avec superviseur.
 * Pour chaque fourchette (gauche puis droite) :
 *    1. "est-elle disponible ?"  (GET)
 *    2. si oui, "je la prends"   (POST)
 * Le philosophe garde la gauche pendant qu'il attend la droite → interblocage possible.
 * Entre 1 et 2, un autre philosophe peut prendre la fourchette → double attribution.
 */
public class NaiveSupervisorStrategy implements ForkStrategy {

    private static final Logger log = LoggerFactory.getLogger(NaiveSupervisorStrategy.class);
    private final SupervisorClient supervisor;
    private final int me;
    private volatile String waitingFor = "-";

    public NaiveSupervisorStrategy(SupervisorClient supervisor, int me) {
        this.supervisor = supervisor;
        this.me = me;
    }

    @Override
    public void acquire(List<Integer> forks) throws InterruptedException {
        for (int fork : forks) {                 // d'abord la gauche, puis la droite
            waitingFor = "F" + fork;
            while (true) {
                try {
                    if (supervisor.isAvailable(fork) && supervisor.acquire(fork, me)) break;
                } catch (Exception e) {
                    log.warn("Superviseur injoignable : {}", e.getMessage());
                }
                Thread.sleep(50);                // on réessaie… en gardant la fourchette gauche !
            }
        }
        waitingFor = "-";
    }

    @Override
    public void release(List<Integer> forks) {
        for (int fork : forks) {
            try {
                supervisor.release(fork, me);
            } catch (Exception e) {
                log.warn("Impossible de rendre F{} : {}", fork, e.getMessage());
            }
        }
    }

    @Override
    public Map<String, Object> status() {
        return Map.of("waitingFor", waitingFor);
    }
}
