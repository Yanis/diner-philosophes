package fr.master.philo.monitor;

import fr.master.philo.common.EventType;
import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MonitorStoreTest {

    private static PhilosopherEvent ev(int id, EventType t, long lamport, Integer... forks) {
        return new PhilosopherEvent(id, t, lamport, List.of(forks), System.currentTimeMillis(), Mode.TOKEN, null);
    }

    @Test
    void detecteDeuxPhilosophesQuiMangentAvecLaMemeFourchette() {
        MonitorStore s = new MonitorStore(1000);
        s.record(ev(0, EventType.EATING, 1, 0, 1));
        s.record(ev(1, EventType.EATING, 1, 1, 2)); // fourchette 1 partagée -> violation
        assertThat(s.violations()).hasSize(1);
        assertThat(s.violations().get(0).fork()).isEqualTo(1);
    }

    @Test
    void pasDeViolationSiLePremierAFiniAvant() {
        MonitorStore s = new MonitorStore(1000);
        s.record(ev(0, EventType.EATING, 1, 0, 1));
        s.record(ev(0, EventType.DONE, 2, 0, 1));
        s.record(ev(1, EventType.EATING, 3, 1, 2));
        assertThat(s.violations()).isEmpty();
    }

    @Test
    void historiqueTrieParLamportPuisIdentifiant() {
        MonitorStore s = new MonitorStore(1000);
        s.record(ev(2, EventType.HUNGRY, 5));
        s.record(ev(1, EventType.HUNGRY, 5));
        s.record(ev(0, EventType.HUNGRY, 3));
        assertThat(s.orderedHistory(10)).extracting(PhilosopherEvent::philosopherId).containsExactly(0, 1, 2);
    }

    @Test
    void compteLesArriveesDansLeDesordre() {
        MonitorStore s = new MonitorStore(1000);
        s.record(ev(0, EventType.EATING, 7, 0, 1));
        s.record(ev(0, EventType.HUNGRY, 6)); // arrivé après, mais logiquement avant
        assertThat(s.outOfOrderArrivals()).isEqualTo(1);
    }

    @Test
    void soupconneUnInterblocageQuandToutLeMondeAFaimTropLongtemps() throws Exception {
        MonitorStore s = new MonitorStore(50);
        for (int i = 0; i < 3; i++) s.record(ev(i, EventType.HUNGRY, 1));
        assertThat(s.deadlockSuspected(3)).isFalse();
        Thread.sleep(80);
        assertThat(s.deadlockSuspected(3)).isTrue();
    }

    @Test
    void indiceDeJain() {
        MonitorStore s = new MonitorStore(1000);
        s.record(ev(0, EventType.EATING, 1, 0));
        s.record(ev(0, EventType.DONE, 2, 0));
        s.record(ev(1, EventType.EATING, 1, 1));
        assertThat(s.jainFairness()).isEqualTo(1.0);  // 1 repas chacun : parfaitement équitable
        s.record(ev(1, EventType.DONE, 2, 1));
        s.record(ev(1, EventType.EATING, 3, 1));
        assertThat(s.jainFairness()).isLessThan(1.0); // 1 contre 2
    }
}
