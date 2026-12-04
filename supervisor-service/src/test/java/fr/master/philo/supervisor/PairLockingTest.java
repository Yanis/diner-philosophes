package fr.master.philo.supervisor;

import fr.master.philo.common.Mode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sections 3.1 et 3.2 : même scénario concurrent, avec et sans verrou.
 * N philosophes demandent (F_i, F_i+1) exactement en même temps, plusieurs fois.
 * On compte les "violations" : un philosophe obtient une fourchette déjà utilisée par un autre.
 */
class PairLockingTest {

    private static final int N = 5;
    private static final int ROUNDS = 20;

    private int runScenario(Mode mode) throws Exception {
        ForkTable table = new ForkTable(N, 5, mode);
        AtomicIntegerArray inUse = new AtomicIntegerArray(N); // vérité terrain : qui utilise vraiment
        AtomicInteger violations = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(N);

        for (int round = 0; round < ROUNDS; round++) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                final int philo = i, a = i, b = (i + 1) % N;
                fs.add(pool.submit(() -> {
                    start.await();                          // tous partent au même instant
                    if (table.acquirePair(philo, a, b)) {
                        // si la fourchette était déjà marquée "utilisée", le superviseur s'est trompé
                        if (!inUse.compareAndSet(a, 0, 1)) violations.incrementAndGet();
                        if (!inUse.compareAndSet(b, 0, 1)) violations.incrementAndGet();
                        Thread.sleep(2);                    // il mange
                        inUse.set(a, 0);
                        inUse.set(b, 0);
                        table.releasePair(philo, a, b);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : fs) f.get();
        }
        pool.shutdown();
        return violations.get();
    }

    @Test
    @DisplayName("3.1 Sans verrou : des fourchettes sont attribuées deux fois")
    void sansVerrouIlYADesViolations() throws Exception {
        assertThat(runScenario(Mode.PAIR_UNSAFE)).isGreaterThan(0);
    }

    @Test
    @DisplayName("3.2 Avec verrou : aucune violation")
    void avecVerrouAucuneViolation() throws Exception {
        assertThat(runScenario(Mode.PAIR_LOCKED)).isZero();
    }

    @Test
    @DisplayName("3.2 Tout ou rien : un refus ne réserve aucune fourchette")
    void toutOuRien() {
        ForkTable table = new ForkTable(N, 0, Mode.PAIR_LOCKED);
        assertThat(table.acquirePair(0, 0, 1)).isTrue();
        assertThat(table.acquirePair(1, 1, 2)).isFalse();
        assertThat(table.owners()[2]).as("F2 n'a pas été réservée à moitié").isEqualTo(ForkTable.FREE);
    }

    @Test
    @DisplayName("3.2 Seul le propriétaire peut rendre ses fourchettes")
    void seulLeProprietaireRend() {
        ForkTable table = new ForkTable(N, 0, Mode.PAIR_LOCKED);
        table.acquirePair(0, 0, 1);
        table.releasePair(3, 0, 1);
        assertThat(table.owners()[0]).isEqualTo(0);
    }
}
