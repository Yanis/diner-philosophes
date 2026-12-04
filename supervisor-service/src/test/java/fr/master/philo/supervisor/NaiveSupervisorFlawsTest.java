package fr.master.philo.supervisor;

import fr.master.philo.common.Mode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Section 2 : "Donner une implémentation naïve, puis recenser ses failles à l'aide d'un jeu de tests."
 *
 * ATTENTION à la lecture : ces tests PASSENT quand la faille EST présente.
 * Chaque test est une preuve exécutable d'un défaut de la version naïve.
 */
class NaiveSupervisorFlawsTest {

    private static final int N = 5;

    @Test
    @DisplayName("Faille 1 : check-then-act → une fourchette attribuée à deux philosophes")
    void doubleAttribution() throws Exception {
        ForkTable table = new ForkTable(N, 20, Mode.NAIVE);
        CountDownLatch bothChecked = new CountDownLatch(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<Future<Boolean>> results = new ArrayList<>();

        for (int philo : new int[]{0, 1}) {
            results.add(pool.submit(() -> {
                boolean free = table.isAvailable(1);   // appel HTTP n°1 : "est-elle libre ?"
                bothChecked.countDown();
                bothChecked.await();                   // les deux ont vu "libre"…
                return free && table.naiveAcquire(1, philo); // appel HTTP n°2 : "je la prends"
            }));
        }
        boolean p0 = results.get(0).get();
        boolean p1 = results.get(1).get();
        pool.shutdown();

        assertThat(p0).as("P0 croit avoir F1").isTrue();
        assertThat(p1).as("P1 croit aussi avoir F1").isTrue();   // ← violation d'exclusion mutuelle
    }

    @Test
    @DisplayName("Faille 2 : interblocage quand chacun prend sa fourchette gauche")
    void interblocage() throws Exception {
        ForkTable table = new ForkTable(N, 0, Mode.NAIVE);
        CyclicBarrier everyoneHasLeft = new CyclicBarrier(N);
        AtomicInteger gotRight = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(N);
        List<Future<?>> fs = new ArrayList<>();

        for (int i = 0; i < N; i++) {
            final int philo = i, left = i, right = (i + 1) % N;
            fs.add(pool.submit(() -> {
                if (table.isAvailable(left)) table.naiveAcquire(left, philo);
                everyoneHasLeft.await();                       // tout le monde tient sa gauche
                long deadline = System.currentTimeMillis() + 500;
                while (System.currentTimeMillis() < deadline) { // le philosophe naïf attend la droite
                    if (table.isAvailable(right)) { table.naiveAcquire(right, philo); gotRight.incrementAndGet(); return null; }
                    Thread.sleep(10);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get();
        pool.shutdown();

        // Attente circulaire : P0 attend F1 (tenue par P1), P1 attend F2 (P2), …, P4 attend F0 (P0).
        assertThat(gotRight.get()).as("personne n'obtient sa fourchette droite").isZero();
    }

    @Test
    @DisplayName("Faille 3 : un philosophe peut rendre une fourchette qui ne lui appartient pas")
    void liberationParUnAutre() {
        ForkTable table = new ForkTable(N, 0, Mode.NAIVE);
        table.naiveAcquire(0, 0);
        table.naiveRelease(0, 3);   // P3 rend la fourchette de P0
        assertThat(table.isAvailable(0)).isTrue(); // F0 est "libre" alors que P0 mange avec !
    }

    @Test
    @DisplayName("Faille 4 : aucun contrôle de cohérence (fourchette non voisine, prise écrasée)")
    void aucunControleDeCoherence() {
        ForkTable table = new ForkTable(N, 0, Mode.NAIVE);
        table.naiveAcquire(3, 0);   // P0 prend F3 qui n'est pas à côté de lui : accepté
        table.naiveAcquire(3, 2);   // P2 prend F3 alors que P0 l'a : accepté, P0 est écrasé
        assertThat(table.owners()[3]).isEqualTo(2);
    }

    @Test
    @DisplayName("Faille 5 : famine — aucune file d'attente, même AVEC verrou (pas d'équité)")
    void famine() {
        // P1 veut (F1,F2). P0 utilise (F0,F1) et P2 utilise (F2,F3). Ils se relaient de façon
        // à ce que F1 ou F2 soit toujours prise : P1 ne voit jamais les deux libres en même temps.
        ForkTable table = new ForkTable(N, 0, Mode.PAIR_LOCKED);
        int p1Success = 0;
        table.acquirePair(0, 0, 1);
        for (int round = 0; round < 100; round++) {
            table.acquirePair(2, 2, 3);                       // P2 prend avant que P0 ne rende
            if (table.acquirePair(1, 1, 2)) p1Success++;      // P1 essaie : F1 et F2 prises
            table.releasePair(0, 0, 1);
            if (table.acquirePair(1, 1, 2)) p1Success++;      // F1 libre mais F2 prise
            table.acquirePair(0, 0, 1);                       // P0 reprend avant P1
            table.releasePair(2, 2, 3);
            if (table.acquirePair(1, 1, 2)) p1Success++;      // F2 libre mais F1 prise
        }
        assertThat(p1Success).as("P1 n'a jamais mangé en 100 tours").isZero();
    }
}
