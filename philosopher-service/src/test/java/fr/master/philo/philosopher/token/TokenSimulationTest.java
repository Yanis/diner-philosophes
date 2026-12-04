package fr.master.philo.philosopher.token;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests de CONCURRENCE et de RÉSILIENCE du protocole à jetons (section 4, points 3 et 4).
 * N philosophes tournent en parallèle (un thread chacun) sur un réseau simulé.
 *
 * Vérité terrain : un tableau "qui utilise la fourchette f" mis à jour par compareAndSet.
 * Si un philosophe commence à manger avec une fourchette déjà utilisée, le CAS échoue
 * → on compte une VIOLATION. Le protocole est correct si violations == 0.
 * Si tous les repas se terminent avant le délai, il n'y a eu NI INTERBLOCAGE NI FAMINE.
 */
class TokenSimulationTest {

    private InMemoryNetwork net;

    @AfterEach
    void tearDown() {
        if (net != null) net.shutdown();
    }

    /** Résultat d'une simulation. */
    record Outcome(int violations, boolean finished, int[] meals, long[] maxWaitMs) {
        double jain() {
            double s = 0, s2 = 0;
            for (int m : meals) { s += m; s2 += (double) m * m; }
            return s2 == 0 ? 1 : s * s / (meals.length * s2);
        }
    }

    /**
     * @param mealsEach  nombre de repas par philosophe (≤0 : on tourne pendant durationMs)
     * @param random     fourchettes quelconques (true) ou voisines (false)
     */
    private Outcome simulate(int n, int mealsEach, long durationMs, boolean random, long timeoutSec,
                             Runnable duringRun) throws Exception {
        AtomicIntegerArray forkUser = new AtomicIntegerArray(n);
        for (int f = 0; f < n; f++) forkUser.set(f, -1);
        AtomicInteger violations = new AtomicInteger();
        int[] meals = new int[n];
        AtomicLongArray maxWait = new AtomicLongArray(n);
        long stopAt = System.currentTimeMillis() + durationMs;

        ExecutorService pool = Executors.newFixedThreadPool(n);
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            final int me = i;
            fs.add(pool.submit(() -> {
                TokenProtocol p = net.node(me);
                ThreadLocalRandom r = ThreadLocalRandom.current();
                while (mealsEach > 0 ? meals[me] < mealsEach : System.currentTimeMillis() < stopAt) {
                    List<Integer> forks;
                    if (random) {
                        int a = r.nextInt(n), b = r.nextInt(n - 1);
                        if (b >= a) b++;
                        forks = List.of(a, b);
                    } else {
                        forks = List.of(me, (me + 1) % n);
                    }
                    long t0 = System.currentTimeMillis();
                    p.acquire(forks);
                    maxWait.accumulateAndGet(me, System.currentTimeMillis() - t0, Math::max);
                    for (int f : forks) if (!forkUser.compareAndSet(f, -1, me)) violations.incrementAndGet();
                    Thread.sleep(r.nextInt(1, 4));               // mange
                    for (int f : forks) forkUser.compareAndSet(f, me, -1);
                    p.release();
                    meals[me]++;
                    Thread.sleep(r.nextInt(0, 3));               // pense (très peu : forte contention)
                }
                return null;
            }));
        }
        if (duringRun != null) duringRun.run();
        boolean finished = true;
        for (Future<?> f : fs) {
            try {
                f.get(timeoutSec, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                finished = false;
            }
        }
        pool.shutdownNow();
        long[] mw = new long[n];
        for (int i = 0; i < n; i++) mw[i] = maxWait.get(i);
        return new Outcome(violations.get(), finished, meals, mw);
    }

    @RepeatedTest(3)
    @DisplayName("Concurrence : 5 philosophes voisins, 40 repas chacun → exclusion mutuelle, pas d'interblocage")
    void voisinsSansPanne() throws Exception {
        net = new InMemoryNetwork(5, 2, 0.0, 200);
        Outcome o = simulate(5, 40, 0, false, 30, null);
        assertThat(o.violations()).isZero();
        assertThat(o.finished()).as("tous les repas terminés (pas d'interblocage)").isTrue();
    }

    @Test
    @DisplayName("Concurrence : 7 philosophes, fourchettes QUELCONQUES (sans voisinage)")
    void fourchettesQuelconques() throws Exception {
        net = new InMemoryNetwork(7, 3, 0.0, 200);
        Outcome o = simulate(7, 30, 0, true, 40, null);
        assertThat(o.violations()).isZero();
        assertThat(o.finished()).isTrue();
    }

    @Test
    @DisplayName("Résilience : délais jusqu'à 15 ms et 30 % de messages perdus (puis réémis)")
    void pertesEtDelais() throws Exception {
        net = new InMemoryNetwork(5, 15, 0.30, 100);
        Outcome o = simulate(5, 15, 0, false, 60, null);
        assertThat(o.violations()).isZero();
        assertThat(o.finished()).isTrue();
        assertThat(net.lost.get()).as("des messages ont bien été perdus").isPositive();
    }

    @Test
    @DisplayName("Résilience : P2 coupé du réseau pendant 1,5 s, le système repart ensuite")
    void philosopheTemporairementInjoignable() throws Exception {
        net = new InMemoryNetwork(5, 2, 0.0, 100);
        Outcome o = simulate(5, 20, 0, false, 60, () -> {
            try {
                Thread.sleep(200);
                net.setDown(2, true);
                Thread.sleep(1500);
                net.setDown(2, false);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(o.violations()).isZero();
        assertThat(o.finished()).isTrue();
    }

    @Test
    @DisplayName("Équité : en contention maximale pendant 3 s, l'indice de Jain des repas reste > 0,9")
    void equite() throws Exception {
        net = new InMemoryNetwork(5, 2, 0.0, 200);
        Outcome o = simulate(5, 0, 3000, false, 30, null);
        System.out.println("Repas par philosophe : " + java.util.Arrays.toString(o.meals())
                + " | attente max (ms) : " + java.util.Arrays.toString(o.maxWaitMs()) + " | Jain = " + o.jain());
        assertThat(o.violations()).isZero();
        assertThat(o.jain()).isGreaterThan(0.9);
        for (int m : o.meals()) assertThat(m).as("personne n'est affamé").isPositive();
    }
}
