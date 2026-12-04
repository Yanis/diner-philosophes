package fr.master.philo.philosopher.zk;

import fr.master.philo.philosopher.strategy.ForkStrategy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * ═══════════════════════════════════════════════════════════════════════════
 *  Section 3.4 — Même problème, mais avec les verrous distribués de ZooKeeper
 * ═══════════════════════════════════════════════════════════════════════════
 *
 * Chaque fourchette f = un verrou distribué Curator "InterProcessMutex" sur le chemin
 * /diner/forks/f. Recette ZooKeeper du verrou :
 *   1. chaque candidat crée un nœud EPHEMERAL_SEQUENTIAL /diner/forks/f/lock-000000N ;
 *   2. celui qui a le plus petit numéro a le verrou ;
 *   3. les autres surveillent (watch) uniquement le nœud juste avant eux → file FIFO équitable,
 *      pas d'effet de troupeau ;
 *   4. si un philosophe plante, sa session expire et ZooKeeper supprime ses nœuds éphémères :
 *      le verrou est libéré AUTOMATIQUEMENT (on ne perd jamais une fourchette).
 *
 * Interblocage : on prend les verrous dans l'ORDRE CROISSANT des numéros de fourchette
 * (ordre global sur les ressources, Havender/Dijkstra). Aucun cycle d'attente n'est possible :
 * le philosophe qui veut (F4, F0) prend d'abord F0 puis F4, ce qui casse le cercle.
 */
public class ZooKeeperForkStrategy implements ForkStrategy {

    private static final Logger log = LoggerFactory.getLogger(ZooKeeperForkStrategy.class);
    public static final String ROOT = "/diner/forks/";

    private final CuratorFramework client;
    private final Map<Integer, InterProcessMutex> locks = new HashMap<>();
    private final Deque<InterProcessMutex> held = new ArrayDeque<>();
    private final AtomicLong acquisitions = new AtomicLong();

    public ZooKeeperForkStrategy(CuratorFramework client) {
        this.client = client;
    }

    private InterProcessMutex lockFor(int fork) {
        return locks.computeIfAbsent(fork, f -> new InterProcessMutex(client, ROOT + f));
    }

    @Override
    public void acquire(List<Integer> forks) throws InterruptedException {
        List<Integer> ordered = forks.stream().distinct().sorted().toList();   // ordre global
        try {
            for (int f : ordered) {
                InterProcessMutex m = lockFor(f);
                // attente par tranches d'1 s pour pouvoir être interrompu proprement
                while (!m.acquire(1, TimeUnit.SECONDS)) {
                    if (Thread.interrupted()) throw new InterruptedException(); // efface le drapeau : la libération pourra joindre ZooKeeper
                }
                held.push(m);
                log.debug("Verrou ZooKeeper F{} obtenu", f);
            }
            acquisitions.incrementAndGet();
        } catch (InterruptedException e) {
            releaseAll();
            throw e;
        } catch (Exception e) {
            releaseAll();
            throw new IllegalStateException("ZooKeeper indisponible : " + e.getMessage(), e);
        }
    }

    @Override
    public void release(List<Integer> forks) {
        releaseAll();
    }

    /** Libère dans l'ordre inverse de la prise. Doit être appelé par le thread qui a pris les verrous. */
    private void releaseAll() {
        while (!held.isEmpty()) {
            try {
                held.pop().release();
            } catch (Exception e) {
                log.warn("Libération ZooKeeper impossible : {}", e.getMessage());
            }
        }
    }

    @Override
    public Map<String, Object> status() {
        return Map.of("acquisitions", acquisitions.get(), "locksHeld", held.size());
    }
}
