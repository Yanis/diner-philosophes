package fr.master.philo.monitor;

import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;

import java.util.*;

/**
 * Mémoire du moniteur : tout ce que le tableau de bord affiche.
 *
 * Rôles :
 *  - garder l'état courant de chaque philosophe (pense / a faim / mange) ;
 *  - reconstruire l'historique en triant les événements par (horloge de Lamport, identifiant) ;
 *  - DÉTECTER LES VIOLATIONS d'exclusion mutuelle : deux philosophes qui mangent en même temps
 *    avec une fourchette commune ;
 *  - détecter un INTERBLOCAGE probable : tout le monde a faim et personne n'a mangé depuis X ms ;
 *  - calculer des statistiques d'équité (repas, temps d'attente, indice de Jain).
 *
 * Pourquoi la détection de violation est fiable : un philosophe envoie EATING après avoir obtenu
 * ses fourchettes, et DONE AVANT de les rendre, en attendant la réponse du moniteur. Donc si B
 * obtient une fourchette rendue par A, le DONE de A est déjà enregistré ici avant le EATING de B.
 *
 * Toutes les méthodes publiques sont synchronisées : plusieurs threads HTTP (ou Kafka) appellent
 * {@link #record} en parallèle, c'est donc une section critique.
 */
public class MonitorStore {

    public static final int HISTORY_CAPACITY = 5000;

    /** Vue d'un philosophe pour le tableau de bord. */
    public static final class PhiloView {
        public final int id;
        public String state = "THINKING";
        public int meals;
        public long lastLamport;
        public List<Integer> forks = List.of();
        public long hungrySince;
        public long lastWaitMs;
        public long maxWaitMs;
        public long totalWaitMs;
        public String url;
        public Mode mode;
        public long lastEventWall;

        PhiloView(int id) { this.id = id; }

        public long getAvgWaitMs() { return meals == 0 ? 0 : totalWaitMs / meals; }
        public int getId() { return id; }
        public String getState() { return state; }
        public int getMeals() { return meals; }
        public long getLastLamport() { return lastLamport; }
        public List<Integer> getForks() { return forks; }
        public long getLastWaitMs() { return lastWaitMs; }
        public long getMaxWaitMs() { return maxWaitMs; }
        public String getUrl() { return url; }
        public Mode getMode() { return mode; }
        /** Depuis combien de temps il attend (0 s'il n'a pas faim). */
        public long getWaitingForMs() { return "HUNGRY".equals(state) ? System.currentTimeMillis() - hungrySince : 0; }
    }

    /** Deux philosophes ont mangé en même temps avec la même fourchette. */
    public record Violation(long wallTime, int fork, int philosopherA, int philosopherB, Mode mode) {}

    private final long deadlockThresholdMs;
    private final Map<Integer, PhiloView> philosophers = new TreeMap<>();
    private final Deque<PhilosopherEvent> history = new ArrayDeque<>();
    private final List<Violation> violations = new ArrayList<>();
    private long lastEatingWall = System.currentTimeMillis();
    private long outOfOrderArrivals;
    private long totalEvents;
    private Mode mode;
    private long epoch;

    public MonitorStore(long deadlockThresholdMs) {
        this.deadlockThresholdMs = deadlockThresholdMs;
    }

    public synchronized void record(PhilosopherEvent e) {
        if (mode == null) mode = e.mode();
        PhiloView p = philosophers.computeIfAbsent(e.philosopherId(), PhiloView::new);
        if (e.url() != null) p.url = e.url();
        // Événement d'un ancien mode (arrivé juste après un changement de mode) : on l'ignore.
        if (e.mode() != null && e.mode() != mode) return;
        totalEvents++;
        p.mode = e.mode();

        // Un événement plus "vieux" (Lamport) que le précédent du même philosophe est arrivé en retard :
        // le réseau ne garantit pas l'ordre d'arrivée, d'où l'intérêt de trier par horloge logique.
        if (e.lamport() < p.lastLamport) outOfOrderArrivals++;
        p.lastLamport = Math.max(p.lastLamport, e.lamport());
        p.lastEventWall = e.wallTime();

        switch (e.type()) {
            case HUNGRY -> {
                p.state = "HUNGRY";
                p.hungrySince = e.wallTime();
                p.forks = List.of();
            }
            case EATING -> {
                checkMutualExclusion(p.id, e.forks());
                p.state = "EATING";
                p.forks = e.forks();
                p.meals++;
                long wait = Math.max(0, e.wallTime() - p.hungrySince);
                p.lastWaitMs = wait;
                p.totalWaitMs += wait;
                p.maxWaitMs = Math.max(p.maxWaitMs, wait);
                lastEatingWall = System.currentTimeMillis();
            }
            case DONE -> {
                p.state = "THINKING";
                p.forks = List.of();
            }
        }

        history.addLast(e);
        while (history.size() > HISTORY_CAPACITY) history.removeFirst();
    }

    /** Vérifie qu'aucun autre philosophe en train de manger n'utilise une des fourchettes. */
    private void checkMutualExclusion(int eater, List<Integer> forks) {
        for (PhiloView other : philosophers.values()) {
            if (other.id == eater || !"EATING".equals(other.state)) continue;
            for (Integer f : forks) {
                if (other.forks.contains(f)) {
                    violations.add(new Violation(System.currentTimeMillis(), f, other.id, eater, mode));
                }
            }
        }
    }

    /**
     * Historique reconstruit : on trie par (horloge de Lamport, identifiant du philosophe).
     * C'est un ordre total. Il respecte la causalité quand les horloges sont synchronisées
     * par des messages (mode TOKEN). En mode SPOILED les philosophes ne communiquent pas :
     * l'ordre n'a alors de sens qu'entre événements d'un même philosophe.
     */
    public synchronized List<PhilosopherEvent> orderedHistory(int limit) {
        List<PhilosopherEvent> all = new ArrayList<>(history);
        all.sort(Comparator.comparingLong(PhilosopherEvent::lamport)
                .thenComparingInt(PhilosopherEvent::philosopherId));
        int from = Math.max(0, all.size() - limit);
        return new ArrayList<>(all.subList(from, all.size()));
    }

    /** Interblocage probable : tout le monde a faim et personne n'a mangé depuis le seuil. */
    public synchronized boolean deadlockSuspected(int expectedPhilosophers) {
        if (philosophers.size() < expectedPhilosophers || philosophers.isEmpty()) return false;
        boolean allHungry = philosophers.values().stream().allMatch(p -> "HUNGRY".equals(p.state));
        return allHungry && System.currentTimeMillis() - lastEatingWall > deadlockThresholdMs;
    }

    /**
     * Indice d'équité de Jain sur le nombre de repas : (Σx)² / (n·Σx²).
     * Vaut 1 si tout le monde a mangé autant, 1/n si un seul a tout mangé.
     */
    public synchronized double jainFairness() {
        double sum = 0, sumSq = 0;
        int n = 0;
        for (PhiloView p : philosophers.values()) {
            sum += p.meals;
            sumSq += (double) p.meals * p.meals;
            n++;
        }
        return (n == 0 || sumSq == 0) ? 1.0 : (sum * sum) / (n * sumSq);
    }

    public synchronized void reset(Mode newMode, long newEpoch) {
        philosophers.values().forEach(p -> {
            p.state = "THINKING";
            p.meals = 0;
            p.forks = List.of();
            p.lastWaitMs = p.maxWaitMs = p.totalWaitMs = 0;
            p.lastLamport = 0;
            p.mode = newMode;
        });
        history.clear();
        violations.clear();
        outOfOrderArrivals = 0;
        totalEvents = 0;
        lastEatingWall = System.currentTimeMillis();
        this.mode = newMode;
        this.epoch = newEpoch;
    }

    public synchronized List<PhiloView> philosophers() { return new ArrayList<>(philosophers.values()); }
    public synchronized List<Violation> violations() { return new ArrayList<>(violations); }
    public synchronized long outOfOrderArrivals() { return outOfOrderArrivals; }
    public synchronized long totalEvents() { return totalEvents; }
    public synchronized Mode mode() { return mode; }
    public synchronized long epoch() { return epoch; }

    public synchronized Map<Integer, String> knownUrls() {
        Map<Integer, String> urls = new TreeMap<>();
        philosophers.values().forEach(p -> { if (p.url != null) urls.put(p.id, p.url); });
        return urls;
    }

    /** Utile aux tests. */
    public synchronized boolean isEating(int id) {
        PhiloView p = philosophers.get(id);
        return p != null && "EATING".equals(p.state);
    }
}
