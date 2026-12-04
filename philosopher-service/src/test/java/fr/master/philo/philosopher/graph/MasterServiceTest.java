package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Section 5 : tests du Master–Worker sans réseau. Le "réseau" est une fausse implémentation de
 * WorkerClient qui appelle directement des WorkerService, et dans laquelle on injecte des pannes.
 */
class MasterServiceTest {

    /** Faux Workers en mémoire ; certains peuvent être en panne ou lents. */
    static class FakeWorkers implements WorkerClient {
        final Map<String, WorkerService> workers = new ConcurrentHashMap<>();
        final Map<String, String> behaviour = new ConcurrentHashMap<>();   // "down", "slow", "dies-after:N"
        final AtomicInteger calls = new AtomicInteger();

        FakeWorkers(String... urls) {
            for (int i = 0; i < urls.length; i++) workers.put(urls[i], new WorkerService(i + 1));
        }

        private WorkerService get(String url) {
            calls.incrementAndGet();
            String b = behaviour.getOrDefault(url, "ok");
            if (b.equals("down")) throw new IllegalStateException("connexion refusée");
            if (b.equals("slow")) sleep(1500);
            if (b.startsWith("dies-after:")) {
                int left = Integer.parseInt(b.substring(11));
                if (left <= 0) throw new IllegalStateException("plus de réponse");
                behaviour.put(url, "dies-after:" + (left - 1));
            }
            return workers.get(url);
        }

        public DegreeResult degree(String url, DegreeTask t) { return get(url).computeDegrees(t); }
        public void reachLoad(String url, ReachLoad l) { get(url).load(l); }
        public ReachExpandResult reachExpand(String url, ReachExpand r) { return get(url).expand(r); }
        public void reachDrop(String url, String jobId) { workers.get(url).drop(jobId); }

        static void sleep(long ms) {
            try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    @Test
    @DisplayName("Degrés distribués = degrés séquentiels, quel que soit le nombre de partitions (pas de double comptage)")
    void degresCorrects() {
        Graph g = GraphGenerator.random(2000, 9000, 7);
        FakeWorkers net = new FakeWorkers("w1", "w2", "w3");
        MasterService master = new MasterService(net);
        for (int partitions = 1; partitions <= 8; partitions++) {
            MasterService.DegreeReport r = master.degrees(g, List.of("w1", "w2", "w3"), partitions, 2000, 0);
            assertThat(r.verified()).as("P = " + partitions).isTrue();
            assertThat(r.sumOfDegrees()).isEqualTo(2L * g.edges().length);   // lemme des poignées de main
        }
    }

    @Test
    @DisplayName("Arcs coupés et boucles : petit exemple vérifiable à la main")
    void petitExemple() {
        // 0→1 (coupé si P=2), 1→1 (boucle), 2→0 (coupé)
        Graph g = new Graph(3, new int[][]{{0, 1}, {1, 1}, {2, 0}});
        MasterService master = new MasterService(new FakeWorkers("w1", "w2"));
        MasterService.DegreeReport r = master.degrees(g, List.of("w1", "w2"), 2, 2000, 0);
        assertThat(r.degrees()).containsExactly(2, 3, 1);
    }

    @Test
    @DisplayName("Worker en panne : la tâche est réassignée, le résultat reste exact")
    void workerEnPanne() {
        Graph g = GraphGenerator.random(3000, 12000, 1);
        FakeWorkers net = new FakeWorkers("w1", "w2", "w3");
        net.behaviour.put("w2", "down");
        MasterService.DegreeReport r = new MasterService(net).degrees(g, List.of("w1", "w2", "w3"), 3, 2000, 0);
        assertThat(r.verified()).isTrue();
        assertThat(r.trace()).anyMatch(s -> s.contains("w2 en panne"));
        assertThat(r.partitionReports()).noneMatch(p -> p.worker().equals("w2"));
    }

    @Test
    @DisplayName("Worker trop lent : délai dépassé → réassignation ; son résultat tardif est ignoré")
    void workerLent() {
        Graph g = GraphGenerator.random(3000, 12000, 2);
        FakeWorkers net = new FakeWorkers("w1", "w2", "w3");
        net.behaviour.put("w3", "slow");
        MasterService.DegreeReport r = new MasterService(net).degrees(g, List.of("w1", "w2", "w3"), 3, 300, 0);
        assertThat(r.verified()).isTrue();
        assertThat(r.trace()).anyMatch(s -> s.contains("w3 trop lent"));
    }

    @Test
    @DisplayName("Tous les Workers en panne : le Master calcule lui-même")
    void tousEnPanne() {
        Graph g = GraphGenerator.random(500, 2000, 3);
        FakeWorkers net = new FakeWorkers("w1", "w2");
        net.behaviour.put("w1", "down");
        net.behaviour.put("w2", "down");
        MasterService.DegreeReport r = new MasterService(net).degrees(g, List.of("w1", "w2"), 2, 500, 0);
        assertThat(r.verified()).isTrue();
        assertThat(r.partitionReports()).allMatch(p -> p.worker().equals("master (local)"));
    }

    @Test
    @DisplayName("Accessibilité distribuée = BFS séquentiel, sur 40 couples (s, t)")
    void accessibilite() {
        Graph g = GraphGenerator.random(400, 520, 11);   // peu d'arcs : certains t inaccessibles
        MasterService master = new MasterService(new FakeWorkers("w1", "w2", "w3", "w4"));
        Random r = new Random(5);
        int reachable = 0;
        for (int i = 0; i < 40; i++) {
            int s = r.nextInt(400), t = r.nextInt(400);
            MasterService.ReachReport rep = master.reach(g, s, t, List.of("w1", "w2", "w3", "w4"), 2000);
            assertThat(rep.verified()).isTrue();
            if (rep.reachable()) {
                reachable++;
                assertThat(rep.path().get(0)).isEqualTo(s);
                assertThat(rep.path().get(rep.path().size() - 1)).isEqualTo(t);
                assertThat(rep.rounds()).isEqualTo(rep.path().size() - 1);   // BFS = plus court chemin
            }
        }
        assertThat(reachable).as("le jeu de test contient des cas accessibles").isPositive();
    }

    @Test
    @DisplayName("Accessibilité : un Worker meurt en plein calcul, sa partition est rechargée ailleurs")
    void accessibiliteAvecPanne() {
        Graph g = GraphGenerator.random(2000, 6000, 4);
        FakeWorkers net = new FakeWorkers("w1", "w2", "w3");
        net.behaviour.put("w2", "dies-after:3");
        MasterService.ReachReport rep = new MasterService(net).reach(g, 0, 1999, List.of("w1", "w2", "w3"), 1000);
        assertThat(rep.verified()).isTrue();
        assertThat(rep.trace()).anyMatch(s -> s.contains("w2"));
    }
}
