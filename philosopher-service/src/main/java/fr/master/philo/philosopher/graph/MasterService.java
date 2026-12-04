package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

/**
 * ═══════════════════════════════════════════════════════════════════
 *  Section 5 — Architecture Master–Worker sur un grand graphe
 * ═══════════════════════════════════════════════════════════════════
 *
 *  Master (philosophe 0)                         Workers (philosophes 1..N-1)
 *  ─────────────────────                         ─────────────────────────────
 *  1. découpe le graphe en P partitions  ─────▶  2. chaque Worker calcule sa partition
 *  4. fusionne, vérifie, répond          ◀─────  3. renvoie un résultat partiel
 *
 * PANNES (Worker indisponible ou trop lent) :
 *   - chaque tâche a un DÉLAI MAX (timeoutMs) ;
 *   - si le Worker ne répond pas à temps ou renvoie une erreur, la tâche est RÉASSIGNÉE au Worker
 *     suivant ; en dernier recours, le Master la calcule lui-même ;
 *   - un résultat TARDIF de l'ancien Worker est ignoré : on garde le premier résultat reçu par
 *     partition (putIfAbsent). Comme le calcul d'une partition est une fonction pure, les deux
 *     résultats sont identiques : rejouer une tâche ne peut pas fausser le résultat final ;
 *   - la fusion AFFECTE deg[v] (elle n'additionne pas) : chaque nœud n'a qu'un propriétaire,
 *     donc même un doublon ne peut pas provoquer de double comptage.
 */
public class MasterService {

    private static final Logger log = LoggerFactory.getLogger(MasterService.class);

    private final WorkerClient client;
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

    public MasterService(WorkerClient client) {
        this.client = client;
    }

    // ═══════════════════════════════════════ DEGRÉS ═══════════════════════════════════════

    public record PartitionReport(int partition, String worker, int attempts, long ms) {
    }

    public record DegreeReport(int nodes, int edges, int workers, int partitions, long distributedMs,
                               long sequentialMs, boolean verified, long sumOfDegrees, int maxDegreeNode,
                               int maxDegree, List<PartitionReport> partitionReports, List<String> trace,
                               int[] degrees) {
    }

    public DegreeReport degrees(Graph g, List<String> workers, int partitions, long timeoutMs, long workMicrosPerEdge) {
        String jobId = UUID.randomUUID().toString().substring(0, 8);
        List<String> trace = Collections.synchronizedList(new ArrayList<>());
        Map<Integer, DegreeResult> results = new ConcurrentHashMap<>();
        Map<Integer, PartitionReport> reports = new ConcurrentHashMap<>();

        long start = System.nanoTime();
        List<DegreeTask> tasks = Partitioner.degreeTasks(g, partitions, jobId, workMicrosPerEdge);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (DegreeTask task : tasks) {
            futures.add(CompletableFuture.runAsync(() -> runDegreeTask(task, workers, timeoutMs, results, reports, trace), pool));
        }
        futures.forEach(CompletableFuture::join);

        // Fusion des résultats partiels
        int[] deg = new int[g.nodes()];
        for (DegreeResult r : results.values()) {
            for (int i = 0; i < r.nodes().length; i++) deg[r.nodes()[i]] = r.degrees()[i];
        }
        long distributedMs = (System.nanoTime() - start) / 1_000_000;

        // Vérification contre le calcul séquentiel
        long seqStart = System.nanoTime();
        int[] expected = g.sequentialDegrees();
        long sequentialMs = (System.nanoTime() - seqStart) / 1_000_000;
        boolean verified = Arrays.equals(deg, expected);

        long sum = 0;
        int maxNode = 0;
        for (int v = 0; v < deg.length; v++) {
            sum += deg[v];
            if (deg[v] > deg[maxNode]) maxNode = v;
        }
        List<PartitionReport> pr = new ArrayList<>(reports.values());
        pr.sort(Comparator.comparingInt(PartitionReport::partition));
        log.info("Degrés : {} nœuds, {} arcs, {} workers, {} ms, vérifié={}", g.nodes(), g.edges().length, workers.size(), distributedMs, verified);
        return new DegreeReport(g.nodes(), g.edges().length, workers.size(), partitions, distributedMs, sequentialMs,
                verified, sum, maxNode, deg.length == 0 ? 0 : deg[maxNode], pr, new ArrayList<>(trace),
                g.nodes() <= 50 ? deg : null);
    }

    private void runDegreeTask(DegreeTask task, List<String> workers, long timeoutMs,
                               Map<Integer, DegreeResult> results, Map<Integer, PartitionReport> reports,
                               List<String> trace) {
        long t0 = System.nanoTime();
        int attempts = 0;
        for (int attempt = 0; attempt < workers.size(); attempt++) {
            String worker = workers.get((task.partition() + attempt) % workers.size());
            attempts++;
            try {
                DegreeResult r = CompletableFuture.supplyAsync(() -> client.degree(worker, task), pool)
                        .get(timeoutMs, TimeUnit.MILLISECONDS);
                if (results.putIfAbsent(task.partition(), r) == null) {
                    reports.put(task.partition(), new PartitionReport(task.partition(), worker, attempts, ms(t0)));
                }
                if (attempt > 0) trace.add("Partition " + task.partition() + " : réussie sur " + worker + " (tentative " + attempts + ")");
                return;
            } catch (TimeoutException e) {
                trace.add("Partition " + task.partition() + " : " + worker + " trop lent (> " + timeoutMs + " ms) → réassignée");
            } catch (Exception e) {
                trace.add("Partition " + task.partition() + " : " + worker + " en panne (" + rootMessage(e) + ") → réassignée");
            }
        }
        // Tous les Workers ont échoué (ou il n'y en a pas) : le Master calcule lui-même.
        DegreeResult r = new WorkerService(-1).computeDegrees(task);
        if (results.putIfAbsent(task.partition(), r) == null) {
            reports.put(task.partition(), new PartitionReport(task.partition(), "master (local)", attempts + 1, ms(t0)));
        }
        if (!workers.isEmpty()) trace.add("Partition " + task.partition() + " : calculée localement par le Master");
    }

    // ═══════════════════════════════════ ACCESSIBILITÉ ═══════════════════════════════════

    public record ReachReport(int source, int target, boolean reachable, boolean verified, List<Integer> path,
                              int rounds, int visitedNodes, long distributedMs, int workers, List<String> trace) {
    }

    /**
     * BFS distribué "synchrone par niveaux" (modèle BSP / Pregel) :
     *   - chargement : chaque Worker reçoit les arcs sortants des nœuds de sa partition ;
     *   - à chaque ronde, le Master envoie à chaque Worker la partie de la FRONTIÈRE qui lui
     *     appartient ; les Workers renvoient les successeurs (en parallèle) ;
     *   - le Master garde l'ensemble "visités", construit la frontière suivante, et s'arrête
     *     dès que t est atteint (accessible) ou que la frontière est vide (non accessible).
     * Nombre de rondes = distance de s à t (au plus le diamètre du graphe).
     */
    public ReachReport reach(Graph g, int s, int t, List<String> workers, long timeoutMs) {
        String jobId = UUID.randomUUID().toString().substring(0, 8);
        List<String> trace = Collections.synchronizedList(new ArrayList<>());
        long start = System.nanoTime();
        int partitions = Math.max(1, workers.size());
        List<int[][]> partData = Partitioner.outEdgesByPartition(g, partitions);
        String[] assignment = new String[partitions];
        Map<Integer, WorkerService> localFallback = new ConcurrentHashMap<>();

        // Phase 1 : chargement des partitions (en parallèle)
        List<CompletableFuture<Void>> loads = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            final int part = p;
            loads.add(CompletableFuture.runAsync(() -> assignPartition(part, part, jobId, partitions, partData, workers,
                    assignment, localFallback, timeoutMs, trace), pool));
        }
        loads.forEach(CompletableFuture::join);

        // Phase 2 : rondes de BFS
        boolean[] visited = new boolean[g.nodes()];
        int[] parent = new int[g.nodes()];
        Arrays.fill(parent, -1);
        List<Integer> frontier = new ArrayList<>(List.of(s));
        visited[s] = true;
        int rounds = 0, visitedCount = 1;

        while (!frontier.isEmpty() && !visited[t]) {
            rounds++;
            Map<Integer, List<Integer>> byPartition = new HashMap<>();
            for (int u : frontier) byPartition.computeIfAbsent(Partitioner.owner(u, partitions), k -> new ArrayList<>()).add(u);

            List<CompletableFuture<int[][]>> calls = new ArrayList<>();
            for (Map.Entry<Integer, List<Integer>> en : byPartition.entrySet()) {
                int part = en.getKey();
                int[] f = en.getValue().stream().mapToInt(Integer::intValue).toArray();
                calls.add(CompletableFuture.supplyAsync(() -> expandWithFailover(part, f, jobId, partitions, partData,
                        workers, assignment, localFallback, timeoutMs, trace), pool));
            }
            List<Integer> next = new ArrayList<>();
            for (CompletableFuture<int[][]> c : calls) {
                for (int[] uv : c.join()) {
                    if (!visited[uv[1]]) {           // l'ensemble "visités" élimine les doublons
                        visited[uv[1]] = true;
                        parent[uv[1]] = uv[0];
                        next.add(uv[1]);
                        visitedCount++;
                    }
                }
            }
            frontier = next;
        }

        List<Integer> path = new ArrayList<>();
        if (visited[t]) {
            for (int v = t; v != -1; v = parent[v]) path.add(0, v);
        }
        long ms = ms(start);
        for (String w : new HashSet<>(Arrays.asList(assignment))) {
            if (w != null) pool.execute(() -> {
                try {
                    client.reachDrop(w, jobId);
                } catch (Exception ignored) {
                    // nettoyage au mieux
                }
            });
        }
        boolean verified = visited[t] == g.sequentialReachable(s, t);
        return new ReachReport(s, t, visited[t], verified, path, rounds, visitedCount, ms, workers.size(), new ArrayList<>(trace));
    }

    /** Charge la partition sur un Worker (en essayant les suivants si besoin). Renvoie false si tous ont échoué. */
    private void assignPartition(int part, int firstWorker, String jobId, int partitions, List<int[][]> partData,
                                 List<String> workers, String[] assignment, Map<Integer, WorkerService> local,
                                 long timeoutMs, List<String> trace) {
        for (int attempt = 0; attempt < workers.size(); attempt++) {
            String w = workers.get((firstWorker + attempt) % workers.size());
            try {
                CompletableFuture.runAsync(() -> client.reachLoad(w, new ReachLoad(jobId, part, partitions, partData.get(part))), pool)
                        .get(timeoutMs, TimeUnit.MILLISECONDS);
                assignment[part] = w;
                return;
            } catch (Exception e) {
                trace.add("Partition " + part + " : chargement impossible sur " + w + " → Worker suivant");
            }
        }
        WorkerService ws = new WorkerService(-1);
        ws.load(new ReachLoad(jobId, part, partitions, partData.get(part)));
        local.put(part, ws);
        assignment[part] = null;
        if (!workers.isEmpty()) trace.add("Partition " + part + " : prise en charge par le Master");
    }

    private int[][] expandWithFailover(int part, int[] frontier, String jobId, int partitions, List<int[][]> partData,
                                       List<String> workers, String[] assignment, Map<Integer, WorkerService> local,
                                       long timeoutMs, List<String> trace) {
        for (int attempt = 0; attempt <= workers.size(); attempt++) {
            WorkerService ws = local.get(part);
            if (ws != null) return ws.expand(new ReachExpand(jobId, part, frontier)).successors();
            String w = assignment[part];
            try {
                return CompletableFuture.supplyAsync(() -> client.reachExpand(w, new ReachExpand(jobId, part, frontier)), pool)
                        .get(timeoutMs, TimeUnit.MILLISECONDS).successors();
            } catch (Exception e) {
                trace.add("Partition " + part + " : " + w + " ne répond plus pendant une ronde → rechargement ailleurs");
                int idx = workers.indexOf(w);
                assignPartition(part, idx + 1, jobId, partitions, partData, workers, assignment, local, timeoutMs, trace);
            }
        }
        // Dernier recours
        WorkerService ws = new WorkerService(-1);
        ws.load(new ReachLoad(jobId, part, partitions, partData.get(part)));
        return ws.expand(new ReachExpand(jobId, part, frontier)).successors();
    }

    // ═══════════════════════════════════ BENCHMARK ═══════════════════════════════════

    public record BenchmarkRow(int nodes, int edges, int workers, long ms, long sequentialMs, double speedup) {
    }

    /** Fait varier taille du graphe et nombre de Workers ; médiane de 3 mesures. */
    public List<BenchmarkRow> benchmark(int[] sizes, int[] workerCounts, List<String> allWorkers,
                                        int edgesPerNode, long workMicrosPerEdge) {
        List<BenchmarkRow> rows = new ArrayList<>();
        for (int n : sizes) {
            Graph g = GraphGenerator.random(n, n * edgesPerNode, 42);
            for (int w : workerCounts) {
                List<String> ws = allWorkers.subList(0, Math.min(w, allWorkers.size()));
                int parts = Math.max(1, ws.size());
                degrees(g, ws, parts, 60_000, workMicrosPerEdge);                // échauffement (JIT)
                long[] times = new long[3];
                for (int i = 0; i < 3; i++) times[i] = degrees(g, ws, parts, 60_000, workMicrosPerEdge).distributedMs();
                Arrays.sort(times);
                long seq = sequentialWithWork(g, workMicrosPerEdge);
                rows.add(new BenchmarkRow(n, g.edges().length, ws.size(), times[1], seq,
                        times[1] == 0 ? 0 : Math.round(100.0 * seq / times[1]) / 100.0));
            }
        }
        return rows;
    }

    private long sequentialWithWork(Graph g, long workMicrosPerEdge) {
        long t0 = System.nanoTime();
        new WorkerService(-1).computeDegrees(new DegreeTask("seq", 0, 1, g.edges(), workMicrosPerEdge));
        return ms(t0);
    }

    private static long ms(long t0) {
        return (System.nanoTime() - t0) / 1_000_000;
    }

    private static String rootMessage(Throwable e) {
        Throwable c = e;
        while (c.getCause() != null) c = c.getCause();
        return c.getClass().getSimpleName();
    }
}
