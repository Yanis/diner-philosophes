package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Le travail d'un Worker. Fonctions PURES (même entrée → même sortie) : on peut les rejouer sans risque. */
public class WorkerService {

    private final int workerId;
    /** Partitions chargées pour l'accessibilité : "jobId/partition" → liste d'adjacence. */
    private final Map<String, Map<Integer, int[]>> reachData = new ConcurrentHashMap<>();

    public WorkerService(int workerId) {
        this.workerId = workerId;
    }

    public DegreeResult computeDegrees(DegreeTask task) {
        long start = System.nanoTime();
        Map<Integer, Integer> deg = new HashMap<>();
        for (int[] e : task.edges()) {
            // On ne compte QUE les extrémités qui appartiennent à notre partition.
            if (Partitioner.owner(e[0], task.partitions()) == task.partition()) deg.merge(e[0], 1, Integer::sum);
            if (Partitioner.owner(e[1], task.partitions()) == task.partition()) deg.merge(e[1], 1, Integer::sum);
            if (task.workMicrosPerEdge() > 0) simulateWork(task.workMicrosPerEdge());
        }
        int[] nodes = new int[deg.size()];
        int[] degrees = new int[deg.size()];
        int i = 0;
        for (Map.Entry<Integer, Integer> en : deg.entrySet()) {
            nodes[i] = en.getKey();
            degrees[i++] = en.getValue();
        }
        return new DegreeResult(task.jobId(), task.partition(), nodes, degrees, workerId,
                (System.nanoTime() - start) / 1_000_000);
    }

    public void load(ReachLoad load) {
        Map<Integer, List<Integer>> adj = new HashMap<>();
        for (int[] e : load.edges()) adj.computeIfAbsent(e[0], k -> new ArrayList<>()).add(e[1]);
        Map<Integer, int[]> compact = new HashMap<>();
        adj.forEach((u, vs) -> compact.put(u, vs.stream().mapToInt(Integer::intValue).toArray()));
        reachData.put(key(load.jobId(), load.partition()), compact);
    }

    public ReachExpandResult expand(ReachExpand req) {
        Map<Integer, int[]> adj = reachData.get(key(req.jobId(), req.partition()));
        if (adj == null) throw new IllegalStateException("Partition non chargée : " + key(req.jobId(), req.partition()));
        List<int[]> out = new ArrayList<>();
        for (int u : req.frontier()) {
            for (int v : adj.getOrDefault(u, new int[0])) out.add(new int[]{u, v});
        }
        return new ReachExpandResult(req.jobId(), req.partition(), out.toArray(int[][]::new), workerId);
    }

    public void drop(String jobId) {
        reachData.keySet().removeIf(k -> k.startsWith(jobId + "/"));
    }

    private static String key(String jobId, int partition) {
        return jobId + "/" + partition;
    }

    /** Simule un calcul coûteux par arc (pour étudier quand le parallélisme devient rentable). */
    private static void simulateWork(long micros) {
        long end = System.nanoTime() + micros * 1000;
        while (System.nanoTime() < end) {
            Thread.onSpinWait();
        }
    }
}
