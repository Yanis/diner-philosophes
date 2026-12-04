package fr.master.philo.philosopher.graph;

import java.util.*;

/**
 * Un graphe orienté G = (V, E), V = {0, …, nodes-1}, E donné par une liste d'arcs [u, v].
 * Contient aussi les versions SÉQUENTIELLES des calculs : elles servent de référence
 * pour vérifier que la version distribuée donne exactement le même résultat.
 */
public record Graph(int nodes, int[][] edges) {

    /**
     * Degré d'un nœud = nombre d'arcs qui le touchent (entrants + sortants).
     * Une boucle (u,u) compte 2, comme dans la convention habituelle.
     * Lemme des poignées de main : la somme des degrés vaut toujours 2·|E|.
     */
    public int[] sequentialDegrees() {
        int[] deg = new int[nodes];
        for (int[] e : edges) {
            deg[e[0]]++;
            deg[e[1]]++;
        }
        return deg;
    }

    /** Liste d'adjacence (successeurs de chaque nœud). */
    public Map<Integer, List<Integer>> adjacency() {
        Map<Integer, List<Integer>> adj = new HashMap<>();
        for (int[] e : edges) adj.computeIfAbsent(e[0], k -> new ArrayList<>()).add(e[1]);
        return adj;
    }

    /** Accessibilité séquentielle par parcours en largeur (BFS) : existe-t-il un chemin s → t ? */
    public boolean sequentialReachable(int s, int t) {
        Map<Integer, List<Integer>> adj = adjacency();
        boolean[] seen = new boolean[nodes];
        Deque<Integer> queue = new ArrayDeque<>();
        queue.add(s);
        seen[s] = true;
        while (!queue.isEmpty()) {
            int u = queue.poll();
            if (u == t) return true;
            for (int v : adj.getOrDefault(u, List.of())) {
                if (!seen[v]) {
                    seen[v] = true;
                    queue.add(v);
                }
            }
        }
        return false;
    }
}
