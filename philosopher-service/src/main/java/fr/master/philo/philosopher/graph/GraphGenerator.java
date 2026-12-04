package fr.master.philo.philosopher.graph;

import java.util.Random;

/** Génère un "Big Graph" aléatoire reproductible (même graine → même graphe). */
public final class GraphGenerator {

    private GraphGenerator() {
    }

    public static Graph random(int nodes, int edges, long seed) {
        Random r = new Random(seed);
        int[][] e = new int[edges][];
        for (int i = 0; i < edges; i++) e[i] = new int[]{r.nextInt(nodes), r.nextInt(nodes)};
        return new Graph(nodes, e);
    }
}
