package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.DegreeTask;

import java.util.ArrayList;
import java.util.List;

/**
 * Stratégie de partitionnement : PARTITION PAR NŒUDS, par hachage (modulo).
 *    propriétaire(v) = v mod P
 * Chaque nœud appartient à exactement UNE partition. Le modulo répartit bien la charge
 * même si les identifiants ne sont pas uniformes par plages.
 *
 * Données envoyées au Worker de la partition p : tous les arcs qui touchent au moins un nœud
 * de p. Un arc "coupé" (u dans p, v dans q) est envoyé aux DEUX Workers, mais :
 *    le Worker de p ne compte que u, le Worker de q ne compte que v.
 * ⇒ chaque extrémité est comptée UNE seule fois : pas de double comptage.
 */
public final class Partitioner {

    private Partitioner() {
    }

    public static int owner(int node, int partitions) {
        return Math.floorMod(node, partitions);
    }

    public static List<DegreeTask> degreeTasks(Graph g, int partitions, String jobId, long workMicrosPerEdge) {
        List<List<int[]>> parts = new ArrayList<>();
        for (int p = 0; p < partitions; p++) parts.add(new ArrayList<>());
        for (int[] e : g.edges()) {
            int pu = owner(e[0], partitions);
            int pv = owner(e[1], partitions);
            parts.get(pu).add(e);
            if (pv != pu) parts.get(pv).add(e);   // arc coupé : envoyé aux deux propriétaires
        }
        List<DegreeTask> tasks = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            tasks.add(new DegreeTask(jobId, p, partitions, parts.get(p).toArray(int[][]::new), workMicrosPerEdge));
        }
        return tasks;
    }

    /** Pour l'accessibilité : la partition p reçoit les arcs SORTANTS de ses nœuds. */
    public static List<int[][]> outEdgesByPartition(Graph g, int partitions) {
        List<List<int[]>> parts = new ArrayList<>();
        for (int p = 0; p < partitions; p++) parts.add(new ArrayList<>());
        for (int[] e : g.edges()) parts.get(owner(e[0], partitions)).add(e);
        List<int[][]> result = new ArrayList<>();
        for (List<int[]> part : parts) result.add(part.toArray(int[][]::new));
        return result;
    }
}
