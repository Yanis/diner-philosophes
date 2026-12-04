package fr.master.philo.philosopher.graph;

/** Messages échangés entre le Master et les Workers (JSON sur HTTP). */
public final class GraphMessages {

    private GraphMessages() {
    }

    /** Tâche "calcule le degré des nœuds de ta partition". */
    public record DegreeTask(String jobId, int partition, int partitions, int[][] edges, long workMicrosPerEdge) {
    }

    /** Résultat partiel : degrés des nœuds de la partition (tableaux parallèles nodes[i] → degrees[i]). */
    public record DegreeResult(String jobId, int partition, int[] nodes, int[] degrees, int workerId, long computeMs) {
    }

    /** Accessibilité, phase de chargement : le Worker garde les arcs sortants de sa partition. */
    public record ReachLoad(String jobId, int partition, int partitions, int[][] edges) {
    }

    /** Accessibilité, une étape du BFS : "donne-moi les successeurs de ces nœuds de ta partition". */
    public record ReachExpand(String jobId, int partition, int[] frontier) {
    }

    /** Réponse : les arcs (u, v) avec u dans la frontière. */
    public record ReachExpandResult(String jobId, int partition, int[][] successors, int workerId) {
    }
}
