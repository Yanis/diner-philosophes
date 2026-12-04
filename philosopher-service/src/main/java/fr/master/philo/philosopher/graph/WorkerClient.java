package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;

/** Appels du Master vers un Worker. Interface → remplaçable par un mock dans les tests. */
public interface WorkerClient {
    DegreeResult degree(String workerUrl, DegreeTask task);

    void reachLoad(String workerUrl, ReachLoad load);

    ReachExpandResult reachExpand(String workerUrl, ReachExpand req);

    void reachDrop(String workerUrl, String jobId);
}
