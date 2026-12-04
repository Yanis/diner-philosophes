package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;
import org.springframework.web.bind.annotation.*;

/** Points d'entrée HTTP d'un Worker (tout philosophe peut être Worker). */
@RestController
@RequestMapping("/worker")
public class WorkerController {

    private final WorkerService worker;

    public WorkerController(WorkerService worker) {
        this.worker = worker;
    }

    @PostMapping("/degree")
    public DegreeResult degree(@RequestBody DegreeTask task) {
        return worker.computeDegrees(task);
    }

    @PostMapping("/reach/load")
    public void load(@RequestBody ReachLoad load) {
        worker.load(load);
    }

    @PostMapping("/reach/expand")
    public ReachExpandResult expand(@RequestBody ReachExpand req) {
        return worker.expand(req);
    }

    @DeleteMapping("/reach/{jobId}")
    public void drop(@PathVariable String jobId) {
        worker.drop(jobId);
    }
}
