package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.Identity;
import fr.master.philo.philosopher.PhilosopherProperties;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Points d'entrée du Master (en pratique : le philosophe 0).
 * Les Workers sont les autres philosophes ; "workers" permet d'en utiliser seulement k.
 */
@RestController
@RequestMapping("/master")
public class MasterController {

    private final MasterService master;
    private final PhilosopherProperties props;
    private final Identity identity;

    public MasterController(MasterService master, PhilosopherProperties props, Identity identity) {
        this.master = master;
        this.props = props;
        this.identity = identity;
    }

    private List<String> workerUrls(Integer limit) {
        List<String> urls = new ArrayList<>();
        for (int i = 0; i < identity.count(); i++) {
            if (i != identity.id()) urls.add(props.peerUrl(i));
        }
        return limit == null ? urls : urls.subList(0, Math.min(limit, urls.size()));
    }

    @PostMapping("/degree")
    public MasterService.DegreeReport degree(@RequestParam(defaultValue = "10000") int nodes,
                                             @RequestParam(defaultValue = "50000") int edges,
                                             @RequestParam(defaultValue = "42") long seed,
                                             @RequestParam(required = false) Integer workers,
                                             @RequestParam(required = false) Integer partitions,
                                             @RequestParam(defaultValue = "3000") long timeoutMs,
                                             @RequestParam(defaultValue = "0") long workMicrosPerEdge) {
        List<String> ws = workerUrls(workers);
        int parts = partitions != null ? partitions : Math.max(1, ws.size());
        return master.degrees(GraphGenerator.random(nodes, edges, seed), ws, parts, timeoutMs, workMicrosPerEdge);
    }

    @PostMapping("/reach")
    public MasterService.ReachReport reach(@RequestParam(defaultValue = "10000") int nodes,
                                           @RequestParam(defaultValue = "15000") int edges,
                                           @RequestParam(defaultValue = "42") long seed,
                                           @RequestParam(defaultValue = "0") int source,
                                           @RequestParam(defaultValue = "9999") int target,
                                           @RequestParam(required = false) Integer workers,
                                           @RequestParam(defaultValue = "3000") long timeoutMs) {
        if (source < 0 || source >= nodes || target < 0 || target >= nodes) {
            throw new IllegalArgumentException("source et target doivent être dans [0, nodes)");
        }
        return master.reach(GraphGenerator.random(nodes, edges, seed), source, target, workerUrls(workers), timeoutMs);
    }

    @PostMapping("/benchmark")
    public List<MasterService.BenchmarkRow> benchmark(@RequestParam(defaultValue = "10000,100000") String sizes,
                                                      @RequestParam(defaultValue = "0,1,2,4") String workers,
                                                      @RequestParam(defaultValue = "5") int edgesPerNode,
                                                      @RequestParam(defaultValue = "0") long workMicrosPerEdge) {
        int[] s = Arrays.stream(sizes.split(",")).mapToInt(x -> Integer.parseInt(x.trim())).toArray();
        int[] w = Arrays.stream(workers.split(",")).mapToInt(x -> Integer.parseInt(x.trim())).toArray();
        return master.benchmark(s, w, workerUrls(null), edgesPerNode, workMicrosPerEdge);
    }
}
