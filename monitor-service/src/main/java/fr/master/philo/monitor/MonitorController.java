package fr.master.philo.monitor;

import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * API REST du moniteur.
 *  - POST /api/events          : un philosophe publie un événement (transport HTTP)
 *  - GET  /api/state           : tout l'état pour le tableau de bord
 *  - GET  /api/history         : historique trié par horloge de Lamport
 *  - POST /api/mode            : change le mode de TOUS les services (démo)
 *  - GET  /api/tokens          : où sont les jetons / fourchettes (on interroge chaque service)
 *  - POST /api/graph/...       : relaie les calculs Master–Worker vers le philosophe 0 (Master)
 */
@RestController
@RequestMapping("/api")
public class MonitorController {

    private final MonitorStore store;
    private final ControlService control;
    private final MonitorProperties props;

    public MonitorController(MonitorStore store, ControlService control, MonitorProperties props) {
        this.store = store;
        this.control = control;
        this.props = props;
    }

    @PostMapping("/events")
    public ResponseEntity<Void> event(@RequestBody PhilosopherEvent event) {
        store.record(event);
        return ResponseEntity.ok().build();
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("mode", store.mode());
        s.put("epoch", store.epoch());
        s.put("pace", control.pace());
        s.put("philosopherCount", props.philosopherCount());
        s.put("philosophers", store.philosophers());
        s.put("violations", store.violations());
        s.put("deadlockSuspected", store.deadlockSuspected(props.philosopherCount()));
        s.put("jainFairness", store.jainFairness());
        s.put("outOfOrderArrivals", store.outOfOrderArrivals());
        s.put("totalEvents", store.totalEvents());
        s.put("history", store.orderedHistory(40));
        return s;
    }

    @GetMapping("/history")
    public List<PhilosopherEvent> history(@RequestParam(defaultValue = "500") int limit) {
        return store.orderedHistory(limit);
    }

    @PostMapping("/mode")
    public Map<String, Object> changeMode(@RequestParam Mode mode) {
        return control.switchMode(mode);
    }

    @PostMapping("/timing")
    public Map<String, Object> timing(@RequestParam(defaultValue = "normal") String preset) {
        return control.setTiming(preset);
    }

    @GetMapping("/tokens")
    public Map<String, Object> tokens() {
        return control.collectStatuses();
    }

    @PostMapping("/graph/{operation}")
    public Object graph(@PathVariable String operation, @RequestParam Map<String, String> params) {
        return control.forwardToMaster(operation, params);
    }

    @PostMapping("/fault/{philosopherId}")
    public Object fault(@PathVariable int philosopherId, @RequestParam Map<String, String> params) {
        return control.forwardFault(philosopherId, params);
    }
}
