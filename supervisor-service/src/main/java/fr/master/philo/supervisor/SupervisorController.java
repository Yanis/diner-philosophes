package fr.master.philo.supervisor;

import fr.master.philo.common.Mode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * API HTTP du superviseur. Chaque requête est traitée par un thread Tomcat différent :
 * c'est exactement la situation du schéma de la section 3.1 (P1→T1, P2→T2, P3→T3).
 */
@RestController
public class SupervisorController {

    private static final Logger log = LoggerFactory.getLogger(SupervisorController.class);
    private final ForkTable table;

    public SupervisorController(ForkTable table) {
        this.table = table;
    }

    @GetMapping("/forks")
    public Map<String, Object> forks() {
        return Map.of("mode", table.mode(), "owners", table.owners());
    }

    // ── Section 2 : une fourchette à la fois ──

    @GetMapping("/forks/{fork}/available")
    public ResponseEntity<Boolean> available(@PathVariable int fork) {
        if (!valid(fork)) return ResponseEntity.badRequest().build();
        return ResponseEntity.ok(table.isAvailable(fork));
    }

    @PostMapping("/forks/{fork}/acquire")
    public ResponseEntity<Boolean> acquire(@PathVariable int fork, @RequestParam int philo) {
        if (!valid(fork)) return ResponseEntity.badRequest().build();
        boolean ok = table.naiveAcquire(fork, philo);
        log.debug("P{} prend F{} -> {}", philo, fork, ok);
        return ResponseEntity.ok(ok);
    }

    @PostMapping("/forks/{fork}/release")
    public ResponseEntity<Void> release(@PathVariable int fork, @RequestParam int philo) {
        if (!valid(fork)) return ResponseEntity.badRequest().build();
        table.naiveRelease(fork, philo);
        return ResponseEntity.ok().build();
    }

    // ── Sections 3.1 / 3.2 : les deux fourchettes d'un coup ──

    @PostMapping("/forks/pair/acquire")
    public ResponseEntity<Boolean> acquirePair(@RequestParam int philo, @RequestParam int a, @RequestParam int b) {
        if (!valid(a) || !valid(b) || a == b) return ResponseEntity.badRequest().build();
        return ResponseEntity.ok(table.acquirePair(philo, a, b));
    }

    @PostMapping("/forks/pair/release")
    public ResponseEntity<Void> releasePair(@RequestParam int philo, @RequestParam int a, @RequestParam int b) {
        if (!valid(a) || !valid(b)) return ResponseEntity.badRequest().build();
        table.releasePair(philo, a, b);
        return ResponseEntity.ok().build();
    }

    // ── Pilotage de la démo ──

    @PostMapping("/admin/reset")
    public Map<String, Object> reset(@RequestParam Mode mode) {
        table.reset(mode);
        log.info("Superviseur réinitialisé en mode {}", mode);
        return forks();
    }

    private boolean valid(int fork) {
        return fork >= 0 && fork < table.forkCount();
    }
}
