package fr.master.philo.philosopher;

import fr.master.philo.common.ModeChange;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/** Pilotage depuis le moniteur : changement de mode, état, injection de pannes. */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final PhilosopherRunner runner;
    private final FaultInjector faults;

    public AdminController(PhilosopherRunner runner, FaultInjector faults) {
        this.runner = runner;
        this.faults = faults;
    }

    @PostMapping("/mode")
    public Map<String, Object> mode(@RequestBody ModeChange change) {
        runner.switchMode(change.mode(), change.epoch());
        return Map.of("accepted", change);
    }

    @PostMapping("/stop")
    public Map<String, Object> stop() {
        runner.stopLoop();
        return runner.status();
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> s = new java.util.LinkedHashMap<>(runner.status());
        s.put("faults", faults.describe());
        return s;
    }

    /** Rythme de la boucle (durées de réflexion et de repas, en ms). */
    @PostMapping("/timing")
    public Map<String, Object> timing(@RequestParam long thinkMinMs, @RequestParam long thinkMaxMs,
                                      @RequestParam long eatMinMs, @RequestParam long eatMaxMs) {
        runner.setTiming(thinkMinMs, thinkMaxMs, eatMinMs, eatMaxMs);
        return runner.status();
    }

    /**
     * Injection de pannes (tests de résilience) sur les routes /token/** et /worker/** :
     * delayMs = latence ajoutée, failRate = proportion de requêtes refusées (503), down = tout refuser.
     */
    @PostMapping("/fault")
    public Map<String, Object> fault(@RequestParam(defaultValue = "0") long delayMs,
                                     @RequestParam(defaultValue = "0") double failRate,
                                     @RequestParam(defaultValue = "false") boolean down) {
        faults.configure(delayMs, failRate, down);
        return faults.describe();
    }
}
