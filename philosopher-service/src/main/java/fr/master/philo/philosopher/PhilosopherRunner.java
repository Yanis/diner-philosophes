package fr.master.philo.philosopher;

import fr.master.philo.common.EventType;
import fr.master.philo.common.LamportClock;
import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;
import fr.master.philo.philosopher.events.EventPublisher;
import fr.master.philo.philosopher.strategy.ForkStrategy;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * La vie d'un philosophe : une boucle infinie, exécutée dans son propre thread.
 *
 *     ┌────────┐     ┌───────────┐     ┌────────┐
 *     │ PENSER │ ──▶ │ AVOIR FAIM│ ──▶ │ MANGER │ ──▶ (retour à PENSER)
 *     └────────┘     └───────────┘     └────────┘
 *
 * La boucle est IDENTIQUE dans tous les modes. Seul l'objet {@link ForkStrategy} change.
 */
@Component
public class PhilosopherRunner {

    private static final Logger log = LoggerFactory.getLogger(PhilosopherRunner.class);

    private final Identity identity;
    private final PhilosopherProperties props;
    private final LamportClock clock;
    private final EventPublisher publisher;
    private final StrategyFactory strategies;
    private final Counter mealsCounter;
    private final Timer waitTimer;

    private volatile Mode mode;
    private volatile long epoch;
    private volatile ForkStrategy strategy;
    private volatile Thread loopThread;
    private volatile String state = "STOPPED";
    private volatile List<Integer> currentForks = List.of();
    private volatile long meals;
    // Durées modifiables à chaud depuis le tableau de bord (rythme normal / rapide)
    private volatile long thinkMin, thinkMax, eatMin, eatMax;

    public PhilosopherRunner(Identity identity, PhilosopherProperties props, LamportClock clock,
                             EventPublisher publisher, StrategyFactory strategies, MeterRegistry registry) {
        this.identity = identity;
        this.props = props;
        this.clock = clock;
        this.publisher = publisher;
        this.strategies = strategies;
        this.mode = props.mode();
        setTiming(props.thinkMinMs(), props.thinkMaxMs(), props.eatMinMs(), props.eatMaxMs());
        // Métriques exposées sur /actuator/prometheus (supervision, section 6)
        this.mealsCounter = Counter.builder("philo.meals").description("Nombre de repas").register(registry);
        this.waitTimer = Timer.builder("philo.wait").description("Temps d'attente des fourchettes").register(registry);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onStart() {
        if (props.autostart()) switchMode(props.mode(), 0);
    }

    /** Change de mode : arrête la boucle courante, prépare la nouvelle stratégie, relance. */
    public synchronized void switchMode(Mode newMode, long newEpoch) {
        stopLoop();
        this.mode = newMode;
        this.epoch = newEpoch;
        this.meals = 0;
        this.strategy = strategies.create(newMode, newEpoch);
        log.info("=== Mode {} (époque {}) ===", newMode, newEpoch);
        Thread t = new Thread(this::loop, "philosopher-" + identity.id());
        t.setDaemon(true);
        loopThread = t;
        t.start();
    }

    public synchronized void stopLoop() {
        Thread t = loopThread;
        if (t == null) return;
        t.interrupt();
        try {
            t.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        loopThread = null;
        state = "STOPPED";
    }

    @PreDestroy
    void shutdown() {
        stopLoop();
    }

    private void loop() {
        ForkStrategy s = this.strategy;
        Mode m = this.mode;
        while (!Thread.currentThread().isInterrupted()) {
            boolean holding = false;
            List<Integer> forks = List.of();
            try {
                // 1. PENSER
                state = "THINKING";
                sleepRandom(thinkMin, thinkMax);

                // 2. AVOIR FAIM : on choisit les fourchettes et on les demande
                forks = ForkChooser.choose(m, props.forkChoice(), identity.id(), identity.count());
                currentForks = forks;
                state = "HUNGRY";
                publish(EventType.HUNGRY, forks, m);
                long hungryAt = System.nanoTime();
                s.acquire(forks);                       // ← bloque jusqu'à obtention
                holding = true;
                waitTimer.record(Duration.ofNanos(System.nanoTime() - hungryAt));

                // 3. MANGER
                state = "EATING";
                publish(EventType.EATING, forks, m);
                meals++;
                mealsCounter.increment();
                sleepRandom(eatMin, eatMax);

                // 4. FINI : on prévient le moniteur AVANT de rendre les fourchettes
                publish(EventType.DONE, forks, m);
                s.release(forks);
                holding = false;
                currentForks = List.of();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // Panne d'un service (superviseur, ZooKeeper…) : on patiente puis on recommence.
                log.warn("Erreur pendant le cycle : {}", e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            } finally {
                if (holding) {
                    // Interrompu pendant le repas : on rend proprement (dans CE thread, exigé par Curator).
                    // On efface temporairement le drapeau d'interruption, sinon l'appel réseau échouerait.
                    boolean interrupted = Thread.interrupted();
                    try {
                        publish(EventType.DONE, forks, m);
                        s.release(forks);
                    } catch (Exception ignored) {
                        // on quitte de toute façon
                    }
                    if (interrupted) Thread.currentThread().interrupt();
                }
            }
        }
        state = "STOPPED";
    }

    private void publish(EventType type, List<Integer> forks, Mode m) {
        // L'horloge de Lamport avance à chaque événement local.
        publisher.publish(new PhilosopherEvent(identity.id(), type, clock.tick(), forks,
                System.currentTimeMillis(), m, identity.selfUrl()));
    }

    private static void sleepRandom(long min, long max) throws InterruptedException {
        Thread.sleep(max > min ? ThreadLocalRandom.current().nextLong(min, max) : min);
    }

    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("id", identity.id());
        s.put("mode", mode);
        s.put("epoch", epoch);
        s.put("state", state);
        s.put("forks", new ArrayList<>(currentForks));
        s.put("meals", meals);
        s.put("lamport", clock.get());
        s.put("timing", Map.of("thinkMs", thinkMin + "-" + thinkMax, "eatMs", eatMin + "-" + eatMax));
        ForkStrategy st = strategy;
        s.put("strategy", st == null ? Map.of() : st.status());
        return s;
    }

    public void setTiming(long thinkMin, long thinkMax, long eatMin, long eatMax) {
        this.thinkMin = thinkMin;
        this.thinkMax = thinkMax;
        this.eatMin = eatMin;
        this.eatMax = eatMax;
    }

    public Mode mode() {
        return mode;
    }
}
