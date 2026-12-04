package fr.master.philo.philosopher;

import fr.master.philo.common.EventType;
import fr.master.philo.common.PhilosopherEvent;
import fr.master.philo.philosopher.events.EventPublisher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.web.client.RestClient;

import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test d'INTÉGRATION : 3 vrais microservices philosophes Spring Boot (3 serveurs HTTP sur 3 ports),
 * en mode TOKEN, qui s'échangent demandes et jetons par HTTP. Pas de superviseur.
 *
 * Les événements de tous les philosophes sont envoyés à un enregistreur commun qui joue le rôle
 * du moniteur et vérifie l'exclusion mutuelle en direct.
 */
class TokenHttpIntegrationTest {

    static final int N = 3;
    static final List<ConfigurableApplicationContext> contexts = new ArrayList<>();
    static final AtomicInteger violations = new AtomicInteger();
    static final Map<Integer, List<Integer>> eating = new HashMap<>();
    static final int[] meals = new int[N];
    static int basePort;

    /** Le "moniteur" de test : même logique de détection que MonitorStore. */
    static synchronized void record(PhilosopherEvent e) {
        if (e.type() == EventType.EATING) {
            for (Map.Entry<Integer, List<Integer>> other : eating.entrySet()) {
                if (other.getKey() != e.philosopherId() && !Collections.disjoint(other.getValue(), e.forks())) {
                    violations.incrementAndGet();
                }
            }
            eating.put(e.philosopherId(), e.forks());
            meals[e.philosopherId()]++;
        } else if (e.type() == EventType.DONE) {
            eating.remove(e.philosopherId());
        }
    }

    @Configuration
    static class RecordingMonitor {
        @Bean
        @Primary
        EventPublisher recordingPublisher() {
            return TokenHttpIntegrationTest::record;
        }
    }

    @BeforeAll
    static void startPhilosophers() throws Exception {
        basePort = freePortRange(N);
        for (int i = 0; i < N; i++) {
            contexts.add(new SpringApplicationBuilder(PhilosopherApplication.class, RecordingMonitor.class)
                    .run(
                            "--server.port=" + (basePort + i),
                            "--philo.id=" + i,
                            "--philo.count=" + N,
                            "--philo.peer-url-pattern=http://localhost:" + basePort / 10 + "%d",
                            "--philo.mode=TOKEN",
                            "--philo.events-transport=none",
                            "--philo.think-min-ms=10", "--philo.think-max-ms=40",
                            "--philo.eat-min-ms=10", "--philo.eat-max-ms=40",
                            "--philo.retransmit-ms=300"));
        }
    }

    @AfterAll
    static void stopPhilosophers() {
        contexts.forEach(ConfigurableApplicationContext::close);
    }

    @Test
    @DisplayName("3 microservices en HTTP : tout le monde mange, jamais deux sur la même fourchette")
    void troisMicroservices() throws Exception {
        Thread.sleep(6000);
        synchronized (TokenHttpIntegrationTest.class) {
            System.out.println("Repas : " + Arrays.toString(meals) + " ; violations : " + violations.get());
            assertThat(violations.get()).isZero();
            for (int m : meals) assertThat(m).isGreaterThanOrEqualTo(5);
        }
        // L'état exposé par /admin/status : le protocole a bien échangé des jetons
        Map<?, ?> status = RestClient.create().get().uri("http://localhost:" + basePort + "/admin/status").retrieve().body(Map.class);
        Map<?, ?> strategy = (Map<?, ?>) status.get("strategy");
        assertThat(((Number) strategy.get("tokensSent")).longValue() + ((Number) strategy.get("tokensReceived")).longValue()).isPositive();
    }

    /**
     * Trouve N ports libres consécutifs de la forme X0, X1, X2 (le motif d'URL "%d" remplace le dernier chiffre).
     */
    static int freePortRange(int n) throws Exception {
        for (int base = 23450; base < 60000; base += 10) {
            boolean ok = true;
            for (int i = 0; i < n && ok; i++) {
                try (ServerSocket s = new ServerSocket(base + i)) {
                    s.setReuseAddress(true);
                } catch (Exception e) {
                    ok = false;
                }
            }
            if (ok) return base;
        }
        throw new IllegalStateException("pas de ports libres");
    }
}
