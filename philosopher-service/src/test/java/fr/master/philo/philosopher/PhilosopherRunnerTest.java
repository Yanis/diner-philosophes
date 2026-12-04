package fr.master.philo.philosopher;

import fr.master.philo.common.EventType;
import fr.master.philo.common.LamportClock;
import fr.master.philo.common.Mode;
import fr.master.philo.common.PhilosopherEvent;
import fr.master.philo.philosopher.events.EventPublisher;
import fr.master.philo.philosopher.strategy.ForkStrategy;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.util.List;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Test unitaire de la boucle du philosophe, avec Mockito pour la stratégie et le moniteur. */
class PhilosopherRunnerTest {

    @Test
    @DisplayName("Ordre d'un cycle : HUNGRY → acquire → EATING → DONE → release (DONE AVANT de rendre)")
    void ordreDUnCycle() throws Exception {
        PhilosopherProperties props = new PhilosopherProperties(1, false, 5, "http://localhost:900%d", Mode.NAIVE,
                PhilosopherProperties.ForkChoice.NEIGHBOURS, 1, 2, 1, 2, "", "", "", "none", "t", 100, 0, false);
        ForkStrategy strategy = mock(ForkStrategy.class);
        EventPublisher publisher = mock(EventPublisher.class);
        StrategyFactory factory = mock(StrategyFactory.class);
        when(factory.create(any(), anyLong())).thenReturn(strategy);

        PhilosopherRunner runner = new PhilosopherRunner(Identity.from(props), props, new LamportClock(),
                publisher, factory, new SimpleMeterRegistry());
        runner.switchMode(Mode.NAIVE, 0);
        Thread.sleep(100);
        runner.stopLoop();

        InOrder order = inOrder(publisher, strategy);
        order.verify(publisher).publish(argThat(e -> e.type() == EventType.HUNGRY && e.forks().equals(List.of(1, 2))));
        order.verify(strategy).acquire(List.of(1, 2));
        order.verify(publisher).publish(argThat(e -> e.type() == EventType.EATING));
        order.verify(publisher).publish(argThat(e -> e.type() == EventType.DONE));
        order.verify(strategy).release(List.of(1, 2));
    }

    @Test
    @DisplayName("Les estampilles de Lamport des événements sont strictement croissantes")
    void lamportCroissant() throws Exception {
        PhilosopherProperties props = new PhilosopherProperties(0, false, 3, "http://x/%d", Mode.SPOILED,
                PhilosopherProperties.ForkChoice.NEIGHBOURS, 0, 1, 0, 1, "", "", "", "none", "t", 100, 0, false);
        java.util.List<PhilosopherEvent> events = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        StrategyFactory factory = mock(StrategyFactory.class);
        when(factory.create(any(), anyLong())).thenReturn(mock(ForkStrategy.class));
        PhilosopherRunner runner = new PhilosopherRunner(Identity.from(props), props, new LamportClock(),
                events::add, factory, new SimpleMeterRegistry());
        runner.switchMode(Mode.SPOILED, 0);
        Thread.sleep(100);
        runner.stopLoop();
        synchronized (events) {
            for (int i = 1; i < events.size(); i++) {
                org.assertj.core.api.Assertions.assertThat(events.get(i).lamport()).isGreaterThan(events.get(i - 1).lamport());
            }
            org.assertj.core.api.Assertions.assertThat(events).hasSizeGreaterThan(5);
        }
    }

    @Test
    @DisplayName("Règle d'attribution : voisins {i, i+1 mod N} ; RANDOM : deux fourchettes distinctes")
    void regleDAttribution() {
        org.assertj.core.api.Assertions.assertThat(ForkChooser.choose(Mode.TOKEN, PhilosopherProperties.ForkChoice.NEIGHBOURS, 4, 5))
                .containsExactly(4, 0);
        for (int i = 0; i < 200; i++) {
            List<Integer> f = ForkChooser.choose(Mode.TOKEN, PhilosopherProperties.ForkChoice.RANDOM, 0, 5);
            org.assertj.core.api.Assertions.assertThat(f).hasSize(2).doesNotHaveDuplicates().allMatch(x -> x >= 0 && x < 5);
        }
        org.assertj.core.api.Assertions.assertThat(ForkChooser.choose(Mode.SPOILED, null, 0, 5)).isEmpty();
    }
}
