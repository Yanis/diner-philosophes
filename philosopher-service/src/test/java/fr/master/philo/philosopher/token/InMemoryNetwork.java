package fr.master.philo.philosopher.token;

import fr.master.philo.common.LamportClock;
import fr.master.philo.philosopher.token.Messages.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Réseau SIMULÉ en mémoire pour les tests de concurrence et de résilience.
 * Il reproduit ce que fait HttpPeerTransport (envoi asynchrone + réessais avec backoff),
 * mais on peut y injecter :
 *   - des délais aléatoires (messages qui se doublent → désordre),
 *   - des pertes aléatoires (failRate),
 *   - la panne complète d'un philosophe pendant un moment (setDown).
 */
public class InMemoryNetwork {

    private final List<TokenProtocol> nodes = new ArrayList<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(16);
    private final long maxDelayMs;
    private final double failRate;
    private final boolean[] down;
    final AtomicLong delivered = new AtomicLong();
    final AtomicLong lost = new AtomicLong();

    public InMemoryNetwork(int n, long maxDelayMs, double failRate, long retransmitMs) {
        this.maxDelayMs = maxDelayMs;
        this.failRate = failRate;
        this.down = new boolean[n];
        for (int i = 0; i < n; i++) nodes.add(new TokenProtocol(i, n, new LamportClock(), transportFor(i, n), retransmitMs));
    }

    public TokenProtocol node(int i) {
        return nodes.get(i);
    }

    public synchronized void setDown(int i, boolean isDown) {
        down[i] = isDown;
    }

    private synchronized boolean isDown(int i) {
        return down[i];
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }

    private PeerTransport transportFor(int me, int n) {
        return new PeerTransport() {
            @Override
            public void broadcastRequest(RequestMessage m) {
                for (int p = 0; p < n; p++) if (p != me) { int to = p; send(me, to, () -> node(to).onRequest(m), 6, 0); }
            }

            @Override
            public void broadcastRelease(ReleaseMessage m) {
                for (int p = 0; p < n; p++) if (p != me) { int to = p; send(me, to, () -> node(to).onRelease(m), 6, 0); }
            }

            @Override
            public void sendRelease(int to, ReleaseMessage m) {
                send(me, to, () -> node(to).onRelease(m), 6, 0);
            }

            @Override
            public void sendToken(int to, TokenMessage m) {
                send(me, to, () -> node(to).onToken(m), Integer.MAX_VALUE, 0);
            }
        };
    }

    private void send(int from, int to, Supplier<Ack> delivery, int maxAttempts, int attempt) {
        long delay = maxDelayMs == 0 ? 0 : ThreadLocalRandom.current().nextLong(maxDelayMs + 1);
        if (attempt > 0) delay += Math.min(200, 10L << Math.min(attempt, 4));   // backoff
        try {
            scheduler.schedule(() -> {
                boolean failure = isDown(to) || isDown(from) || ThreadLocalRandom.current().nextDouble() < failRate;
                if (!failure) {
                    Ack ack = delivery.get();
                    if (ack != Ack.FUTURE_EPOCH) {
                        delivered.incrementAndGet();
                        return;
                    }
                } else {
                    lost.incrementAndGet();
                }
                if (attempt + 1 < maxAttempts) send(from, to, delivery, maxAttempts, attempt + 1);
            }, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // réseau arrêté (fin du test)
        }
    }
}
