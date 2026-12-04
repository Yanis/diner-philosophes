package fr.master.philo.philosopher;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Filtre HTTP qui simule des pannes réseau sur les messages entrants (/token/**, /worker/**) :
 * latence, pertes aléatoires, ou service complètement indisponible.
 * Sert aux tests de résilience (section 4) et à la démo Master–Worker (section 5).
 */
@Component
public class FaultInjector extends OncePerRequestFilter {

    private volatile long delayMs;
    private volatile double failRate;
    private volatile boolean down;

    public void configure(long delayMs, double failRate, boolean down) {
        this.delayMs = delayMs;
        this.failRate = failRate;
        this.down = down;
    }

    public Map<String, Object> describe() {
        return Map.of("delayMs", delayMs, "failRate", failRate, "down", down);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String p = request.getRequestURI();
        return !(p.startsWith("/token/") || p.startsWith("/worker/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        if (down || (failRate > 0 && ThreadLocalRandom.current().nextDouble() < failRate)) {
            res.sendError(503, "Panne simulée");
            return;
        }
        if (delayMs > 0) {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        chain.doFilter(req, res);
    }
}
