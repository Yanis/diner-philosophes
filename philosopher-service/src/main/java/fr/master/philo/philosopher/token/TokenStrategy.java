package fr.master.philo.philosopher.token;

import fr.master.philo.philosopher.strategy.ForkStrategy;

import java.util.List;
import java.util.Map;

/** Branche le protocole à jetons dans la boucle du philosophe. */
public class TokenStrategy implements ForkStrategy {

    private final TokenProtocol protocol;

    public TokenStrategy(TokenProtocol protocol) {
        this.protocol = protocol;
    }

    @Override
    public void acquire(List<Integer> forks) throws InterruptedException {
        protocol.acquire(forks);
    }

    @Override
    public void release(List<Integer> forks) {
        protocol.release();
    }

    @Override
    public Map<String, Object> status() {
        return protocol.status();
    }
}
