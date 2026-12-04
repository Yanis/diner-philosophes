package fr.master.philo.philosopher;

import fr.master.philo.common.Mode;
import fr.master.philo.philosopher.strategy.*;
import fr.master.philo.philosopher.token.TokenProtocol;
import fr.master.philo.philosopher.token.TokenStrategy;
import fr.master.philo.philosopher.zk.ZooKeeperForkStrategy;
import org.apache.curator.framework.CuratorFramework;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/** Fabrique la bonne stratégie selon le mode demandé. */
@Component
public class StrategyFactory {

    private final Identity identity;
    private final SupervisorClient supervisor;
    private final TokenProtocol tokenProtocol;
    private final ObjectProvider<CuratorFramework> zookeeper;

    public StrategyFactory(Identity identity, SupervisorClient supervisor, TokenProtocol tokenProtocol,
                           ObjectProvider<CuratorFramework> zookeeper) {
        this.identity = identity;
        this.supervisor = supervisor;
        this.tokenProtocol = tokenProtocol;
        this.zookeeper = zookeeper;
    }

    public ForkStrategy create(Mode mode, long epoch) {
        return switch (mode) {
            case SPOILED -> new SpoiledStrategy();
            case NAIVE -> new NaiveSupervisorStrategy(supervisor, identity.id());
            case PAIR_UNSAFE, PAIR_LOCKED -> new PairSupervisorStrategy(supervisor, identity.id());
            case TOKEN -> {
                tokenProtocol.reset(epoch);   // chacun repart avec son propre jeton
                yield new TokenStrategy(tokenProtocol);
            }
            case ZOOKEEPER -> new ZooKeeperForkStrategy(zookeeper.getObject());
        };
    }
}
