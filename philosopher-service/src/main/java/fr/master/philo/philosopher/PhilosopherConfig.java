package fr.master.philo.philosopher;

import fr.master.philo.common.LamportClock;
import fr.master.philo.philosopher.strategy.SupervisorClient;
import fr.master.philo.philosopher.token.HttpPeerTransport;
import fr.master.philo.philosopher.token.TokenProtocol;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

/** Déclaration des objets (beans) du philosophe. */
@Configuration
public class PhilosopherConfig {

    @Bean
    Identity identity(PhilosopherProperties props) {
        return Identity.from(props);
    }

    /** Une seule horloge de Lamport par philosophe, partagée par la boucle et le protocole. */
    @Bean
    LamportClock lamportClock() {
        return new LamportClock();
    }

    @Bean
    SupervisorClient supervisorClient(PhilosopherProperties props) {
        return new SupervisorClient(props.supervisorUrl());
    }

    @Bean(destroyMethod = "shutdown")
    HttpPeerTransport peerTransport(Identity id, PhilosopherProperties props) {
        return new HttpPeerTransport(id.id(), id.count(), props::peerUrl);
    }

    @Bean
    TokenProtocol tokenProtocol(Identity id, LamportClock clock, HttpPeerTransport transport, PhilosopherProperties props) {
        TokenProtocol protocol = new TokenProtocol(id.id(), id.count(), clock, transport, props.retransmitMs());
        transport.setEpochSupplier(protocol::epoch);
        return protocol;
    }

    /** Client ZooKeeper, créé seulement si le mode ZOOKEEPER est utilisé (@Lazy). */
    @Bean(destroyMethod = "close")
    @Lazy
    CuratorFramework curator(PhilosopherProperties props) {
        CuratorFramework client = CuratorFrameworkFactory.newClient(
                props.zookeeperConnect(), 10_000, 3_000, new ExponentialBackoffRetry(500, 5));
        client.start();
        return client;
    }
}
