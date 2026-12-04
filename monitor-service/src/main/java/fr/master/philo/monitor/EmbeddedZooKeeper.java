package fr.master.philo.monitor;

import org.apache.curator.test.TestingServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

/**
 * Serveur ZooKeeper embarqué : UNIQUEMENT pour la démo locale sans Docker (EMBEDDED_ZK=true).
 * En production (docker-compose / Kubernetes) on utilise un vrai serveur ZooKeeper.
 */
@Component
@ConditionalOnProperty(name = "monitor.embedded-zookeeper.enabled", havingValue = "true")
public class EmbeddedZooKeeper {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedZooKeeper.class);
    private final int port;
    private TestingServer server;

    public EmbeddedZooKeeper(@Value("${monitor.embedded-zookeeper.port}") int port) {
        this.port = port;
    }

    @PostConstruct
    void start() throws Exception {
        server = new TestingServer(port, true);
        log.info("ZooKeeper embarqué démarré sur {}", server.getConnectString());
    }

    @PreDestroy
    void stop() throws Exception {
        if (server != null) server.close();
    }
}
