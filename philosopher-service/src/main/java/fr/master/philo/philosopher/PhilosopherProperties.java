package fr.master.philo.philosopher;

import fr.master.philo.common.Mode;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configuration d'un philosophe (préfixe "philo" dans application.yml). */
@ConfigurationProperties(prefix = "philo")
public record PhilosopherProperties(
        int id,
        boolean idFromHostname,
        int count,
        String peerUrlPattern,
        Mode mode,
        ForkChoice forkChoice,
        long thinkMinMs,
        long thinkMaxMs,
        long eatMinMs,
        long eatMaxMs,
        String monitorUrl,
        String supervisorUrl,
        String zookeeperConnect,
        String eventsTransport,
        String eventsTopic,
        long retransmitMs,
        int masterId,
        boolean autostart) {

    public enum ForkChoice { NEIGHBOURS, RANDOM }

    public String peerUrl(int peerId) {
        return String.format(peerUrlPattern, peerId);
    }
}
