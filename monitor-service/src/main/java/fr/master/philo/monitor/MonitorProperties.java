package fr.master.philo.monitor;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "monitor")
public record MonitorProperties(
        int philosopherCount,
        String philosopherUrlPattern,
        String supervisorUrl,
        long deadlockThresholdMs) {

    public String philosopherUrl(int id) {
        return String.format(philosopherUrlPattern, id);
    }
}
