package fr.master.philo.philosopher.strategy;

import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

/** Appels HTTP vers le supervisor-service (sections 2 et 3). */
public class SupervisorClient {

    private final RestClient client;
    private final String base;

    public SupervisorClient(String supervisorUrl) {
        this.base = supervisorUrl;
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build());
        f.setReadTimeout(Duration.ofSeconds(3));
        this.client = RestClient.builder().requestFactory(f).build();
    }

    public boolean isAvailable(int fork) {
        return Boolean.TRUE.equals(client.get().uri(base + "/forks/{f}/available", fork).retrieve().body(Boolean.class));
    }

    public boolean acquire(int fork, int philo) {
        return Boolean.TRUE.equals(client.post().uri(base + "/forks/{f}/acquire?philo={p}", fork, philo).retrieve().body(Boolean.class));
    }

    public void release(int fork, int philo) {
        client.post().uri(base + "/forks/{f}/release?philo={p}", fork, philo).retrieve().toBodilessEntity();
    }

    public boolean acquirePair(int philo, int a, int b) {
        return Boolean.TRUE.equals(client.post().uri(base + "/forks/pair/acquire?philo={p}&a={a}&b={b}", philo, a, b)
                .retrieve().body(Boolean.class));
    }

    public void releasePair(int philo, int a, int b) {
        client.post().uri(base + "/forks/pair/release?philo={p}&a={a}&b={b}", philo, a, b).retrieve().toBodilessEntity();
    }
}
