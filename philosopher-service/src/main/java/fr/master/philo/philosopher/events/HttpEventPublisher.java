package fr.master.philo.philosopher.events;

import fr.master.philo.common.PhilosopherEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

/** Envoi HTTP synchrone au moniteur. Si le moniteur est en panne, le philosophe continue quand même. */
public class HttpEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(HttpEventPublisher.class);
    private final RestClient client;
    private final String monitorUrl;
    private volatile long lastWarning;

    public HttpEventPublisher(String monitorUrl) {
        this.monitorUrl = monitorUrl;
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build());
        f.setReadTimeout(Duration.ofSeconds(1));
        this.client = RestClient.builder().requestFactory(f).build();
    }

    @Override
    public void publish(PhilosopherEvent event) {
        try {
            client.post().uri(monitorUrl + "/api/events")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(event)
                    .retrieve().toBodilessEntity();
        } catch (Exception e) {
            // Le moniteur n'est qu'un observateur : sa panne ne doit pas bloquer les philosophes.
            if (System.currentTimeMillis() - lastWarning > 10_000) {
                lastWarning = System.currentTimeMillis();
                log.warn("Moniteur injoignable ({}) : {}", monitorUrl, e.getMessage());
            }
        }
    }
}
