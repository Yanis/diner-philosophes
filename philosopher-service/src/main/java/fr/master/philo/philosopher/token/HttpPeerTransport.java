package fr.master.philo.philosopher.token;

import fr.master.philo.philosopher.token.Messages.Ack;
import fr.master.philo.philosopher.token.Messages.ReleaseMessage;
import fr.master.philo.philosopher.token.Messages.RequestMessage;
import fr.master.philo.philosopher.token.Messages.TokenMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;

/**
 * Transport HTTP des messages du protocole, avec RÉESSAIS et BACKOFF EXPONENTIEL
 * (100 ms, 200 ms, 400 ms… plafonné à 2 s).
 *  - REQUEST / RELEASE : 6 tentatives max (le demandeur rediffuse de toute façon s'il attend trop).
 *  - TOKEN : réessayé SANS LIMITE tant que l'époque n'a pas changé — perdre un jeton
 *    bloquerait la fourchette pour toujours. Les doublons sont filtrés par génération.
 * Les envois sont faits par un pool de threads dédié : l'appelant n'est jamais bloqué.
 */
public class HttpPeerTransport implements PeerTransport {

    private static final Logger log = LoggerFactory.getLogger(HttpPeerTransport.class);
    private static final int MAX_ATTEMPTS = 6;

    private final int me;
    private final int count;
    private final IntFunction<String> urlOf;
    private final RestClient client;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(8);
    private volatile LongSupplier currentEpoch = () -> 0L;

    public HttpPeerTransport(int me, int count, IntFunction<String> urlOf) {
        this.me = me;
        this.count = count;
        this.urlOf = urlOf;
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofMillis(800)).build());
        f.setReadTimeout(Duration.ofSeconds(2));
        this.client = RestClient.builder().requestFactory(f).build();
    }

    public void setEpochSupplier(LongSupplier epochSupplier) {
        this.currentEpoch = epochSupplier;
    }

    @Override
    public void broadcastRequest(RequestMessage m) {
        for (int peer = 0; peer < count; peer++) {
            if (peer != me) send(peer, "/token/request", m, m.epoch(), 0, MAX_ATTEMPTS);
        }
    }

    @Override
    public void broadcastRelease(ReleaseMessage m) {
        for (int peer = 0; peer < count; peer++) {
            if (peer != me) send(peer, "/token/release", m, m.epoch(), 0, MAX_ATTEMPTS);
        }
    }

    @Override
    public void sendRelease(int to, ReleaseMessage m) {
        send(to, "/token/release", m, m.epoch(), 0, MAX_ATTEMPTS);
    }

    @Override
    public void sendToken(int to, TokenMessage m) {
        send(to, "/token/token", m, m.epoch(), 0, Integer.MAX_VALUE);
    }

    private void send(int to, String path, Object body, long epoch, int attempt, int maxAttempts) {
        scheduler.execute(() -> attempt(to, path, body, epoch, attempt, maxAttempts));
    }

    private void attempt(int to, String path, Object body, long epoch, int attempt, int maxAttempts) {
        if (currentEpoch.getAsLong() != epoch) return;     // le run a changé : message périmé
        try {
            Ack ack = client.post().uri(urlOf.apply(to) + path)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body)
                    .retrieve().body(Ack.class);
            if (ack == Ack.ACCEPTED || ack == Ack.STALE_EPOCH) return;   // livré (ou inutile)
        } catch (Exception e) {
            log.debug("Échec d'envoi {} vers P{} (tentative {}) : {}", path, to, attempt + 1, e.getMessage());
        }
        if (attempt + 1 >= maxAttempts) {
            log.warn("Abandon de l'envoi {} vers P{} après {} tentatives", path, to, maxAttempts);
            return;
        }
        long delay = Math.min(2000, 100L << Math.min(attempt, 5));
        if (attempt >= 2) log.info("P{} ne répond pas à {} : nouvel essai dans {} ms", to, path, delay);
        scheduler.schedule(() -> attempt(to, path, body, epoch, attempt + 1, maxAttempts), delay, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }
}
