package fr.master.philo.monitor;

import fr.master.philo.common.Mode;
import fr.master.philo.common.ModeChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Pilotage de la démo depuis le tableau de bord : changement de mode, lecture de l'état
 * des jetons, relais vers le Master pour la partie graphe.
 * (Le moniteur ne participe JAMAIS à l'attribution des fourchettes : il observe et pilote la démo.)
 */
@Service
public class ControlService {

    private static final Logger log = LoggerFactory.getLogger(ControlService.class);

    private final MonitorStore store;
    private final MonitorProperties props;
    private final RestClient fast;
    private final RestClient slow;
    private volatile String pace = "normal";

    public String pace() {
        return pace;
    }

    public ControlService(MonitorStore store, MonitorProperties props) {
        this.store = store;
        this.props = props;
        this.fast = client(Duration.ofSeconds(2));
        this.slow = client(Duration.ofSeconds(120));
    }

    private static RestClient client(Duration readTimeout) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(http);
        f.setReadTimeout(readTimeout);
        return RestClient.builder().requestFactory(f).build();
    }

    String philosopherUrl(int id) {
        return store.knownUrls().getOrDefault(id, props.philosopherUrl(id));
    }

    /**
     * Changement de mode en 3 phases, sinon un philosophe encore dans l'ancien mode pourrait
     * prendre une fourchette juste après la remise à zéro du superviseur (elle resterait bloquée) :
     *   1. arrêter TOUS les philosophes (en parallèle, on attend qu'ils soient arrêtés) ;
     *   2. remettre le superviseur et le moniteur à zéro ;
     *   3. redémarrer tous les philosophes dans le nouveau mode, avec une nouvelle époque.
     */
    public synchronized Map<String, Object> switchMode(Mode mode) {
        long epoch = store.epoch() + 1;
        Map<String, Object> result = java.util.Collections.synchronizedMap(new LinkedHashMap<>());
        result.put("mode", mode);
        result.put("epoch", epoch);

        onAllPhilosophers(url -> slow.post().uri(url + "/admin/stop").retrieve().toBodilessEntity(), "stop", result);

        try {
            fast.post().uri(props.supervisorUrl() + "/admin/reset?mode=" + mode).retrieve().toBodilessEntity();
            result.put("supervisor", "ok");
        } catch (Exception e) {
            result.put("supervisor", "injoignable : " + e.getMessage());
        }
        store.reset(mode, epoch);

        onAllPhilosophers(url -> fast.post().uri(url + "/admin/mode")
                .contentType(MediaType.APPLICATION_JSON)
                .body(new ModeChange(mode, epoch))
                .retrieve().toBodilessEntity(), "start", result);
        log.info("Passage en mode {} (epoch {}) : {}", mode, epoch, result);
        return result;
    }

    private void onAllPhilosophers(java.util.function.Consumer<String> call, String phase, Map<String, Object> result) {
        java.util.List<java.util.concurrent.CompletableFuture<Void>> calls = new java.util.ArrayList<>();
        for (int i = 0; i < props.philosopherCount(); i++) {
            final int id = i;
            String url = philosopherUrl(i);
            calls.add(java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    call.accept(url);
                    result.put("P" + id, "ok");
                } catch (Exception e) {
                    log.warn("Philosophe {} injoignable ({}) pendant la phase {} : {}", id, url, phase, e.getMessage());
                    result.put("P" + id, "injoignable");
                }
            }));
        }
        calls.forEach(java.util.concurrent.CompletableFuture::join);
    }

    /** Rythme "normal" (démo tranquille) ou "fast" (forte contention : les failles apparaissent vite). */
    public Map<String, Object> setTiming(String preset) {
        this.pace = preset;
        String q = "fast".equals(preset)
                ? "thinkMinMs=0&thinkMaxMs=60&eatMinMs=40&eatMaxMs=120"
                : "thinkMinMs=500&thinkMaxMs=1500&eatMinMs=500&eatMaxMs=1500";
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < props.philosopherCount(); i++) {
            try {
                fast.post().uri(philosopherUrl(i) + "/admin/timing?" + q).retrieve().toBodilessEntity();
                result.put("P" + i, "ok");
            } catch (Exception e) {
                result.put("P" + i, "injoignable");
            }
        }
        result.put("preset", preset);
        return result;
    }

    public Map<String, Object> collectStatuses() {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < props.philosopherCount(); i++) {
            try {
                result.put(String.valueOf(i), fast.get().uri(philosopherUrl(i) + "/admin/status").retrieve().body(Map.class));
            } catch (Exception e) {
                result.put(String.valueOf(i), Map.of("error", "injoignable"));
            }
        }
        try {
            result.put("supervisor", fast.get().uri(props.supervisorUrl() + "/forks").retrieve().body(Map.class));
        } catch (Exception e) {
            result.put("supervisor", Map.of("error", "injoignable"));
        }
        return result;
    }

    public Object forwardToMaster(String operation, Map<String, String> params) {
        return post(slow, philosopherUrl(0) + "/master/" + operation, params);
    }

    public Object forwardFault(int philosopherId, Map<String, String> params) {
        return post(fast, philosopherUrl(philosopherId) + "/admin/fault", params);
    }

    private Object post(RestClient client, String base, Map<String, String> params) {
        UriComponentsBuilder b = UriComponentsBuilder.fromUriString(base);
        params.forEach(b::queryParam);
        try {
            return client.post().uri(b.build().toUri()).retrieve().body(Object.class);
        } catch (Exception e) {
            return Map.of("error", e.getMessage());
        }
    }
}
