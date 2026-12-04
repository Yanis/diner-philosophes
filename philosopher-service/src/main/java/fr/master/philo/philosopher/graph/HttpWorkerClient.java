package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.graph.GraphMessages.*;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

public class HttpWorkerClient implements WorkerClient {

    private final RestClient client;

    public HttpWorkerClient() {
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build());
        f.setReadTimeout(Duration.ofSeconds(60));
        this.client = RestClient.builder().requestFactory(f).build();
    }

    @Override
    public DegreeResult degree(String url, DegreeTask task) {
        return client.post().uri(url + "/worker/degree").contentType(MediaType.APPLICATION_JSON)
                .body(task).retrieve().body(DegreeResult.class);
    }

    @Override
    public void reachLoad(String url, ReachLoad load) {
        client.post().uri(url + "/worker/reach/load").contentType(MediaType.APPLICATION_JSON)
                .body(load).retrieve().toBodilessEntity();
    }

    @Override
    public ReachExpandResult reachExpand(String url, ReachExpand req) {
        return client.post().uri(url + "/worker/reach/expand").contentType(MediaType.APPLICATION_JSON)
                .body(req).retrieve().body(ReachExpandResult.class);
    }

    @Override
    public void reachDrop(String url, String jobId) {
        client.delete().uri(url + "/worker/reach/{j}", jobId).retrieve().toBodilessEntity();
    }
}
