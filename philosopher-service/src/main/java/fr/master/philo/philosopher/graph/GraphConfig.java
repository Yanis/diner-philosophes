package fr.master.philo.philosopher.graph;

import fr.master.philo.philosopher.Identity;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class GraphConfig {

    @Bean
    WorkerService workerService(Identity identity) {
        return new WorkerService(identity.id());
    }

    @Bean
    WorkerClient workerClient() {
        return new HttpWorkerClient();
    }

    @Bean
    MasterService masterService(WorkerClient client) {
        return new MasterService(client);
    }
}
