package fr.master.philo.monitor;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MonitorConfig {
    @Bean
    MonitorStore monitorStore(MonitorProperties props) {
        return new MonitorStore(props.deadlockThresholdMs());
    }
}
