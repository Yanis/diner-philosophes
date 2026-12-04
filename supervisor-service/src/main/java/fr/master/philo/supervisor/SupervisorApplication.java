package fr.master.philo.supervisor;

import fr.master.philo.common.Mode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class SupervisorApplication {

    public static void main(String[] args) {
        SpringApplication.run(SupervisorApplication.class, args);
    }

    @Bean
    ForkTable forkTable(@Value("${supervisor.fork-count}") int forks,
                        @Value("${supervisor.race-window-ms}") long raceWindowMs,
                        @Value("${supervisor.initial-mode}") Mode mode) {
        return new ForkTable(forks, raceWindowMs, mode);
    }
}
