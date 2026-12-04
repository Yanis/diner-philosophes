package fr.master.philo.supervisor;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Test d'intégration Spring Boot de l'API HTTP du superviseur (MockMvc). */
@SpringBootTest(properties = {"supervisor.race-window-ms=0", "supervisor.initial-mode=PAIR_LOCKED"})
@AutoConfigureMockMvc
class SupervisorControllerTest {

    @Autowired
    MockMvc mvc;

    @Test
    void cycleCompletDUnePaire() throws Exception {
        mvc.perform(post("/admin/reset").param("mode", "PAIR_LOCKED")).andExpect(status().isOk());
        mvc.perform(post("/forks/pair/acquire").param("philo", "0").param("a", "0").param("b", "1"))
                .andExpect(content().string("true"));
        mvc.perform(post("/forks/pair/acquire").param("philo", "1").param("a", "1").param("b", "2"))
                .andExpect(content().string("false"));
        mvc.perform(post("/forks/pair/release").param("philo", "0").param("a", "0").param("b", "1"))
                .andExpect(status().isOk());
        mvc.perform(post("/forks/pair/acquire").param("philo", "1").param("a", "1").param("b", "2"))
                .andExpect(content().string("true"));
    }

    @Test
    void fourchetteInvalideRefusee() throws Exception {
        mvc.perform(get("/forks/42/available")).andExpect(status().isBadRequest());
        mvc.perform(post("/forks/pair/acquire").param("philo", "0").param("a", "1").param("b", "1"))
                .andExpect(status().isBadRequest());
    }
}
