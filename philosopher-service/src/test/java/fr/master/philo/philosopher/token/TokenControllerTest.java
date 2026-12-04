package fr.master.philo.philosopher.token;

import fr.master.philo.philosopher.FaultInjector;
import fr.master.philo.philosopher.token.Messages.Ack;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Test de la couche HTTP du protocole (Spring MockMvc) + filtre d'injection de pannes. */
@WebMvcTest(TokenController.class)
@Import(FaultInjector.class)
class TokenControllerTest {

    @Autowired
    MockMvc mvc;
    @Autowired
    FaultInjector faults;
    @MockitoBean
    TokenProtocol protocol;

    @Test
    void uneDemandeJsonEstTransmiseAuProtocole() throws Exception {
        when(protocol.onRequest(any())).thenReturn(Ack.ACCEPTED);
        mvc.perform(post("/token/request").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"from\":1,\"ts\":4,\"forks\":[1,2],\"epoch\":0}"))
                .andExpect(status().isOk())
                .andExpect(content().string("\"ACCEPTED\""));
    }

    @Test
    void panneSimuleeRenvoie503() throws Exception {
        faults.configure(0, 0, true);
        try {
            mvc.perform(post("/token/token").contentType(MediaType.APPLICATION_JSON)
                            .content("{\"fork\":1,\"generation\":1,\"from\":1,\"lamport\":3,\"epoch\":0}"))
                    .andExpect(status().isServiceUnavailable());
        } finally {
            faults.configure(0, 0, false);
        }
    }
}
