package fr.master.philo.philosopher.token;

import fr.master.philo.philosopher.token.Messages.Ack;
import fr.master.philo.philosopher.token.Messages.ReleaseMessage;
import fr.master.philo.philosopher.token.Messages.RequestMessage;
import fr.master.philo.philosopher.token.Messages.TokenMessage;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Points d'entrée HTTP du protocole : les autres philosophes appellent ces URL. */
@RestController
@RequestMapping("/token")
public class TokenController {

    private final TokenProtocol protocol;

    public TokenController(TokenProtocol protocol) {
        this.protocol = protocol;
    }

    @PostMapping("/request")
    public Ack request(@RequestBody RequestMessage m) {
        return protocol.onRequest(m);
    }

    @PostMapping("/release")
    public Ack release(@RequestBody ReleaseMessage m) {
        return protocol.onRelease(m);
    }

    @PostMapping("/token")
    public Ack token(@RequestBody TokenMessage m) {
        return protocol.onToken(m);
    }
}
