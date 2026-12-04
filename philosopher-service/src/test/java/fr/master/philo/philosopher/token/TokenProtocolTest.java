package fr.master.philo.philosopher.token;

import fr.master.philo.common.LamportClock;
import fr.master.philo.philosopher.token.Messages.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/**
 * Tests UNITAIRES du protocole à jetons (JUnit 5 + Mockito).
 * Le réseau est remplacé par un mock : on vérifie exactement quels messages le protocole envoie.
 * Le philosophe testé est P0, il y a 3 philosophes / 3 fourchettes.
 */
class TokenProtocolTest {

    private PeerTransport net;
    private TokenProtocol p0;

    @BeforeEach
    void setUp() {
        net = mock(PeerTransport.class);
        p0 = new TokenProtocol(0, 3, new LamportClock(), net, 50);
    }

    @org.junit.jupiter.api.AfterEach
    void tearDown() {
        p0.reset(999);   // débloque un éventuel thread encore en attente
    }

    @Test
    @DisplayName("Au départ, P_i détient le jeton de F_i")
    void etatInitial() {
        assertThat(p0.heldTokens()).containsExactly(0);
    }

    @Test
    @DisplayName("Une demande est diffusée avec une estampille de Lamport")
    void demandeDiffusee() throws Exception {
        p0.acquire(List.of(0));   // il a déjà F0 : mange tout de suite
        ArgumentCaptor<RequestMessage> c = ArgumentCaptor.forClass(RequestMessage.class);
        verify(net).broadcastRequest(c.capture());
        assertThat(c.getValue().from()).isEqualTo(0);
        assertThat(c.getValue().ts()).isEqualTo(1);
        assertThat(p0.isEating()).isTrue();
    }

    @Test
    @DisplayName("Un philosophe au repos cède son jeton au demandeur")
    void cedeSonJetonAuRepos() {
        assertThat(p0.onRequest(new RequestMessage(1, 5, List.of(0, 1), 0))).isEqualTo(Ack.ACCEPTED);
        ArgumentCaptor<TokenMessage> c = ArgumentCaptor.forClass(TokenMessage.class);
        verify(net).sendToken(eq(1), c.capture());
        assertThat(c.getValue().fork()).isZero();
        assertThat(c.getValue().generation()).isEqualTo(1);    // génération incrémentée
        assertThat(p0.heldTokens()).isEmpty();                  // retiré AVANT l'envoi
    }

    @Test
    @DisplayName("Il garde son jeton face à une demande PLUS JEUNE que la sienne")
    void gardeFaceAPlusJeune() throws Exception {
        CompletableFuture<Void> eating = acquireAsync(List.of(0, 1));   // ts = 1, attend F1
        Thread.sleep(20);
        p0.onRequest(new RequestMessage(2, 10, List.of(0, 2), 0));       // ts = 10 : plus jeune
        verify(net, never()).sendToken(anyInt(), any());
        assertThat(p0.heldTokens()).contains(0);
        eating.cancel(true);
    }

    @Test
    @DisplayName("Il CÈDE son jeton à une demande plus ANCIENNE même s'il attend (évite l'interblocage)")
    void cedeAPlusAncien() throws Exception {
        p0.onRequest(new RequestMessage(2, 100, List.of(2), 0));  // fait monter l'horloge de P0 à 101
        CompletableFuture<Void> eating = acquireAsync(List.of(0, 1)); // ts = 102
        Thread.sleep(20);
        p0.onRequest(new RequestMessage(1, 3, List.of(0, 1), 0)); // ts = 3 : plus ancien
        verify(net).sendToken(eq(1), argThat(t -> t.fork() == 0));
        assertThat(p0.heldTokens()).doesNotContain(0);
        eating.cancel(true);
    }

    @Test
    @DisplayName("Ordre total : à estampille égale, le plus petit identifiant gagne")
    void departageParIdentifiant() {
        p0.onRequest(new RequestMessage(2, 7, List.of(0), 0));
        p0.onRequest(new RequestMessage(1, 7, List.of(0), 0));
        // Le jeton est parti à P2 dès la première demande (seule connue) ; on vérifie l'ordre de la file.
        assertThat(p0.queue()).extracting(TokenProtocol.Request::philosopher).containsExactly(1, 2);
    }

    @Test
    @DisplayName("On ne cède pas un jeton pendant qu'on mange ; on le cède juste après")
    void pasPendantLeRepas() throws Exception {
        p0.acquire(List.of(0));
        p0.onRequest(new RequestMessage(1, 50, List.of(0, 1), 0));
        verify(net, never()).sendToken(anyInt(), any());
        p0.release();
        verify(net).broadcastRelease(any());
        verify(net).sendToken(eq(1), argThat(t -> t.fork() == 0));
    }

    @Test
    @DisplayName("Un jeton reçu deux fois (retransmission) n'est compté qu'une fois")
    void doublonIgnore() {
        TokenMessage t = new TokenMessage(1, 4, 1, 9, 0, 0);
        p0.onToken(t);
        p0.onToken(t);
        assertThat(p0.heldTokens()).containsExactly(0, 1);
        assertThat(p0.status().get("duplicatesIgnored")).isEqualTo(1L);
        assertThat(p0.status().get("tokensReceived")).isEqualTo(1L);
    }

    @Test
    @DisplayName("Messages d'une autre époque : périmé → abandon, futur → réessayer")
    void epoques() {
        p0.reset(3);
        assertThat(p0.onRequest(new RequestMessage(1, 1, List.of(0), 2))).isEqualTo(Ack.STALE_EPOCH);
        assertThat(p0.onToken(new TokenMessage(1, 1, 1, 1, 4, 0))).isEqualTo(Ack.FUTURE_EPOCH);
        assertThat(p0.heldTokens()).containsExactly(0);
    }

    @Test
    @DisplayName("Une vieille demande arrivée après son RELEASE est ignorée")
    void demandeArriveeApresRelease() {
        p0.onRelease(new ReleaseMessage(1, 8, 9, 0));
        p0.onRequest(new RequestMessage(1, 8, List.of(0, 1), 0));
        assertThat(p0.queue()).isEmpty();
        verify(net, never()).sendToken(anyInt(), any());
    }

    @Test
    @DisplayName("Sans réponse, la demande est rediffusée (retransmission)")
    void retransmission() throws Exception {
        CompletableFuture<Void> eating = acquireAsync(List.of(0, 1));   // F1 n'arrive jamais…
        Thread.sleep(250);                                               // retransmitMs = 50
        verify(net, atLeast(3)).broadcastRequest(argThat(m -> m.ts() == 1)); // même estampille
        p0.onToken(new TokenMessage(1, 1, 1, 2, 0, 0));                     // …puis arrive
        eating.get(1, TimeUnit.SECONDS);
        assertThat(p0.isEating()).isTrue();
    }

    @Test
    @DisplayName("Rattrapage : un jeton inutile reçu → on renvoie notre RELEASE à l'expéditeur")
    void rattrapageRelease() throws Exception {
        p0.acquire(List.of(0));
        p0.release();
        p0.onToken(new TokenMessage(1, 1, 2, 30, 0, 0));   // P2 croit encore que P0 attend
        verify(net).sendRelease(eq(2), argThat(r -> r.from() == 0 && r.requestTs() == 1));
    }

    @Test
    @DisplayName("Jeton arrivé AVANT le RELEASE de son expéditeur : on ne le lui renvoie pas")
    void jetonAvantRelease() {
        p0.onRequest(new RequestMessage(2, 3, List.of(1), 0));   // P0 sait que P2 voulait F1 (ts = 3)
        // P2 a fini (demande 3 servie) et cède F1 à P0 ; son RELEASE n'est pas encore arrivé.
        p0.onToken(new TokenMessage(1, 1, 2, 9, 0, 3));
        verify(net, never()).sendToken(eq(2), any());           // pas d'aller-retour inutile
        assertThat(p0.heldTokens()).contains(1);
        assertThat(p0.queue()).isEmpty();
    }

    @Test
    @DisplayName("Fourchette inexistante : erreur")
    void fourchetteInvalide() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> p0.acquire(List.of(7)));
    }

    private CompletableFuture<Void> acquireAsync(List<Integer> forks) {
        return CompletableFuture.runAsync(() -> {
            try {
                p0.acquire(forks);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }
}
