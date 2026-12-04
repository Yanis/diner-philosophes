package fr.master.philo.philosopher.token;

import fr.master.philo.philosopher.token.Messages.ReleaseMessage;
import fr.master.philo.philosopher.token.Messages.RequestMessage;
import fr.master.philo.philosopher.token.Messages.TokenMessage;

/**
 * Envoi de messages aux autres philosophes.
 * CONTRAT : toutes les méthodes sont NON BLOQUANTES (l'envoi se fait en arrière-plan,
 * avec réessais). Le protocole peut donc les appeler en tenant son verrou.
 *
 * Interface séparée = on peut remplacer le réseau HTTP par un réseau simulé en mémoire
 * dans les tests (délais, pertes, pannes) ou par un mock Mockito.
 */
public interface PeerTransport {

    /** Diffuse une demande à tous les autres philosophes. */
    void broadcastRequest(RequestMessage message);

    /** Diffuse une libération à tous les autres philosophes. */
    void broadcastRelease(ReleaseMessage message);

    /** Envoie une libération à un seul philosophe (rattrapage d'un message perdu). */
    void sendRelease(int to, ReleaseMessage message);

    /** Transfère un jeton. Doit réessayer jusqu'à livraison (sinon le jeton serait perdu). */
    void sendToken(int to, TokenMessage message);
}
