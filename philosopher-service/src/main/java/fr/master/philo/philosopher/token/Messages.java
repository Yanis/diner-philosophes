package fr.master.philo.philosopher.token;

import java.util.List;

/**
 * Les 3 messages du protocole à jetons (tous en HTTP POST, en JSON).
 * Chaque message porte une estampille de Lamport et l'époque (numéro de run).
 */
public final class Messages {

    private Messages() {
    }

    /** REQUEST : "moi, {from}, je veux manger avec ces fourchettes ; ma demande date de {ts}". Diffusé à tous. */
    public record RequestMessage(int from, long ts, List<Integer> forks, long epoch) {
    }

    /** RELEASE : "j'ai fini de manger, oubliez ma demande {requestTs}". Diffusé à tous. */
    public record ReleaseMessage(int from, long requestTs, long lamport, long epoch) {
    }

    /**
     * TOKEN : transfert du jeton de la fourchette {fork}.
     * {generation} augmente de 1 à chaque transfert : un jeton reçu deux fois (retransmission)
     * a la même génération et est ignoré la seconde fois → le jeton n'est jamais dupliqué.
     * {senderDoneTs} = estampille de la dernière demande terminée par l'expéditeur (0 si aucune) :
     * si le jeton arrive AVANT le RELEASE de l'expéditeur, le destinataire sait quand même
     * que cette demande est servie (évite de lui renvoyer le jeton pour rien).
     */
    public record TokenMessage(int fork, long generation, int from, long lamport, long epoch, long senderDoneTs) {
    }

    /** Réponse à chaque message. */
    public enum Ack {
        /** Message pris en compte (ou doublon déjà pris en compte). */
        ACCEPTED,
        /** Message d'une ancienne époque : l'expéditeur doit l'abandonner. */
        STALE_EPOCH,
        /** Le destinataire n'est pas encore passé à cette époque : réessayer plus tard. */
        FUTURE_EPOCH
    }
}
