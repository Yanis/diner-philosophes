package fr.master.philo.common;

/**
 * Horloge logique de Lamport.
 *
 * Règles (Lamport, 1978) :
 *  1. avant chaque événement local ou envoi de message : C := C + 1 ;
 *  2. à la réception d'un message portant l'estampille T : C := max(C, T) + 1.
 *
 * Propriété garantie : si a "s'est produit avant" b (relation causale), alors C(a) < C(b).
 * En départageant les égalités par l'identifiant du processus, on obtient un ordre
 * total cohérent avec la causalité : c'est ce qu'on utilise pour ordonner les demandes.
 *
 * Les méthodes sont synchronisées car plusieurs threads HTTP peuvent la modifier en même temps.
 */
public class LamportClock {

    private long time;

    public LamportClock() {
        this(0);
    }

    public LamportClock(long initial) {
        this.time = initial;
    }

    /** Événement local ou envoi : incrémente et renvoie la nouvelle valeur. */
    public synchronized long tick() {
        return ++time;
    }

    /** Réception d'un message estampillé {@code received}. */
    public synchronized long onReceive(long received) {
        time = Math.max(time, received) + 1;
        return time;
    }

    public synchronized long get() {
        return time;
    }

    public synchronized void reset() {
        time = 0;
    }
}
