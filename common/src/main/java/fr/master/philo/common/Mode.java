package fr.master.philo.common;

/**
 * Les différentes versions du problème, une par section du sujet.
 * Un philosophe exécute toujours la même boucle (penser, avoir faim, manger) ;
 * seule change la façon d'obtenir les fourchettes.
 */
public enum Mode {
    /** Section 1 : philosophes gâtés, aucune ressource partagée. */
    SPOILED,
    /** Section 2 : superviseur naïf, fourchettes demandées une par une. */
    NAIVE,
    /** Section 3.1 : les deux fourchettes demandées d'un coup, superviseur SANS verrou. */
    PAIR_UNSAFE,
    /** Section 3.2 : les deux fourchettes demandées d'un coup, superviseur AVEC verrou. */
    PAIR_LOCKED,
    /** Section 3.3 : protocole distribué par jetons, aucun superviseur. */
    TOKEN,
    /** Section 3.4 : verrous distribués ZooKeeper (Apache Curator). */
    ZOOKEEPER
}
