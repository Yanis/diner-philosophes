package fr.master.philo.common;

/** Événements envoyés par un philosophe au moniteur (section 1). */
public enum EventType {
    /** Le philosophe a faim : il commence à chercher ses fourchettes. */
    HUNGRY,
    /** Le philosophe a obtenu ses fourchettes et mange. */
    EATING,
    /** Le philosophe a fini de manger (envoyé AVANT de rendre les fourchettes). */
    DONE
}
