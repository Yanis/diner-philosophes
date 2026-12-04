package fr.master.philo.common;

/**
 * Ordre de changement de mode envoyé par le moniteur (tableau de bord) aux services.
 * L'époque ("epoch") est un numéro de génération : tout message d'une ancienne époque est ignoré,
 * ce qui évite qu'un vieux jeton ou une vieille demande pollue le nouveau run.
 */
public record ModeChange(Mode mode, long epoch) {
}
