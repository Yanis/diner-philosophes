package fr.master.philo.philosopher;

import fr.master.philo.common.Mode;
import fr.master.philo.philosopher.PhilosopherProperties.ForkChoice;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Règle d'attribution des fourchettes à un philosophe qui a faim.
 *  - Sections 1 à 3.2 : table ronde classique, P_i utilise F_i (gauche) et F_(i+1) mod N (droite).
 *  - Section 3.3 / 3.4 : "deux fourchettes quelconques, sans contrainte de voisinage".
 *    Règle NEIGHBOURS (défaut) : la paire classique {i, i+1}.
 *    Règle RANDOM : deux fourchettes distinctes tirées au hasard à chaque repas.
 *    Le protocole est correct dans les deux cas, car il ne suppose jamais de voisinage.
 */
public final class ForkChooser {

    private ForkChooser() {
    }

    public static List<Integer> choose(Mode mode, ForkChoice choice, int id, int n) {
        if (mode == Mode.SPOILED) return List.of();
        boolean random = choice == ForkChoice.RANDOM && (mode == Mode.TOKEN || mode == Mode.ZOOKEEPER);
        if (random) {
            ThreadLocalRandom r = ThreadLocalRandom.current();
            int a = r.nextInt(n);
            int b = r.nextInt(n - 1);
            if (b >= a) b++;
            return List.of(a, b);
        }
        return List.of(id, (id + 1) % n);   // gauche puis droite
    }
}
