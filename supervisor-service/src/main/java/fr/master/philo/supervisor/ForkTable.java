package fr.master.philo.supervisor;

import fr.master.philo.common.Mode;

import java.util.Arrays;
import java.util.concurrent.locks.ReentrantLock;

/**
 * L'état partagé des fourchettes, géré par le superviseur.
 * owner[f] = identifiant du philosophe qui a la fourchette f, ou FREE (-1).
 *
 * Cette classe contient VOLONTAIREMENT des versions fausses, pour les étudier :
 *
 *  ── Section 2 (NAIVE) : une fourchette à la fois ──────────────────────────────────────
 *    Le philosophe fait deux appels HTTP : "est-elle libre ?" puis "je la prends".
 *    Le superviseur n'a aucun contrôle global de cohérence (c'est demandé par le sujet).
 *    Failles :
 *      1. "check-then-act" (TOCTOU) : entre la question et la prise, un autre a pu la prendre ;
 *         {@link #naiveAcquire} écrase alors le propriétaire → deux philosophes ont la fourchette.
 *      2. Interblocage : si tous prennent leur fourchette gauche, plus personne n'a de droite.
 *      3. N'importe qui peut rendre n'importe quelle fourchette ({@link #naiveRelease}).
 *      4. Pas de file d'attente → famine possible.
 *
 *  ── Section 3.1 (PAIR_UNSAFE) : les deux d'un coup, sans verrou ──────────────────────────
 *    "Vérifier F_i et F_i+1 → les deux libres ? → réserver les deux" mais sans atomicité :
 *    deux threads Tomcat peuvent vérifier en même temps, voir "libre" tous les deux et réserver.
 *
 *  ── Section 3.2 (PAIR_LOCKED) : les deux d'un coup, AVEC verrou ─────────────────────────
 *    La même séquence est exécutée dans une SECTION CRITIQUE protégée par un ReentrantLock :
 *    un seul thread à la fois vérifie-et-réserve → plus de double attribution.
 *    Et comme on prend les deux ou aucune ("tout ou rien"), il n'y a plus d'attente en
 *    tenant une ressource (hold-and-wait) → plus d'interblocage.
 */
public class ForkTable {

    public static final int FREE = -1;

    private final int[] owner;
    private final long raceWindowMs;
    private final ReentrantLock lock = new ReentrantLock(true); // verrou équitable (FIFO)
    private volatile Mode mode;

    public ForkTable(int forkCount, long raceWindowMs, Mode mode) {
        this.owner = new int[forkCount];
        this.raceWindowMs = raceWindowMs;
        this.mode = mode;
        Arrays.fill(owner, FREE);
    }

    // ───────────────────────────── Section 2 : version naïve ─────────────────────────────

    public boolean isAvailable(int fork) {
        return owner[fork] == FREE;
    }

    /** Naïf : attribue sans vérifier (le philosophe a "déjà demandé si elle est libre"). */
    public boolean naiveAcquire(int fork, int philosopher) {
        pause();               // temps de traitement : élargit la fenêtre entre les 2 appels HTTP
        owner[fork] = philosopher;
        return true;
    }

    /** Naïf : accepte la libération sans vérifier que c'est le propriétaire qui rend. */
    public void naiveRelease(int fork, int philosopher) {
        owner[fork] = FREE;
    }

    // ─────────────────────── Sections 3.1 / 3.2 : les deux d'un coup ───────────────────────

    /**
     * Demande des deux fourchettes a et b par le philosophe.
     * En mode PAIR_LOCKED, toute la séquence vérifier+réserver est une section critique.
     */
    public boolean acquirePair(int philosopher, int a, int b) {
        if (mode == Mode.PAIR_LOCKED) {
            lock.lock();
            try {
                return checkThenReserve(philosopher, a, b);
            } finally {
                lock.unlock();   // toujours dans un finally : on libère même en cas d'exception
            }
        }
        return checkThenReserve(philosopher, a, b); // PAIR_UNSAFE : pas de verrou → course possible
    }

    /** La séquence du sujet : vérifier F_i et F_i+1 → les deux libres ? → réserver les deux / refuser. */
    private boolean checkThenReserve(int philosopher, int a, int b) {
        if (owner[a] == FREE && owner[b] == FREE) {   // 1) vérifier
            pause();                                    //    (un autre thread peut passer ici sans verrou !)
            owner[a] = philosopher;                     // 2) réserver
            owner[b] = philosopher;
            return true;
        }
        return false;                                   // refuser
    }

    public void releasePair(int philosopher, int a, int b) {
        if (mode == Mode.PAIR_LOCKED) {
            lock.lock();
            try {
                releaseIfOwner(philosopher, a);
                releaseIfOwner(philosopher, b);
            } finally {
                lock.unlock();
            }
        } else {
            releaseIfOwner(philosopher, a);
            releaseIfOwner(philosopher, b);
        }
    }

    private void releaseIfOwner(int philosopher, int fork) {
        if (owner[fork] == philosopher) owner[fork] = FREE;
    }

    // ───────────────────────────────────── divers ─────────────────────────────────────

    private void pause() {
        if (raceWindowMs <= 0) return;
        try {
            Thread.sleep(raceWindowMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void reset(Mode newMode) {
        lock.lock();
        try {
            Arrays.fill(owner, FREE);
            this.mode = newMode;
        } finally {
            lock.unlock();
        }
    }

    public int[] owners() {
        return owner.clone();
    }

    public int forkCount() {
        return owner.length;
    }

    public Mode mode() {
        return mode;
    }
}
