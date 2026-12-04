package fr.master.philo.philosopher.token;

import fr.master.philo.common.LamportClock;
import fr.master.philo.philosopher.token.Messages.Ack;
import fr.master.philo.philosopher.token.Messages.ReleaseMessage;
import fr.master.philo.philosopher.token.Messages.RequestMessage;
import fr.master.philo.philosopher.token.Messages.TokenMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * ═══════════════════════════════════════════════════════════════════════════════════════════
 *  Section 3.3 — Protocole distribué d'exclusion mutuelle par JETONS, avec PRIORITÉ DE LAMPORT
 * ═══════════════════════════════════════════════════════════════════════════════════════════
 *
 * IDÉE EN UNE PHRASE : chaque fourchette a un jeton unique ; une demande est diffusée à tous
 * avec une estampille de Lamport ; quiconque détient un jeton inutilisé le donne à la PLUS
 * ANCIENNE demande qui en a besoin.
 *
 * ÉTAT INITIAL : le philosophe P_i détient le jeton de la fourchette F_i (génération 0).
 *
 * RÈGLES :
 *  R1 (demander)   Pour manger avec {a,b}, P incrémente son horloge, crée la demande
 *                  (ts, P, {a,b}), la mémorise et la DIFFUSE à tous.
 *  R2 (mémoriser)  À la réception d'une demande, chacun la range dans sa file "pending".
 *                  Les demandes sont ordonnées par (ts, identifiant) : ordre TOTAL.
 *  R3 (céder)      Après chaque changement d'état, pour chaque jeton f détenu et NON UTILISÉ
 *                  (on ne mange pas avec), on cherche la plus ancienne demande qui contient f.
 *                  Si elle n'est pas la nôtre, on lui envoie le jeton (génération + 1).
 *                  ⇒ un philosophe qui attend CÈDE ses jetons à plus ancien que lui.
 *  R4 (manger)     P mange dès qu'il détient les jetons de toutes ses fourchettes.
 *  R5 (libérer)    Après le repas, P retire sa demande et diffuse RELEASE, puis applique R3 :
 *                  ses jetons partent vers les plus anciennes demandes en attente.
 *
 * POURQUOI C'EST CORRECT :
 *  • Sûreté (exclusion mutuelle) : un seul jeton par fourchette ; on l'enlève de "held" AVANT
 *    de l'envoyer ; un doublon (même génération) est ignoré. On ne mange qu'avec les jetons.
 *  • Pas d'interblocage : l'interblocage exige une attente circulaire où chacun garde une
 *    ressource en attendant. Ici, la demande la plus ancienne R* n'attend jamais une plus
 *    jeune : tout détenteur d'un jeton dont R* a besoin, s'il ne mange pas, le lui cède (R3).
 *    S'il mange, il finit en temps fini (R5). Donc R* finit toujours par manger.
 *  • Pas de famine / équité : après son repas, un philosophe redemande avec une estampille
 *    plus grande que toutes celles qu'il a vues ; il passe donc DERRIÈRE ceux qui attendaient.
 *    Toute demande devient un jour la plus ancienne, donc est servie (attente bornée).
 *  • Concurrence : plusieurs threads HTTP appellent les on*() en même temps : tout l'état est
 *    protégé par un unique ReentrantLock (section critique) ; l'envoi réseau est asynchrone.
 *
 * TOLÉRANCE AUX PANNES DE MESSAGES :
 *  • REQUEST perdue → le demandeur rediffuse sa demande (même ts) toutes les retransmitMs.
 *    Recevoir deux fois la même demande ne change rien (idempotent).
 *  • TOKEN → l'envoi est réessayé jusqu'à l'accusé de réception ; doublon détecté par génération.
 *  • RELEASE perdu → un détenteur peut envoyer un jeton à quelqu'un qui n'en veut plus :
 *    celui-ci le fait suivre (R3) et lui renvoie son RELEASE (rattrapage).
 *  • RELEASE EN RETARD (le jeton arrive avant lui) : chaque jeton transporte aussi l'estampille
 *    de la dernière demande servie de l'expéditeur → le destinataire ne la croit plus en attente.
 *    (Amélioration ajoutée après analyse des traces : elle supprime des allers-retours inutiles.)
 *  • Époque : après un changement de mode, les messages de l'ancienne époque sont ignorés.
 *
 * LIMITE CONNUE : si un philosophe meurt DÉFINITIVEMENT avec un jeton, ce jeton est perdu
 * (il faudrait un protocole de régénération par élection). ZooKeeper (section 3.4) n'a pas
 * ce problème grâce aux nœuds éphémères : c'est un point clé de la comparaison.
 */
public class TokenProtocol {

    private static final Logger log = LoggerFactory.getLogger(TokenProtocol.class);

    /** Une demande : ordonnée par (estampille, identifiant) → ordre total entre toutes les demandes. */
    public record Request(int philosopher, long ts, List<Integer> forks) implements Comparable<Request> {
        @Override
        public int compareTo(Request o) {
            int c = Long.compare(ts, o.ts);
            return c != 0 ? c : Integer.compare(philosopher, o.philosopher);
        }
    }

    private final int me;
    private final int forkCount;
    private final LamportClock clock;
    private final PeerTransport transport;
    private final long retransmitMs;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stateChanged = lock.newCondition();

    // ─── état protégé par "lock" ───
    private long epoch;
    private final Map<Integer, Long> heldTokens = new TreeMap<>();      // fourchette → génération
    private final Map<Integer, Long> lastGeneration = new HashMap<>();  // pour ignorer les doublons
    private final Map<Integer, Request> pending = new HashMap<>();      // philosophe → sa demande
    private final Map<Integer, Long> completedTs = new HashMap<>();     // philosophe → ts de sa dernière demande servie
    private Request myRequest;
    private boolean eating;

    // ─── statistiques (pour les traces et le tableau de bord) ───
    private long tokensSent, tokensReceived, requestsReceived, retransmissions, duplicates, staleMessages;

    public TokenProtocol(int me, int forkCount, LamportClock clock, PeerTransport transport, long retransmitMs) {
        this.me = me;
        this.forkCount = forkCount;
        this.clock = clock;
        this.transport = transport;
        this.retransmitMs = retransmitMs;
        reset(0);
    }

    /** (Re)démarre le protocole pour une nouvelle époque : je détiens seulement mon jeton F_me. */
    public void reset(long newEpoch) {
        lock.lock();
        try {
            epoch = newEpoch;
            heldTokens.clear();
            lastGeneration.clear();
            pending.clear();
            completedTs.clear();
            myRequest = null;
            eating = false;
            if (me < forkCount) {
                heldTokens.put(me, 0L);
                lastGeneration.put(me, 0L);
            }
            tokensSent = tokensReceived = requestsReceived = retransmissions = duplicates = staleMessages = 0;
            stateChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // ═════════════════════════════ côté philosophe (son propre thread) ═════════════════════════════

    /** R1 + R4 : demande les fourchettes et bloque jusqu'à détenir tous les jetons. */
    public void acquire(List<Integer> forks) throws InterruptedException {
        List<Integer> wanted = forks.stream().distinct().sorted().toList();
        for (int f : wanted) {
            if (f < 0 || f >= forkCount) throw new IllegalArgumentException("Fourchette inconnue : " + f);
        }
        lock.lock();
        try {
            Request req = new Request(me, clock.tick(), wanted);
            long myEpoch = epoch;
            myRequest = req;
            pending.put(me, req);
            log.info("[L={}] REQUEST diffusée pour {} ", req.ts(), wanted);
            transport.broadcastRequest(new RequestMessage(me, req.ts(), wanted, myEpoch));
            evaluate();

            while (!holdsAll(wanted)) {
                boolean signalled;
                try {
                    signalled = stateChanged.await(retransmitMs, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    cancelLocked();
                    throw e;
                }
                if (epoch != myEpoch || myRequest != req) {
                    throw new InterruptedException("Protocole réinitialisé (changement de mode)");
                }
                if (!signalled && !holdsAll(wanted)) {
                    // Délai dépassé : notre demande a peut-être été perdue → on la rediffuse (même ts).
                    retransmissions++;
                    log.info("[L={}] délai dépassé, REQUEST rediffusée (jetons détenus : {})", req.ts(), heldTokens.keySet());
                    transport.broadcastRequest(new RequestMessage(me, req.ts(), wanted, myEpoch));
                }
            }
            eating = true;
            log.info("[L={}] MANGE avec {} (jetons : {})", clock.tick(), wanted, heldTokens);
        } finally {
            lock.unlock();
        }
    }

    /** R5 : fin du repas. */
    public void release() {
        lock.lock();
        try {
            if (myRequest == null) return;
            long ts = myRequest.ts();
            eating = false;
            myRequest = null;
            pending.remove(me);
            completedTs.put(me, ts);
            long l = clock.tick();
            log.info("[L={}] RELEASE diffusé (demande {})", l, ts);
            transport.broadcastRelease(new ReleaseMessage(me, ts, l, epoch));
            evaluate();   // R3 : les jetons partent vers les plus anciennes demandes
        } finally {
            lock.unlock();
        }
    }

    /** Annule une demande en cours (interruption). */
    private void cancelLocked() {
        if (myRequest == null) return;
        eating = false;
        completedTs.put(me, myRequest.ts());
        transport.broadcastRelease(new ReleaseMessage(me, myRequest.ts(), clock.tick(), epoch));
        pending.remove(me);
        myRequest = null;
        evaluate();
    }

    // ═════════════════════════ côté réseau (threads HTTP, en concurrence) ═════════════════════════

    /** R2 : réception d'une demande. */
    public Ack onRequest(RequestMessage m) {
        lock.lock();
        try {
            Ack epochCheck = checkEpoch(m.epoch());
            if (epochCheck != null) return epochCheck;
            clock.onReceive(m.ts());
            requestsReceived++;
            Long done = completedTs.get(m.from());
            if (done != null && m.ts() <= done) {
                return Ack.ACCEPTED;          // vieille demande déjà servie (arrivée en retard)
            }
            Request existing = pending.get(m.from());
            if (existing == null || existing.ts() < m.ts()) {
                pending.put(m.from(), new Request(m.from(), m.ts(), List.copyOf(m.forks())));
            }
            evaluate();
            return Ack.ACCEPTED;
        } finally {
            lock.unlock();
        }
    }

    /** Réception d'une libération : la demande est retirée de la file. */
    public Ack onRelease(ReleaseMessage m) {
        lock.lock();
        try {
            Ack epochCheck = checkEpoch(m.epoch());
            if (epochCheck != null) return epochCheck;
            clock.onReceive(m.lamport());
            forgetServedRequest(m.from(), m.requestTs());
            evaluate();
            return Ack.ACCEPTED;
        } finally {
            lock.unlock();
        }
    }

    /** Réception d'un jeton. */
    public Ack onToken(TokenMessage m) {
        lock.lock();
        try {
            Ack epochCheck = checkEpoch(m.epoch());
            if (epochCheck != null) return epochCheck;
            clock.onReceive(m.lamport());
            Long last = lastGeneration.get(m.fork());
            if (last != null && m.generation() <= last) {
                duplicates++;                 // retransmission d'un jeton déjà reçu : on l'ignore
                return Ack.ACCEPTED;
            }
            if (m.senderDoneTs() > 0) forgetServedRequest(m.from(), m.senderDoneTs());   // info jointe au jeton
            lastGeneration.put(m.fork(), m.generation());
            heldTokens.put(m.fork(), m.generation());
            tokensReceived++;
            log.info("[L={}] JETON F{} reçu de P{} (génération {})", clock.get(), m.fork(), m.from(), m.generation());

            boolean iNeedIt = myRequest != null && myRequest.forks().contains(m.fork());
            Long myLastDone = completedTs.get(me);
            if (!iNeedIt && myLastDone != null) {
                // L'expéditeur croit encore que j'attends : il a sûrement raté mon RELEASE → rattrapage.
                transport.sendRelease(m.from(), new ReleaseMessage(me, myLastDone, clock.tick(), epoch));
            }
            evaluate();
            return Ack.ACCEPTED;
        } finally {
            lock.unlock();
        }
    }

    /** La demande {ts} de {philosopher} a été servie : on l'oublie (ainsi que toute demande plus ancienne). */
    private void forgetServedRequest(int philosopher, long ts) {
        completedTs.merge(philosopher, ts, Math::max);
        Request r = pending.get(philosopher);
        if (r != null && r.ts() <= ts) pending.remove(philosopher);
    }

    // ═══════════════════════════════════════ cœur : règle R3 ═══════════════════════════════════════

    /** R3 : pour chaque jeton détenu et non utilisé, le céder à la plus ancienne demande qui en a besoin. */
    private void evaluate() {
        for (Integer f : new ArrayList<>(heldTokens.keySet())) {
            if (eating && myRequest != null && myRequest.forks().contains(f)) continue; // en cours d'utilisation
            Request oldest = oldestRequestFor(f);
            if (oldest == null || oldest.philosopher() == me) continue;                // personne d'autre / c'est moi
            long generation = heldTokens.remove(f) + 1;   // retiré AVANT l'envoi : jamais deux détenteurs
            lastGeneration.put(f, generation);
            tokensSent++;
            long l = clock.tick();
            log.info("[L={}] JETON F{} cédé à P{} (sa demande ts={} est la plus ancienne)", l, f, oldest.philosopher(), oldest.ts());
            transport.sendToken(oldest.philosopher(), new TokenMessage(f, generation, me, l, epoch, completedTs.getOrDefault(me, 0L)));
        }
        stateChanged.signalAll();
    }

    private Request oldestRequestFor(int fork) {
        Request best = null;
        for (Request r : pending.values()) {
            if (r.forks().contains(fork) && (best == null || r.compareTo(best) < 0)) best = r;
        }
        return best;
    }

    private boolean holdsAll(List<Integer> forks) {
        return heldTokens.keySet().containsAll(forks);
    }

    private Ack checkEpoch(long msgEpoch) {
        if (msgEpoch < epoch) {
            staleMessages++;
            return Ack.STALE_EPOCH;
        }
        if (msgEpoch > epoch) return Ack.FUTURE_EPOCH;
        return null;
    }

    // ═══════════════════════════════════════ observation ═══════════════════════════════════════

    public long epoch() {
        lock.lock();
        try {
            return epoch;
        } finally {
            lock.unlock();
        }
    }

    public Set<Integer> heldTokens() {
        lock.lock();
        try {
            return new TreeSet<>(heldTokens.keySet());
        } finally {
            lock.unlock();
        }
    }

    public boolean isEating() {
        lock.lock();
        try {
            return eating;
        } finally {
            lock.unlock();
        }
    }

    public List<Request> queue() {
        lock.lock();
        try {
            List<Request> q = new ArrayList<>(pending.values());
            Collections.sort(q);
            return q;
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Object> status() {
        lock.lock();
        try {
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("epoch", epoch);
            s.put("lamport", clock.get());
            s.put("heldTokens", new TreeSet<>(heldTokens.keySet()));
            s.put("eating", eating);
            s.put("myRequest", myRequest);
            s.put("queue", queue());
            s.put("tokensSent", tokensSent);
            s.put("tokensReceived", tokensReceived);
            s.put("requestsReceived", requestsReceived);
            s.put("retransmissions", retransmissions);
            s.put("duplicatesIgnored", duplicates);
            s.put("staleMessages", staleMessages);
            return s;
        } finally {
            lock.unlock();
        }
    }
}
