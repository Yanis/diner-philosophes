# Rapport technique — Le dîner des philosophes en microservices

*Projet Master Informatique — groupe de 3 étudiants*

---

## Sommaire

1. [Résumé](#1-résumé)
2. [Architecture générale](#2-architecture-générale)
3. [Section 1 — Philosophes gâtés, moniteur et horloges logiques](#3-section-1--philosophes-gâtés-moniteur-et-horloges-logiques)
4. [Section 2 — Superviseur naïf et recensement de ses failles](#4-section-2--superviseur-naïf-et-recensement-de-ses-failles)
5. [Sections 3.1 et 3.2 — Section critique, sans puis avec verrou](#5-sections-31-et-32--section-critique-sans-puis-avec-verrou)
6. [Section 3.3 — Protocole distribué par jetons](#6-section-33--protocole-distribué-par-jetons)
7. [Section 3.4 — Comparaison avec ZooKeeper](#7-section-34--comparaison-avec-zookeeper)
8. [Section 4 — Stratégie de tests](#8-section-4--stratégie-de-tests)
9. [Section 5 — Master–Worker sur un graphe](#9-section-5--masterworker-sur-un-graphe)
10. [Section 6 — Approche DevOps](#10-section-6--approche-devops)
11. [Difficultés rencontrées et solutions](#11-difficultés-rencontrées-et-solutions)
12. [Limites et perspectives](#12-limites-et-perspectives)
13. [Utilisation de l'intelligence artificielle](#13-utilisation-de-lintelligence-artificielle)

---

## 1. Résumé

Nous avons réalisé un système de microservices Spring Boot (Java 21, Spring Boot 3.5) dans lequel N philosophes exécutent la même boucle *penser → avoir faim → manger*. Seule change la **stratégie d'obtention des fourchettes**, que l'on peut basculer en direct pour comparer les sections du sujet sur la même plate-forme.

Mesures relevées sur la démo (5 philosophes, rythme « forte contention » : réflexion 0–60 ms, repas 40–120 ms, 15 s par mode) :

| Mode | Violations d'exclusion mutuelle | Repas par philosophe | Indice de Jain | Attente max |
|---|---|---|---|---|
| Section 2 — superviseur naïf | **161** | 54 / 50 / 57 / 53 / 56 | 0,998 | 0,9 s |
| Section 3.1 — paire sans verrou | **157** | 57 / 67 / 51 / 69 / 61 | 0,989 | 1,6 s |
| Section 3.2 — paire avec verrou | 0 | 33 / 41 / 39 / 37 / 42 | 0,993 | 1,7 s |
| Section 3.3 — jetons distribués | 0 | 62 / 62 / 62 / 62 / 62 | **1,000** | **0,26 s** |
| Section 3.4 — ZooKeeper | 0 | 54 / 59 / 59 / 65 / 54 | 0,995 | 0,5 s |

Le protocole à jetons que nous avons conçu est à la fois **sûr** (aucune violation), **sans interblocage**, **sans famine**, et le plus **équitable** et le plus rapide des solutions correctes. Il transfère en moyenne **2,00 jetons par repas**, soit le minimum possible quand chaque repas demande deux fourchettes.

La suite de **57 tests automatisés** (unitaires, intégration, concurrence, résilience) passe en environ 35 s. Des **tests de mutation** montrent qu'elle détecte bien les erreurs : un jeton dupliqué provoque environ 170 violations détectées, et la suppression de la règle de cession provoque un interblocage détecté.

---

## 2. Architecture générale

### 2.1 Les services

```
                    ┌──────────────────────────────┐
  navigateur ─────▶ │ monitor-service              │  tableau de bord, historique (Lamport),
                    │                              │  détection des violations et interblocages
                    └──────▲───────────────────────┘
          événements HTTP  │  ou Kafka (topic philo-events, section 6)
     ┌──────────────┬──────┴───────┬──────────────┬──────────────┐
┌────┴────┐    ┌────┴────┐    ┌────┴────┐    ┌────┴────┐    ┌────┴────┐
│   P0    │◀──▶│   P1    │◀──▶│   P2    │◀──▶│   P3    │◀──▶│   P4    │   philosopher-service
│(Master) │    │(Worker) │    │(Worker) │    │(Worker) │    │(Worker) │   jetons échangés en HTTP
└────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘
     │  sections 2 à 3.2           │  section 3.4
┌────┴──────────────────┐   ┌──────┴──────┐
│ supervisor-service    │   │  ZooKeeper  │
└───────────────────────┘   └─────────────┘
```

| Module | Contenu principal |
|---|---|
| `common` | `PhilosopherEvent`, `Mode`, `EventType`, `LamportClock`, `ModeChange` |
| `monitor-service` | `MonitorStore` (état, historique, détection), `ControlService` (pilotage), tableau de bord HTML |
| `supervisor-service` | `ForkTable` (état partagé des fourchettes et ses trois variantes), `SupervisorController` |
| `philosopher-service` | `PhilosopherRunner` (boucle), stratégies, `TokenProtocol`, `ZooKeeperForkStrategy`, `MasterService`, `WorkerService` |

### 2.2 Un seul philosophe, six stratégies (patron *Stratégie*)

La boucle (`PhilosopherRunner`) ne connaît que l'interface `ForkStrategy` :

```java
public interface ForkStrategy {
    void acquire(List<Integer> forks) throws InterruptedException; // bloque jusqu'à obtention
    void release(List<Integer> forks);
}
```

| Mode | Classe | Section |
|---|---|---|
| `SPOILED` | `SpoiledStrategy` | 1 |
| `NAIVE` | `NaiveSupervisorStrategy` | 2 |
| `PAIR_UNSAFE`, `PAIR_LOCKED` | `PairSupervisorStrategy` (le verrou est côté superviseur) | 3.1, 3.2 |
| `TOKEN` | `TokenStrategy` → `TokenProtocol` | 3.3 |
| `ZOOKEEPER` | `ZooKeeperForkStrategy` | 3.4 |

Avantage : les comparaisons sont équitables, car tout le reste (boucle, durées, publication des événements, mesures) est strictement identique.

### 2.3 Le cycle d'un philosophe

```
PENSER (durée aléatoire)
  → choisir ses fourchettes, publier HUNGRY
  → strategy.acquire(fourchettes)          ← bloque
  → publier EATING, MANGER (durée aléatoire)
  → publier DONE                           ← AVANT de rendre
  → strategy.release(fourchettes)
```

L'ordre « DONE avant de rendre » est essentiel pour la détection des violations (§3.3).

### 2.4 Changement de mode et « époques »

Le tableau de bord change le mode de tous les services en trois phases (`ControlService.switchMode`) :

1. arrêter tous les philosophes en parallèle et attendre qu'ils soient arrêtés ;
2. remettre à zéro le superviseur et le moniteur ;
3. redémarrer tous les philosophes dans le nouveau mode, avec un nouveau numéro d'**époque**.

Tout message du protocole porte son époque : un message d'une ancienne époque est ignoré (`STALE_EPOCH`), et un message d'une époque future est réessayé plus tard (`FUTURE_EPOCH`). Cela évite qu'un jeton ou une demande d'un ancien run pollue le nouveau.

---

## 3. Section 1 — Philosophes gâtés, moniteur et horloges logiques

### 3.1 Philosophes gâtés

N instances indépendantes, durées aléatoires, aucune ressource partagée. `ForkChooser` renvoie une liste vide de fourchettes et `SpoiledStrategy` ne bloque jamais. Les philosophes peuvent donc manger simultanément.

### 3.2 Horloge logique locale

Chaque philosophe possède une `LamportClock` :

- avant chaque événement local ou envoi : `C := C + 1` ;
- à la réception d'un message estampillé `T` : `C := max(C, T) + 1`.

Propriété : si *a* précède causalement *b*, alors `C(a) < C(b)`. En départageant les égalités par l'identifiant du philosophe, on obtient un **ordre total** compatible avec la causalité.

Chaque événement HUNGRY / EATING / DONE est estampillé. Le moniteur **reconstruit l'historique** en triant par `(lamport, philosopherId)` (`MonitorStore.orderedHistory`).

**Remarque importante, à défendre à l'oral.** En mode `SPOILED`, les philosophes ne communiquent pas : leurs horloges avancent indépendamment, et l'ordre reconstruit n'a de sens qu'entre événements d'un même philosophe. En mode `TOKEN`, les horloges sont synchronisées par les messages du protocole, et l'ordre reconstruit respecte la causalité entre philosophes. On le voit dans la trace : la cession d'un jeton (L = 2648) précède toujours sa réception (L = 2649).

Le moniteur compte aussi les **événements arrivés dans le désordre**, c'est-à-dire un événement reçu avec une estampille inférieure au précédent du même philosophe. C'est la justification pratique du tri logique : l'ordre d'arrivée sur le réseau n'est pas l'ordre réel.

### 3.3 Détection automatique des violations

Quand un EATING arrive, le moniteur vérifie qu'aucun autre philosophe en train de manger n'utilise une des mêmes fourchettes ; sinon il enregistre une violation.

**Pourquoi il n'y a pas de faux positif.** Un philosophe publie DONE *avant* de rendre ses fourchettes, et la publication est *synchrone*. Il attend l'accusé de réception du moniteur (en HTTP) ou du broker Kafka. Si B obtient une fourchette rendue par A, alors le DONE de A était déjà enregistré avant le EATING de B.

### 3.4 Autres détections du tableau de bord

- **Interblocage probable** : tous les philosophes ont faim et personne n'a mangé depuis 4 s.
- **Équité** : nombre de repas, attente moyenne et maximale, **indice de Jain** `(Σxᵢ)² / (n·Σxᵢ²)`. Il vaut 1 si tout le monde a mangé autant, et 1/n si un seul a tout mangé.

---

## 4. Section 2 — Superviseur naïf et recensement de ses failles

### 4.1 Implémentation naïve

Pour chaque fourchette (gauche puis droite), le philosophe fait deux appels HTTP :

```
GET  /forks/{f}/available     → "est-elle libre ?"
POST /forks/{f}/acquire       → "je la prends"
```

Comme demandé, le superviseur n'a **aucun contrôle global de cohérence** : `naiveAcquire` attribue sans vérifier, et `naiveRelease` accepte toute libération. Le philosophe garde sa fourchette gauche pendant qu'il attend la droite.

### 4.2 Jeu de tests recensant les failles (`NaiveSupervisorFlawsTest`)

Ces tests **passent quand la faille est présente** : chacun est une preuve exécutable d'un défaut.

| # | Faille | Test | Ce que le test démontre |
|---|---|---|---|
| 1 | Check-then-act (TOCTOU) | `doubleAttribution` | deux philosophes voient F1 libre, la prennent tous les deux : les deux croient l'avoir |
| 2 | Interblocage | `interblocage` | les 5 prennent leur gauche, puis plus personne n'obtient sa droite |
| 3 | Libération par un autre | `liberationParUnAutre` | P3 rend la fourchette de P0, qui mange encore avec |
| 4 | Aucune cohérence | `aucunControleDeCoherence` | une fourchette non voisine est acceptée, et une prise écrase la précédente |
| 5 | Famine | `famine` | P0 et P2 se relaient : P1 ne voit jamais F1 et F2 libres en même temps (0 repas en 100 tours, même avec verrou) |

### 4.3 Analyse de l'interblocage (conditions de Coffman)

Un interblocage exige quatre conditions simultanées :

1. **exclusion mutuelle** : une fourchette pour un seul philosophe ;
2. **attente en tenant** (*hold and wait*) : on garde la gauche en attendant la droite ;
3. **pas de réquisition** : on ne peut pas reprendre une fourchette à son détenteur ;
4. **attente circulaire** : P0 attend P1, qui attend P2, …, qui attend P0.

La version naïve réunit les quatre. Chaque solution correcte en casse au moins une (§5.3, §6.5, §7.2).

### 4.4 Observation en démo

En forte contention, 161 violations en 15 s. L'interblocage existe mais il est **masqué en direct** par la faille 3. Quand deux philosophes « possèdent » la même fourchette, le premier qui la rend la libère aussi pour l'autre, ce qui défait le cycle. Le test unitaire, lui, isole l'interblocage et le démontre de façon déterministe.

---

## 5. Sections 3.1 et 3.2 — Section critique, sans puis avec verrou

### 5.1 Pourquoi il y a un problème : les threads Tomcat

Le philosophe demande désormais ses **deux** fourchettes en une requête (`POST /forks/pair/acquire`). Tomcat traite chaque requête dans un thread différent (jusqu'à 50 ici). Deux philosophes voisins peuvent donc exécuter simultanément :

```java
if (owner[a] == FREE && owner[b] == FREE) {   // 1) vérifier
    // ← sans verrou, un autre thread peut vérifier ici en même temps
    owner[a] = philosopher;                     // 2) réserver
    owner[b] = philosopher;
    return true;
}
return false;                                   // refuser
```

Le traitement entre « vérifier » et « réserver » est simulé par une pause (`race-window-ms`, 30 ms par défaut). Elle élargit la fenêtre de course pour rendre le bug visible à l'œil ; sans elle, le bug existe mais il est plus rare.

### 5.2 Avec verrou

La séquence *vérifier → réserver* devient une **section critique** protégée par un `ReentrantLock` (équitable, FIFO) :

```java
lock.lock();
try {
    return checkThenReserve(philosopher, a, b);
} finally {
    lock.unlock();   // libéré même en cas d'exception
}
```

### 5.3 Résultats et analyse

| | Sans verrou | Avec verrou |
|---|---|---|
| `PairLockingTest` (5 threads × 20 rondes simultanées) | violations > 0 | 0 violation |
| Démo, 15 s | 157 violations | 0 violation |

**Pas d'interblocage avec verrou.** Le « tout ou rien » supprime l'*attente en tenant* : un philosophe refusé ne garde rien et réessaie après un délai aléatoire. Le délai aléatoire évite que tous réessaient au même instant, comme le backoff d'Ethernet.

**Limites qui restent :**

- **famine possible** : il n'y a pas de file d'attente des demandes (test `famine`) ;
- **goulot d'étranglement** : toutes les demandes sont sérialisées par un seul verrou dans un seul service. L'attente max monte à 1,7 s, contre 0,26 s pour les jetons ;
- **point unique de défaillance** : si le superviseur tombe, plus personne ne mange.

Ces trois limites motivent la section 3.3.

---

## 6. Section 3.3 — Protocole distribué par jetons

### 6.1 Cahier des charges

- Chaque philosophe Pᵢ gère une fourchette Fᵢ ; chaque fourchette a **un jeton unique**, qui circule entre philosophes.
- Aucun superviseur ; les communications sont des messages HTTP.
- Un philosophe peut demander **deux fourchettes quelconques** ; il diffuse une demande horodatée.
- Le protocole doit garantir sûreté, absence d'interblocage, absence de famine, équité, et tolérer délais et retransmissions.

### 6.2 Règle d'attribution des fourchettes

`ForkChooser` propose deux règles, configurables par `FORK_CHOICE` :

- `NEIGHBOURS` (défaut) : Pᵢ demande {Fᵢ, F₍ᵢ₊₁₎ mod N} ;
- `RANDOM` : deux fourchettes distinctes tirées au hasard à chaque repas, sans aucun voisinage.

Le protocole ne fait **aucune hypothèse de voisinage** : il est correct avec les deux règles, ce que vérifie le test `fourchettesQuelconques` (7 philosophes).

### 6.3 Messages

| Message | Contenu | Envoi |
|---|---|---|
| `REQUEST` | demandeur, estampille `ts`, fourchettes, époque | diffusé à tous |
| `RELEASE` | demandeur, `ts` de la demande servie, estampille | diffusé à tous |
| `TOKEN` | fourchette, **génération**, expéditeur, estampille, `ts` de la dernière demande servie par l'expéditeur | point à point |

Réponse à chaque message : `ACCEPTED`, `STALE_EPOCH` ou `FUTURE_EPOCH`.

### 6.4 Les règles du protocole

État initial : Pᵢ détient le jeton de Fᵢ (génération 0).

- **R1 — Demander.** Pour manger avec {a, b}, P incrémente son horloge, crée la demande `(ts, P, {a,b})`, la mémorise et la **diffuse**.
- **R2 — Mémoriser.** Chaque philosophe range les demandes reçues dans une file `pending`, triée par `(ts, identifiant)` : un ordre **total**, identique chez tout le monde.
- **R3 — Céder.** Après tout changement d'état, pour chaque jeton f détenu et **non utilisé** (on ne mange pas avec), on cherche la plus ancienne demande qui contient f. Si ce n'est pas la nôtre, on lui envoie le jeton (génération + 1). En particulier, **un philosophe qui attend cède ses jetons à plus ancien que lui**.
- **R4 — Manger.** P mange dès qu'il détient les jetons de toutes ses fourchettes.
- **R5 — Libérer.** Après le repas, P retire sa demande, diffuse RELEASE, puis applique R3 : ses jetons partent vers les plus anciennes demandes en attente.

Le cœur du code (`TokenProtocol.evaluate`) :

```java
for (Integer f : heldTokens) {
    if (eating && myRequest.forks().contains(f)) continue;          // en cours d'utilisation
    Request oldest = oldestRequestFor(f);
    if (oldest == null || oldest.philosopher() == me) continue;     // personne d'autre / c'est moi
    long generation = heldTokens.remove(f) + 1;                     // retiré AVANT l'envoi
    transport.sendToken(oldest.philosopher(), new TokenMessage(f, generation, ...));
}
```

### 6.5 Correction

**Sûreté (une fourchette n'est jamais utilisée par deux philosophes).**
- Invariant : pour chaque fourchette, il existe exactement un jeton, soit détenu, soit en transit.
- On retire le jeton de `heldTokens` *avant* de l'envoyer.
- Un jeton reçu deux fois (retransmission) porte la même génération et il est ignoré la seconde fois : `generation <= lastGeneration[f]`.
- On ne mange qu'en détenant les jetons de toutes ses fourchettes.

**Absence d'interblocage.** Soit R\* la demande en attente la plus ancienne (au sens de l'ordre total).
- Pour chaque fourchette f de R\*, le détenteur du jeton f soit mange (il finira en temps fini et appliquera R5), soit ne mange pas. Dans ce cas, R\* est la plus ancienne demande qui contient f : il la lui cède (R3).
- Les jetons en transit finissent par arriver, car ils sont réessayés jusqu'à livraison.
- Donc R\* finit par réunir ses jetons et par manger. On a cassé la condition d'*attente circulaire* : la plus ancienne demande n'attend jamais une plus jeune.

**Absence de famine.**
- Après un repas, un philosophe redemande avec une estampille supérieure à toutes celles qu'il a vues : il passe derrière tous ceux qui attendaient.
- Une demande donnée n'a donc qu'un nombre fini de demandes plus anciennes. D'après le point précédent, chacune est servie en temps fini.
- Toute demande devient donc un jour la plus ancienne et elle est servie : l'attente est **bornée**.

**Équité.** L'ordre de service est l'ordre des estampilles, proche du « premier arrivé, premier servi ». Mesures : repas identiques (62/62/62/62/62 en démo, indice de Jain 1,000), et attente maximale la plus faible de toutes les solutions (0,26 s).

### 6.6 Concurrence à l'intérieur d'un philosophe

Les messages arrivent sur plusieurs threads Tomcat en parallèle, pendant que le thread du philosophe attend. Tout l'état du protocole est donc protégé par **un unique `ReentrantLock`** : chaque `onRequest`, `onRelease`, `onToken`, `acquire` et `release` est une section critique. Le thread du philosophe attend sur une `Condition` (`await`), réveillée par `signalAll` après chaque changement.

Les envois réseau sont **asynchrones** (pool de threads dédié). On peut donc envoyer en tenant le verrou sans risque d'interblocage entre philosophes : un philosophe ne bloque jamais en attendant un autre en tenant son verrou.

### 6.7 Délais, pertes et retransmissions

| Situation | Mécanisme |
|---|---|
| REQUEST perdue | le demandeur la **rediffuse** (même `ts`) toutes les `retransmit-ms` (1 s) ; une demande reçue deux fois ne change rien (idempotence) |
| TOKEN non acquitté | réessayé **sans limite**, avec backoff exponentiel (100 ms → 2 s) ; doublons filtrés par génération |
| RELEASE perdu | un détenteur peut envoyer un jeton à un philosophe qui n'en veut plus. Celui-ci le fait suivre (R3) et renvoie son RELEASE à l'expéditeur (rattrapage) |
| RELEASE en retard (jeton arrivé avant) | le jeton transporte la `ts` de la dernière demande servie de l'expéditeur, que le destinataire oublie aussitôt |
| Changement de mode | messages d'une autre époque ignorés ou réessayés |

### 6.8 Analyse des traces d'exécution

Trace réelle (fichier [`trace-jetons.txt`](trace-jetons.txt)), journaux des 5 philosophes fusionnés :

```
19:39:28.448 [P1] [L=2656] RELEASE diffusé (demande 2621)
19:39:28.448 [P1] [L=2657] JETON F1 cédé à P0 (sa demande ts=2641 est la plus ancienne)
19:39:28.448 [P1] [L=2658] JETON F2 cédé à P2 (sa demande ts=2651 est la plus ancienne)
19:39:28.450 [P2] [L=2659] JETON F2 reçu de P1 (génération 166)
19:39:28.453 [P0] [L=2658] JETON F1 reçu de P1 (génération 167)
19:39:28.453 [P0] [L=2659] MANGE avec [0, 1] (jetons : {0=166, 1=167})
19:39:28.470 [P3] [L=2659] RELEASE diffusé (demande 2638)
19:39:28.471 [P3] [L=2660] JETON F3 cédé à P2 (sa demande ts=2651 est la plus ancienne)
19:39:28.472 [P2] [L=2662] MANGE avec [2, 3] (jetons : {2=166, 3=167})
```

Lecture :

- P1 finit de manger et cède **ses deux jetons à deux philosophes différents** : chaque jeton va à la plus ancienne demande qui le concerne. Ce n'est pas un passage de relais en bloc.
- P0 attendait F1 depuis `ts = 2641`. Il le reçoit, possède alors {F0, F1} et mange.
- P2 reçoit F2 de P1, puis F3 de P3, et mange avec ses deux jetons, venus de deux philosophes différents.
- **Causalité** : chaque réception a une estampille strictement supérieure à la cession correspondante (2657 → 2658, 2660 → 2662), comme le garantit Lamport.

**Amélioration trouvée grâce aux traces.** Une première version produisait des allers-retours inutiles :

```
[P2] RELEASE diffusé (demande 49045)
[P2] JETON F2 cédé à P1
[P1] JETON F2 reçu de P2
[P1] JETON F2 cédé à P2 (sa demande ts=49045 est la plus ancienne)   ← P1 n'a pas encore reçu le RELEASE
[P2] JETON F2 reçu de P1
[P2] JETON F2 cédé à P1
```

Le jeton et le RELEASE partent en parallèle, et le jeton arrive parfois avant. Nous avons ajouté au message TOKEN l'estampille de la dernière demande servie par l'expéditeur. Résultat mesuré : de **≈ 3,1 à 2,00 jetons transférés par repas**, le minimum théorique. Le test `jetonAvantRelease` vérifie ce comportement.

### 6.9 Coût en messages et comparaison avec la littérature

Par repas avec N philosophes : (N − 1) REQUEST + (N − 1) RELEASE + au plus 2 TOKEN, soit **2N** messages. Pour N = 5, cela fait 10 messages.

| Algorithme | Principe | Messages par entrée | Différence avec le nôtre |
|---|---|---|---|
| Ricart–Agrawala (1981) | permission de tous, priorité Lamport | 2(N − 1) | une seule ressource ; nous gérons N ressources indépendantes |
| Suzuki–Kasami (1985) | un jeton unique, diffusion des demandes | N | un seul jeton ; nous avons un jeton **par fourchette** |
| Chandy–Misra (1984) | fourchettes « sales / propres », messages entre voisins | O(degré) | suppose un graphe de conflits fixe ; nous acceptons **deux fourchettes quelconques** |

Notre protocole peut se voir comme une généralisation de Suzuki–Kasami à plusieurs jetons, avec l'ordre total de Lamport pour arbitrer entre les ressources. C'est cet ordre global qui empêche l'interblocage quand on a besoin de plusieurs jetons.

### 6.10 Limites

- **Panne définitive d'un détenteur** : son jeton est perdu, et la fourchette correspondante est bloquée. Il faudrait détecter la panne (*heartbeat*), élire un régénérateur et créer un jeton de génération supérieure. Non implémenté. Ce problème n'existe pas avec ZooKeeper (§7).
- **Diffusion à tous** : O(N) messages par demande, ce qui passe mal à l'échelle de milliers de philosophes.
- Les retransmissions supposent des pannes **temporaires** (réseau coupé, lenteur), ce qui est vérifié par les tests de résilience.
- **Blocage en tête de file.** Testé en démo : si P2 ne reçoit plus de messages, toute la table s'arrête en quelques secondes. La demande la plus ancienne attend un jeton de P2, et les demandes plus jeunes qui partagent une fourchette avec elle attendent derrière, de proche en proche. Quand P2 revient, tout repart sans violation (21 → 56 repas chacun en 8 s). C'est le prix de l'ordre strict qui garantit l'équité. Un délai de garde permettrait d'écarter temporairement une demande dont le détenteur ne répond plus.

---

## 7. Section 3.4 — Comparaison avec ZooKeeper

### 7.1 Mise en œuvre

Chaque fourchette f est un verrou distribué **Apache Curator `InterProcessMutex`** sur le chemin `/diner/forks/f`. La recette ZooKeeper du verrou :

1. chaque candidat crée un nœud **éphémère séquentiel** `/diner/forks/f/lock-000000N` ;
2. le plus petit numéro détient le verrou ;
3. chacun surveille (*watch*) uniquement le nœud juste avant lui. On obtient une file FIFO équitable, sans « effet de troupeau » ;
4. si un client meurt, sa session expire et ses nœuds éphémères disparaissent : **le verrou est libéré automatiquement**.

### 7.2 Interblocage

Les verrous sont pris dans l'**ordre croissant des numéros de fourchette** (ordre global sur les ressources). P4, qui veut {F4, F0}, prend F0 puis F4, ce qui casse le cycle (condition d'*attente circulaire*).

### 7.3 Tests

`ZooKeeperForkStrategyTest` utilise un vrai serveur ZooKeeper en mémoire (`curator-test`) :

- 5 clients en concurrence, 10 repas chacun : 0 violation, pas d'interblocage ;
- un client qui « meurt » en tenant F1 : l'autre obtient F1 dès que la session est fermée.

### 7.4 Comparaison

| Critère | Notre protocole à jetons | ZooKeeper (Curator) |
|---|---|---|
| Point central | aucun | un ensemble ZooKeeper (répliqué en production) |
| Sûreté | jeton unique + générations | consensus ZAB, nœuds séquentiels |
| Interblocage | ordre total de Lamport + cession aux plus anciens | ordre global des fourchettes |
| Équité (démo) | Jain 1,000 ; attente max 0,26 s | Jain 0,995 ; attente max 0,5 s |
| Panne d'un philosophe | **jeton perdu** (non géré) | **libération automatique** (session éphémère) |
| Messages | 2N par repas, en pair à pair | quelques allers-retours client ↔ ZooKeeper par verrou |
| Taille du code (commentaires compris) | ≈ 380 lignes, plus une preuve de correction à faire | ≈ 90 lignes |
| Dépendance | aucune | un cluster ZooKeeper à exploiter |
| Ce qu'on apprend | les mécanismes (horloges, jetons, preuves) | l'utilisation d'un outil éprouvé |

**Conclusion.** Notre protocole est plus rapide et plus équitable dans des conditions normales, sans infrastructure supplémentaire. ZooKeeper est nettement plus **robuste aux pannes** de clients et bien plus simple à mettre en œuvre. En production, nous choisirions ZooKeeper (ou etcd), sauf contrainte forte d'absence d'infrastructure centrale.

---

## 8. Section 4 — Stratégie de tests

### 8.1 Vue d'ensemble : 57 tests, tous verts (`./mvnw verify`, ≈ 35 s)

| Catégorie | Classe de test | Nb | Ce qui est vérifié |
|---|---|---|---|
| Unitaires | `LamportClockTest` | 3 | règles de Lamport, sûreté en concurrence |
| Unitaires | `MonitorStoreTest` | 6 | détection des violations, tri par Lamport, désordre, interblocage, indice de Jain |
| Unitaires (failles) | `NaiveSupervisorFlawsTest` | 5 | les 5 failles de la version naïve |
| Concurrence | `PairLockingTest` | 4 | violations sans verrou, aucune avec ; tout ou rien ; propriétaire |
| Intégration | `SupervisorControllerTest` | 2 | API HTTP du superviseur (MockMvc) |
| Unitaires (Mockito) | `TokenProtocolTest` | 14 | diffusion horodatée, cession, priorité, ordre total, doublons, époques, retransmission, rattrapage, jeton avant RELEASE, erreurs |
| Unitaires (Mockito) | `PhilosopherRunnerTest` | 3 | ordre HUNGRY → acquire → EATING → DONE → release ; Lamport croissant ; règle d'attribution |
| Intégration web | `TokenControllerTest` | 2 | désérialisation JSON, injection de panne → 503 |
| Concurrence | `TokenSimulationTest` | 4 (dont 1 répété 3×) | 5 voisins × 40 repas ; 7 philosophes, fourchettes quelconques ; équité (Jain > 0,9) |
| Résilience | `TokenSimulationTest` | 2 | 30 % de messages perdus et délais ; philosophe coupé du réseau 1,5 s |
| Intégration | `TokenHttpIntegrationTest` | 1 | **3 vrais microservices Spring Boot** échangeant les jetons en HTTP |
| Intégration | `ZooKeeperForkStrategyTest` | 2 | concurrence avec un vrai ZooKeeper ; libération à la mort d'un client |
| Intégration | `KafkaEventsIntegrationTest` | 1 | chemin des événements par un **vrai broker Kafka embarqué** |
| Unitaires et résilience | `MasterServiceTest` | 7 | degrés = séquentiel pour 1 à 8 partitions ; exemple à la main ; Worker en panne / lent / tous en panne ; accessibilité = BFS ; panne en cours de calcul |

### 8.2 Comment les tests de concurrence détectent une violation

Chaque fourchette a une « vérité terrain », un `AtomicIntegerArray` : avant de manger, le philosophe y inscrit son numéro par `compareAndSet(-1 → moi)`. Si la case n'était pas libre, un autre philosophe mange avec, et on compte une violation. Si tous les repas se terminent avant le délai, il n'y a eu **ni interblocage ni famine** dans cette exécution.

### 8.3 Le réseau simulé (`InMemoryNetwork`)

Il reproduit le transport HTTP (envoi asynchrone, réessais avec backoff), mais on peut y injecter des **délais aléatoires** (les messages se doublent), des **pertes** et la **coupure d'un philosophe**. Il rend possibles des tests de résilience rapides (quelques secondes) et reproductibles.

### 8.4 Les tests sont-ils capables d'échouer ? Tests de mutation

Nous avons volontairement introduit deux bugs dans `TokenProtocol` :

| Mutation | Effet attendu | Résultat |
|---|---|---|
| le jeton n'est pas retiré avant l'envoi (`get` au lieu de `remove`) | jeton dupliqué | **≈ 170 violations détectées**, les 3 répétitions échouent |
| un philosophe qui attend ne cède jamais ses jetons | interblocage | **délai dépassé détecté**, les 3 répétitions échouent |

Les deux mutations sont détectées : la suite de tests a un vrai pouvoir de détection.

### 8.5 Propriétés vérifiées par les tests ou nécessitant une vérification formelle

| Propriété | Tests | Vérification formelle |
|---|---|---|
| Sûreté (exclusion mutuelle) | vérifiée sur des **milliers** d'exécutions concurrentes, avec pertes et délais, sans échec | nécessaire pour l'affirmer pour **tous** les entrelacements. Invariant à prouver : *pour toute fourchette, nombre de jetons détenus + en transit = 1* |
| Absence d'interblocage | « toutes les exécutions testées terminent » | propriété de vivacité : model checking (TLA+ / TLC) sur petits N, ou preuve (§6.5) |
| Absence de famine | « personne n'a 0 repas, Jain > 0,9 » | vivacité sous hypothèse d'équité faible : preuve ou TLA+ |
| Correction Master–Worker | égalité exacte avec le calcul séquentiel, nombreux graphes | correction du partitionnement : preuve simple (§9.3) |

**Limites de la stratégie.** Un test ne montre que la présence de bugs, jamais leur absence (Dijkstra) ; les ordonnancements explorés dépendent du hasard et de la machine ; le réseau simulé n'est pas le réseau réel ; les pannes testées sont temporaires. Une suite naturelle serait une spécification **TLA+** du protocole, vérifiée par TLC sur 3 philosophes et 3 fourchettes.

---

## 9. Section 5 — Master–Worker sur un graphe

### 9.1 Architecture

```
            ┌─────────────────────────────── Master (P0) ───────────────────────────────┐
            │ 1. génère/charge le graphe  2. partitionne  3. distribue  5. fusionne + vérifie│
            └──────┬─────────────────┬─────────────────┬─────────────────┬──────────────┘
      DegreeTask   │                 │                 │                 │   (HTTP POST, JSON)
            ┌──────▼─────┐    ┌──────▼─────┐    ┌──────▼─────┐    ┌──────▼─────┐
            │ Worker P1  │    │ Worker P2  │    │ Worker P3  │    │ Worker P4  │
            │ 4. calcule │    │ 4. calcule │    │ 4. calcule │    │ 4. calcule │
            └──────┬─────┘    └──────┬─────┘    └──────┬─────┘    └──────┬─────┘
                   └──────── DegreeResult (degrés des nœuds de la partition) ─────────┘
```

Tout philosophe peut être Worker (`/worker/*`). Le philosophe 0 joue le Master (`/master/*`). Les tâches partent en parallèle (threads virtuels Java 21).

### 9.2 Partitionnement et données transmises

**Partition par nœuds, par hachage** : `propriétaire(v) = v mod P`. Chaque nœud appartient à exactement une partition, et le modulo répartit la charge même si les identifiants ne sont pas uniformes par plages.

Le Worker de la partition p reçoit une `DegreeTask(jobId, p, P, arcs)` : **les arcs ayant au moins une extrémité dans p**.

### 9.3 Pas de double comptage

Un arc « coupé » (u ∈ p, v ∈ q, p ≠ q) est envoyé aux deux Workers, mais **chacun ne compte que l'extrémité qui lui appartient** : p compte u, q compte v. Chaque extrémité d'arc est donc comptée exactement une fois. Une boucle (u, u) compte 2, selon la convention usuelle.

À la fusion, le Master **affecte** `deg[v]` (il n'additionne pas), puisque chaque nœud n'a qu'un propriétaire.

Deux vérifications automatiques à chaque calcul : égalité exacte avec le calcul séquentiel (`verified: true`), et le **lemme des poignées de main**, Σ deg = 2|E|.

### 9.4 Worker indisponible ou en retard

- Chaque tâche a un **délai maximal** (`timeoutMs`, 3 s par défaut).
- En cas d'erreur ou de délai dépassé, la tâche est **réassignée** au Worker suivant. Si tous échouent, le Master la calcule lui-même.
- Un **résultat tardif** de l'ancien Worker est ignoré : on garde le premier résultat par partition (`putIfAbsent`).
- **Pourquoi relancer ne fausse rien** : le calcul d'une partition est une **fonction pure** (même entrée, même sortie). Exécuter une tâche deux fois donne deux résultats identiques, et la fusion par affectation rend un doublon inoffensif (idempotence).

Démo mesurée sur 100 000 nœuds et 500 000 arcs :

| Scénario | Trace du Master | Vérifié |
|---|---|---|
| normal | — | oui |
| P2 en panne | « Partition 1 : P2 en panne (ServiceUnavailable) → réassignée » | oui |
| P3 lent (5 s) | « Partition 2 : P3 trop lent (> 3000 ms) → réassignée » | oui |

### 9.5 Accessibilité distribuée (s → t)

C'est un parcours en largeur **synchrone par niveaux** (modèle BSP / Pregel) :

1. **chargement** : le Worker de p reçoit les arcs *sortants* des nœuds de p ;
2. à chaque **ronde**, le Master envoie à chaque Worker la partie de la **frontière** qui lui appartient. Les Workers renvoient les successeurs (en parallèle) ;
3. le Master tient l'ensemble des **visités**, ce qui élimine les doublons, puis construit la frontière suivante ;
4. arrêt dès que t est visité (accessible) ou que la frontière est vide (non accessible). Le chemin est reconstruit grâce aux parents.

Le nombre de rondes est égal à la distance de s à t : le chemin trouvé est un plus court chemin (vérifié par test). Si un Worker meurt pendant une ronde, sa partition est **rechargée sur un autre Worker** et la ronde rejouée. `expand` est une fonction pure, donc le rejeu est sans danger. Démo : 100 000 nœuds, chemin de longueur 32 trouvé en 32 rondes, 56 130 nœuds visités, 170 ms.

### 9.6 Performances (question 5.7)

Mesures sur une machine de 8 cœurs (tous les services sur la même machine), médiane de 3 mesures après échauffement.

**Calcul léger (degré pur) :**

| Nœuds | Arcs | Workers | Distribué | Séquentiel | Accélération |
|---|---|---|---|---|---|
| 10 000 | 50 000 | 1 | 7 ms | 1 ms | × 0,14 |
| 10 000 | 50 000 | 4 | 11 ms | 1 ms | × 0,09 |
| 100 000 | 500 000 | 1 | 66 ms | 18 ms | × 0,27 |
| 100 000 | 500 000 | 4 | 64 ms | 43 ms | × 0,67 |
| 400 000 | 2 000 000 | 1 | 356 ms | 170 ms | × 0,48 |
| 400 000 | 2 000 000 | 4 | 420 ms | 182 ms | × 0,43 |

**Calcul coûteux simulé (5 µs par arc) :**

| Nœuds | Arcs | Workers | Distribué | Séquentiel | Accélération |
|---|---|---|---|---|---|
| 100 000 | 500 000 | 1 | 2 681 ms | 2 597 ms | × 0,97 |
| 100 000 | 500 000 | 2 | 2 010 ms | 2 613 ms | × 1,30 |
| 100 000 | 500 000 | 4 | 1 190 ms | 2 617 ms | × 2,20 |

**Analyse.**

1. **Le degré est trop simple pour être distribué.** Compter les degrés coûte quelques nanosecondes par arc, alors que sérialiser un arc en JSON, l'envoyer et le relire coûte bien plus. Le temps distribué est dominé par la communication : le distribué est plus lent que le séquentiel.
2. **Dès que le calcul par donnée est coûteux, le parallélisme paie** : × 2,2 avec 4 Workers.
3. **Pourquoi × 2,2 et pas × 4 : les arcs coupés.** Avec P partitions par hachage, un arc touche la partition p avec une probabilité 1 − (1 − 1/P)². Chaque Worker parcourt donc cette fraction des arcs :

   | P | Fraction parcourue par Worker | Accélération max théorique | Mesurée |
   |---|---|---|---|
   | 2 | 1 − (1/2)² = 75 % | × 1,33 | × 1,30 |
   | 4 | 1 − (3/4)² ≈ 44 % | × 2,29 | × 2,20 |

   Le modèle explique les mesures presque exactement. C'est l'équivalent de la loi d'**Amdahl** : la part de travail dupliqué et de communication limite l'accélération.
4. **Autres limites** : tous les services partagent ici les mêmes 8 cœurs ; le Master est un point de sérialisation (partitionnement, fusion) ; la vérification séquentielle est comptée à part.

**Améliorations possibles** :
- un **partitionnement par arcs** (chaque arc envoyé à un seul Worker, qui renvoie des degrés partiels que le Master additionne) supprime la duplication ;
- un format binaire plutôt que JSON ;
- charger le graphe une fois chez les Workers puis lancer plusieurs calculs.

---

## 10. Section 6 — Approche DevOps

### 10.1 Conteneurisation (Docker)

Un **Dockerfile unique multi-étapes**, paramétré par `--build-arg MODULE=...` :

- étape *build* : image JDK 21 et Maven. Les dépendances sont téléchargées dans une couche séparée, mise en cache tant que les `pom.xml` ne changent pas ;
- étape *run* : image **JRE** seule (plus légère), utilisateur **non root**, mémoire Java proportionnelle au conteneur (`-XX:MaxRAMPercentage=75`).

### 10.2 Orchestration locale (Docker Compose)

`docker-compose.yml` lance ZooKeeper, Kafka (mode KRaft, sans ZooKeeper), le moniteur, le superviseur, 5 philosophes et Prometheus. Points notables :

- politique `restart: unless-stopped`, contrôles de santé (`healthcheck`) ;
- les philosophes attendent que Kafka soit sain (`depends_on: condition: service_healthy`).

### 10.3 Communication asynchrone (Kafka)

Les événements HUNGRY / EATING / DONE passent par le topic `philo-events` (`EVENTS_TRANSPORT=kafka`) :

- le topic n'a **qu'une partition**, car Kafka ne garantit l'ordre qu'à l'intérieur d'une partition ;
- l'envoi est **synchrone** (`send().get()`), ce qui conserve « DONE de A avant EATING de B » (§3.3) ;
- si Kafka tombe, le philosophe n'est pas bloqué plus de 2 s (`max.block.ms`, 60 s par défaut) : le moniteur est un observateur, sa panne ne doit pas arrêter le dîner.

Le chemin est testé avec un broker Kafka embarqué (`KafkaEventsIntegrationTest`).

### 10.4 Kubernetes

| Ressource | Choix | Raison |
|---|---|---|
| Philosophes | **StatefulSet** de 5 pods + service *headless* | noms stables `philosopher-0…4`, joignables à `philosopher-3.philosopher:8080` ; chaque pod lit son identifiant dans son nom d'hôte |
| Moniteur, superviseur | Deployment + Service | sans état propre à conserver |
| Configuration | ConfigMap | une seule source pour les URL |
| Santé | sondes `readiness` et `liveness` (Spring Boot Actuator) | pas de trafic tant que le service n'est pas prêt ; redémarrage automatique s'il se bloque |
| Ressources | `requests` / `limits` CPU et mémoire | ordonnancement fiable, pas de voisin bruyant |

### 10.5 Chaîne CI/CD (GitHub Actions)

`.github/workflows/ci.yml`, déclenché à chaque *push* ou *pull request* :

1. **test** : compilation et 57 tests ; les rapports sont conservés comme artefacts ;
2. **images** : construction des 3 images, avec cache ; publication sur GitHub Container Registry pour `main` ;
3. **deploy-kind** : création d'un **vrai cluster Kubernetes éphémère** (kind), déploiement des manifests, attente des *rollouts*, puis **test de fumée de bout en bout** : passage en mode TOKEN et vérification de l'absence de violation et que chaque philosophe a mangé.

La reproductibilité vient de la version de Maven figée (`mvnw`), des images Docker et des manifests versionnés dans Git.

### 10.6 Supervision, journalisation, gestion des pannes

- **Supervision** : chaque service expose `/actuator/health` et `/actuator/prometheus`. Métriques métier : `philo_meals_total` (repas) et `philo_wait_seconds` (temps d'attente, histogramme). Prometheus les collecte toutes les 5 s.
- **Journalisation** : format commun avec l'identifiant du philosophe et l'estampille de Lamport dans chaque message du protocole, ce qui permet de fusionner et d'analyser les traces (§6.8).
- **Gestion des pannes** : délais de connexion et de lecture sur tous les appels HTTP ; réessais avec backoff exponentiel ; réassignation des tâches (Master–Worker) ; redémarrage automatique (Compose, sondes Kubernetes) ; injection de pannes intégrée (`/admin/fault`) pour les tester.

---

## 11. Difficultés rencontrées et solutions

| Difficulté | Cause | Solution |
|---|---|---|
| Fausses violations possibles au moniteur | l'ordre d'arrivée des événements n'est pas l'ordre réel | DONE publié **avant** la libération, et de façon synchrone ; une seule partition Kafka |
| Après un changement de mode, des philosophes ne mangeaient plus jamais (`PAIR_LOCKED` : 0 repas) | le superviseur était remis à zéro *avant* l'arrêt des philosophes ; un philosophe encore dans l'ancien mode prenait une fourchette qui restait bloquée | changement de mode en **3 phases** (arrêter tout le monde, remettre à zéro, redémarrer) et numéros d'**époque** |
| Allers-retours inutiles de jetons | le jeton arrivait avant le RELEASE | estampille de la dernière demande servie jointe au jeton : de 3,1 à **2,00 jetons/repas** |
| Verrou ZooKeeper non libéré | Curator exige que le thread qui a pris le verrou le rende ; et un thread interrompu ne peut plus faire d'appel réseau | libération dans le thread du philosophe, en effaçant temporairement le drapeau d'interruption |
| Philosophes figés si Kafka est en panne | `KafkaTemplate.send` bloque jusqu'à 60 s par défaut | `max.block.ms = 2000` |
| Tests d'intégration sur le mauvais port | `SpringApplicationBuilder.properties()` ne fixe que des valeurs par défaut, et `application.yml` passait devant | paramètres passés en arguments de ligne de commande, qui sont prioritaires |
| Failles invisibles en démo | avec des réflexions de 0,5 à 1,5 s, les courses sont rares | bouton « rythme rapide » (forte contention) |

---

## 12. Limites et perspectives

- **Régénération de jeton** après la panne définitive d'un philosophe (détection par *heartbeat* et élection, par exemple de type Bully).
- **Spécification TLA+** du protocole à jetons et vérification par model checking.
- **File d'attente équitable** dans le superviseur verrouillé, pour supprimer la famine de la section 3.2.
- **Partitionnement par arcs** et format binaire pour le Master–Worker.
- Haute disponibilité de ZooKeeper et Kafka (3 nœuds) en production ; tableaux de bord Grafana.

---

## 13. Utilisation de l'intelligence artificielle

*À compléter honnêtement par le groupe, conformément à la section 8.2 du sujet.*

Nous avons utilisé un assistant d'IA (Claude) pour produire une première version du code, des tests et de ce rapport. Ensuite, nous avons :

- relu et fait expliquer chaque classe, en particulier `TokenProtocol`, `ForkTable` et `MasterService` ;
- vérifié chaque affirmation par les tests et par la démo ; les chiffres de ce rapport sont ceux que nous avons mesurés ;
- vérifié que les tests détectent bien les erreurs, en introduisant volontairement des bugs (§8.4) ;
- *(ajoutez ici ce que vous avez modifié, compris ou refait vous-mêmes)*.
