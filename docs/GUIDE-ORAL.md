# Guide de préparation de l'oral

Ce document sert à **comprendre** le projet et à le **défendre**. Lisez-le tous les trois en entier, puis chacun approfondit sa partie. Le sujet (§8.2) dit clairement que vous devez pouvoir « expliquer vos choix, reproduire vos résultats et défendre votre implémentation sans dépendre de l'outil ». Le jury testera exactement ça.

---

## 0. Avant mardi : la checklist

- [ ] Chacun a lancé la démo sur **son** ordinateur (`./scripts/demo-local.sh`) et cliqué sur les 6 modes.
- [ ] Chacun a lancé `./mvnw verify` et vu « BUILD SUCCESS ».
- [ ] Chacun sait expliquer sa partie **sans les slides**.
- [ ] Chacun a lu au moins `TokenProtocol.java` (le cœur du projet), surtout la méthode `evaluate()`.
- [ ] Vous avez fait **un sabotage vous-mêmes** (§6 de ce guide) et vu un test échouer.
- [ ] La section 13 du rapport (utilisation de l'IA) est complétée honnêtement.
- [ ] Le dépôt est poussé sur GitHub, et la CI est verte (onglet *Actions*).
- [ ] Le PC de démo a été testé la veille, avec le réseau de la salle si possible ; le plan B est prêt (§4).

---

## 1. Le projet en 2 minutes (à savoir par cœur, tous les trois)

> Cinq philosophes partagent cinq fourchettes ; chacun en a besoin de deux pour manger. C'est le modèle classique de **ressources partagées** : deux programmes qui veulent la même ressource en même temps.
>
> Chaque philosophe est un **microservice Spring Boot**. Ils ont tous la même boucle, *penser → avoir faim → manger*, et seule change **la façon d'obtenir les fourchettes**. On a implémenté six façons, une par section du sujet, et on peut passer de l'une à l'autre en direct.
>
> Les versions naïves **cassent l'exclusion mutuelle** (deux philosophes avec la même fourchette) : on le mesure, environ 160 violations en 15 s. Le verrou corrige ça, mais il crée un goulot central. Notre **protocole à jetons** n'a aucun centre : il est correct, sans interblocage, sans famine, et c'est le plus équitable. On le compare à **ZooKeeper**, un outil standard.
>
> Puis on réutilise les philosophes comme calculateurs (**Master–Worker** sur un graphe), et on industrialise le tout : **Docker, Kafka, Kubernetes, CI/CD**.

---

## 2. Les concepts, expliqués simplement

| Concept | Explication simple | Où dans le code |
|---|---|---|
| **Microservice** | un petit programme indépendant, avec sa propre API HTTP, qu'on déploie seul | chaque dossier `*-service` |
| **Exclusion mutuelle** | une ressource ne doit être utilisée que par un seul à la fois | vérifiée par `MonitorStore.checkMutualExclusion` |
| **Section critique** | un morceau de code qui touche une ressource partagée et ne doit pas être exécuté par deux threads en même temps | `ForkTable.acquirePair` (avec `lock.lock()`) |
| **Condition de course** (*race condition*) | le résultat dépend de l'ordre d'exécution des threads : deux threads vérifient « libre » avant que l'un écrive « pris » | `ForkTable.checkThenReserve` sans verrou |
| **Interblocage** (*deadlock*) | chacun attend une ressource tenue par un autre, en cercle : plus personne n'avance | test `NaiveSupervisorFlawsTest.interblocage` |
| **Famine** (*starvation*) | le système avance, mais l'un des philosophes n'est jamais servi | test `NaiveSupervisorFlawsTest.famine` |
| **Les 4 conditions de Coffman** | il faut les 4 pour un interblocage : exclusion mutuelle, attente en tenant, pas de réquisition, attente circulaire. Casser une seule suffit | rapport §4.3 |
| **Horloge de Lamport** | un compteur par processus : +1 à chaque événement, et `max(le mien, le reçu) + 1` à chaque réception. Si A cause B, alors horloge(A) < horloge(B) | `LamportClock.java` |
| **Ordre total** | trier par (horloge, identifiant) : deux demandes ne sont jamais à égalité, et tout le monde a le même classement | `TokenProtocol.Request.compareTo` |
| **Jeton** | un objet unique qui donne le droit d'utiliser une fourchette ; qui ne l'a pas ne mange pas | `heldTokens` dans `TokenProtocol` |
| **Génération** | numéro du jeton, +1 à chaque transfert ; sert à repérer un jeton reçu en double | `lastGeneration` |
| **Idempotence** | refaire une opération deux fois donne le même résultat qu'une fois. Ça rend les réessais sans danger | demandes rediffusées, tâches Master rejouées |
| **Backoff exponentiel** | attendre de plus en plus longtemps entre deux réessais (100 ms, 200, 400…) | `HttpPeerTransport.attempt` |
| **Époque** | numéro du « run » ; un message d'un ancien run est ignoré | `checkEpoch` |
| **Nœud éphémère (ZooKeeper)** | un fichier qui disparaît tout seul quand son créateur se déconnecte | recette `InterProcessMutex` |
| **Indice de Jain** | équité de 0 à 1 : 1 = tout le monde a mangé autant | `MonitorStore.jainFairness` |
| **Master–Worker** | un chef découpe le travail, des ouvriers calculent, le chef rassemble | `MasterService`, `WorkerService` |
| **Fonction pure** | même entrée, même sortie, pas d'effet de bord. On peut donc la rejouer sans risque | `WorkerService.computeDegrees` |
| **Loi d'Amdahl** | l'accélération est limitée par la partie qui ne se parallélise pas (ici : la communication et le travail dupliqué) | rapport §9.6 |
| **StatefulSet** | dans Kubernetes, des pods avec des noms stables et numérotés (`philosopher-0`, `philosopher-1`…) | `k8s/30-philosophers.yaml` |
| **CI/CD** | à chaque *push*, un robot compile, teste, construit les images et déploie | `.github/workflows/ci.yml` |

---

## 3. Découpage proposé entre vous trois (≈ 6 min chacun, plus la démo)

### Étudiant A — « Le problème et les solutions centralisées » (sections 1, 2, 3.1, 3.2)

**À présenter :**
1. L'architecture (slide d'architecture) : 4 modules, la boucle commune, le patron Stratégie.
2. Le moniteur : événements HUNGRY / EATING / DONE, **horloge de Lamport**, tri de l'historique, détection des violations.
3. Le superviseur naïf et ses **5 failles**, chacune prouvée par un test.
4. La course entre threads Tomcat, puis le **verrou** (section critique) ; pourquoi le « tout ou rien » supprime l'interblocage, et ce qui reste (famine, goulot, point unique de défaillance).

**Fichiers à connaître :** `PhilosopherRunner.java` (méthode `loop`), `MonitorStore.java`, `ForkTable.java`, `NaiveSupervisorFlawsTest.java`, `PairLockingTest.java`.

**Phrase clé :** « Le DONE est envoyé *avant* de rendre les fourchettes, et on attend l'accusé de réception. C'est pour ça que notre détection de violation n'a pas de faux positif. »

### Étudiant B — « Le protocole distribué » (sections 3.3, 3.4)

**À présenter :**
1. Le cahier des charges : pas de superviseur, un jeton par fourchette, des demandes diffusées et horodatées.
2. Les **5 règles R1 à R5**, en insistant sur **R3** : on cède un jeton inutilisé à la **plus ancienne** demande, même si on attend soi-même.
3. Les preuves en une phrase chacune : sûreté (jeton unique + génération) ; pas d'interblocage (la plus ancienne demande n'attend jamais une plus jeune) ; pas de famine (après avoir mangé, on repasse derrière).
4. La trace réelle (`docs/trace-jetons.txt`) et l'**amélioration trouvée grâce aux traces** : de 3,1 à 2,00 jetons par repas.
5. ZooKeeper : la recette du verrou (nœuds éphémères séquentiels), l'ordre global des fourchettes, le **tableau de comparaison**.

**Fichiers à connaître :** `TokenProtocol.java` (en entier !), `HttpPeerTransport.java`, `ZooKeeperForkStrategy.java`.

**Phrase clé :** « Un philosophe qui attend ne garde jamais un jeton face à une demande plus ancienne que la sienne. Il n'y a donc jamais de cycle d'attente. »

### Étudiant C — « Tests, calcul distribué, industrialisation » (sections 4, 5, 6)

**À présenter :**
1. La stratégie de tests : 57 tests en 5 catégories ; le **réseau simulé** (pertes à 30 %, délais, coupure) ; les **tests de mutation** (on casse le code, les tests le voient).
2. Ce que les tests prouvent ou ne prouvent pas (vérification formelle, TLA+).
3. Le Master–Worker : partition par `v mod P`, **pas de double comptage** (chacun ne compte que *ses* extrémités), réassignation des tâches, résultat tardif ignoré.
4. Le **benchmark** et son explication : pourquoi distribuer le calcul des degrés est plus lent, et pourquoi 4 Workers donnent × 2,2 et pas × 4 (formule 1 − (3/4)²).
5. DevOps : Dockerfile multi-étapes, Kafka (1 partition, envoi synchrone), StatefulSet, sondes, pipeline CI avec un vrai cluster `kind`.

**Fichiers à connaître :** `TokenSimulationTest.java`, `InMemoryNetwork.java`, `MasterService.java`, `Partitioner.java`, `Dockerfile`, `ci.yml`, `k8s/30-philosophers.yaml`.

**Phrase clé :** « Rejouer une tâche ne peut pas fausser le résultat, car le calcul d'une partition est une fonction pure et la fusion fait une affectation, pas une addition. »

---

## 4. Script de démo (≈ 5 min)

**La veille :** `./mvnw -DskipTests package` (pour que les .jar existent).
**15 minutes avant :** `./scripts/demo-local.sh`, ouvrir http://localhost:8080, vérifier que les 5 philosophes apparaissent.

| Temps | Action | Ce qu'on dit |
|---|---|---|
| 0:00 | Mode **Gâtés** | « Aucune ressource partagée : tout le monde mange en même temps. Chaque événement porte une horloge de Lamport (colonne de droite). » |
| 0:30 | **Rythme : rapide**, puis **Superviseur naïf** | « On augmente la contention… le compteur rouge monte : deux philosophes ont mangé avec la même fourchette. C'est la faille check-then-act. » |
| 1:15 | **Paire sans verrou** | « On demande les deux d'un coup. Ça ne suffit pas : deux threads Tomcat vérifient en même temps. » |
| 1:45 | **Paire avec verrou** | « Section critique : 0 violation. Mais regardez l'attente max : plus d'une seconde, et tout passe par un seul service. » |
| 2:30 | **Jetons distribués** | « Plus de superviseur. 0 violation, repas tous égaux, Jain = 1. En bas à gauche : qui a quel jeton, et la file des demandes triée par Lamport. » |
| 3:15 | **ZooKeeper** | « Même garantie avec un outil standard ; avantage : si un philosophe meurt, son verrou est libéré automatiquement. » |
| 3:45 | Master–Worker : **Degrés** | « 100 000 nœuds, 500 000 arcs ; `verified: true`, comparé au calcul séquentiel. » |
| 4:15 | Worker 2 **en panne**, puis **Degrés** | « La trace montre la réassignation : le résultat reste exact. » Puis remettre **normal**. |

**Plan B si la démo plante :**
1. Relancer : `./scripts/stop-local.sh` puis `./scripts/demo-local.sh` (environ 30 s).
2. Sinon, montrer les captures `docs/img/dashboard-naive.jpg` et `docs/img/dashboard-token.jpg`, puis lancer les tests en direct : `./mvnw -pl philosopher-service -am test -Dtest=TokenSimulationTest`. Ça prend 10 s, et c'est très convaincant.

---

## 5. Questions probables du jury, et réponses

### Sur les bases

**« Pourquoi Lamport et pas l'heure de la machine ? »**
Les horloges physiques de machines différentes ne sont pas synchronisées (dérive, NTP imprécis). Lamport garantit que si A a causé B, alors L(A) < L(B), sans aucune synchronisation. Pour départager deux demandes, c'est exactement ce qu'il faut.

**« Votre historique trié par Lamport est-il l'ordre réel ? »**
Il est **compatible avec la causalité** : si un événement a causé l'autre, l'ordre est respecté. Deux événements *concurrents* (sans lien causal) peuvent être dans un ordre arbitraire, mais cohérent pour tout le monde. En mode Gâtés, les philosophes ne communiquent jamais, donc l'ordre n'a de sens que pour un même philosophe.

**« Les horloges vectorielles, ça aurait servi ? »**
Elles permettent de *détecter* que deux événements sont concurrents, ce que Lamport ne permet pas. Pour notre besoin (un ordre total pour arbitrer les demandes), Lamport suffit et coûte moins cher : un entier par message, contre un vecteur de N entiers.

**« Comment le moniteur peut-il être sûr d'une violation ? »**
DONE est envoyé avant la libération et on attend l'accusé ; donc si B a eu la fourchette après A, le DONE de A est déjà enregistré. Avec Kafka : une seule partition (ordre garanti) et envoi synchrone.

### Sur le verrou

**« `synchronized` ou `ReentrantLock` ? »**
Les deux conviendraient. `ReentrantLock(true)` est **équitable** (les threads passent dans l'ordre d'arrivée) et le `finally` rend la libération explicite. Mais attention : il est équitable entre *threads de requêtes*, pas entre *philosophes*, car un philosophe refusé repart et redemande plus tard. D'où la famine possible.

**« Pourquoi le verrou supprime-t-il l'interblocage ? »**
Il ne le supprime pas à lui seul : c'est le **tout ou rien**. On prend les deux fourchettes ou aucune, donc on n'attend jamais en tenant quelque chose (condition de Coffman n°2 cassée). Le verrou, lui, garantit l'atomicité du « vérifier puis réserver ».

**« Et si on a plusieurs instances du superviseur ? »**
Le verrou Java ne protège qu'**une** JVM. Avec deux instances, il faudrait un verrou distribué : c'est exactement ce que fait ZooKeeper (section 3.4). C'est aussi pourquoi le superviseur n'a qu'un replica dans Kubernetes.

### Sur le protocole à jetons (les plus probables)

**« Prouvez qu'il n'y a pas d'interblocage. »**
Prenez la demande la plus ancienne R\*. Pour chacune de ses fourchettes, le détenteur du jeton soit mange (il rendra en temps fini), soit ne mange pas, et alors R\* est la plus ancienne demande pour ce jeton : la règle R3 l'oblige à le céder. Donc R\* obtient tout et mange. Il n'y a jamais d'attente circulaire, puisque la plus ancienne n'attend personne de plus jeune.

**« Prouvez qu'il n'y a pas de famine. »**
Après son repas, un philosophe redemande avec une estampille plus grande que tout ce qu'il a vu : il passe derrière ceux qui attendent. Devant une demande donnée, il n'y a donc qu'un nombre **fini** de demandes plus anciennes, chacune servie en temps fini. Elle finit donc par être la plus ancienne, et elle est servie.

**« Que se passe-t-il si deux philosophes demandent exactement en même temps ? »**
Ils peuvent avoir la même estampille ; on départage par l'identifiant (ordre total). Tout le monde applique la même règle et arrive au même classement, sans se concerter.

**« Et si un message se perd ? »**
- REQUEST : le demandeur rediffuse après 1 s sans succès (idempotent).
- TOKEN : réessayé jusqu'à l'accusé ; un doublon est ignoré grâce à la génération.
- RELEASE : rattrapage, celui qui reçoit un jeton dont il n'a plus besoin renvoie son RELEASE. Montrez le test `pertesEtDelais` : 30 % de pertes, 0 violation.

**« Et si un philosophe meurt avec un jeton ? »**
C'est **la limite** de notre protocole : la fourchette est perdue. Il faudrait détecter la panne et régénérer le jeton (élection). ZooKeeper n'a pas ce problème grâce aux nœuds éphémères : c'est un argument clé de notre comparaison. Ne pas cacher cette limite : le jury appréciera que vous la connaissiez.

**« Pourquoi un philosophe qui attend donne-t-il son jeton ? Il va attendre encore plus ! »**
Oui, ponctuellement. Mais c'est ce qui empêche le cycle d'attente : si chacun gardait ce qu'il a, on retomberait sur l'interblocage de la version naïve. On l'a vérifié par un sabotage : sans cette règle, le test d'interblocage échoue.

**« Pourquoi un seul verrou dans `TokenProtocol` ? »**
Plusieurs threads HTTP reçoivent des messages en même temps que le thread du philosophe attend. Tout l'état (jetons, file, horloge) doit changer de façon atomique. Un seul verrou, c'est simple et sans risque d'interblocage interne. Les envois réseau sont asynchrones, donc on ne bloque jamais un autre philosophe en tenant le verrou.

**« Combien de messages par repas ? »**
(N − 1) REQUEST + (N − 1) RELEASE + 2 jetons en moyenne (mesuré : 2,00), soit 2N. À comparer avec 2(N − 1) pour Ricart–Agrawala et N pour Suzuki–Kasami, qui ne gèrent qu'une seule ressource.

**« Pourquoi pas Chandy–Misra ? »**
Chandy–Misra (fourchettes « sales » et « propres ») suppose que chaque fourchette est partagée par deux voisins fixes. Le sujet demande « deux fourchettes quelconques, sans contrainte de voisinage » : notre protocole le permet (mode `FORK_CHOICE=RANDOM`, testé).

### Sur ZooKeeper

**« Comment ZooKeeper garantit-il qu'un seul client a le verrou ? »**
Chaque client crée un nœud séquentiel ; ZooKeeper (consensus ZAB) attribue des numéros uniques et totalement ordonnés. Le plus petit numéro a le verrou, et chacun surveille seulement son prédécesseur.

**« Comment évitez-vous l'interblocage avec ZooKeeper ? »**
On prend les verrous dans l'ordre croissant des numéros de fourchette (ordre global des ressources), ce qui casse l'attente circulaire.

**« Lequel choisiriez-vous en production ? »**
ZooKeeper (ou etcd) : il est robuste aux pannes de clients, éprouvé, avec très peu de code. Notre protocole est plus rapide et plus équitable sans infrastructure, mais il ne gère pas la perte d'un jeton.

### Sur les tests

**« Vos tests prouvent-ils que c'est correct ? »**
Non : un test montre la présence de bugs, jamais leur absence. Ils explorent des milliers d'entrelacements, avec pertes et délais, sans trouver de violation, et nous avons vérifié qu'ils détectent les bugs volontaires. Pour une preuve, il faudrait une spécification TLA+ et du model checking, ou la preuve manuelle du rapport (§6.5).

**« Pourquoi un réseau simulé plutôt que de vrais services ? »**
Nous faisons les deux. Le réseau simulé permet d'injecter pertes et délais de façon contrôlée et rapide. Le test `TokenHttpIntegrationTest` lance 3 vrais microservices HTTP.

**« C'est quoi Mockito, ici ? »**
On remplace le réseau (`PeerTransport`) par un faux objet qui enregistre les appels. On vérifie alors *exactement* quels messages le protocole envoie dans chaque situation (par exemple : jamais de jeton cédé pendant un repas).

### Sur le Master–Worker

**« Comment évitez-vous le double comptage ? »**
Un arc entre deux partitions est envoyé aux deux Workers, mais chacun ne compte que l'extrémité qui lui appartient (`owner(v) == maPartition`). Vérification : la somme des degrés vaut toujours 2|E|, et le résultat est égal au calcul séquentiel.

**« Un Worker renvoie son résultat après le délai : que se passe-t-il ? »**
La tâche a déjà été réassignée ; on garde le premier résultat reçu (`putIfAbsent`) et on ignore l'autre. Comme le calcul est une fonction pure, les deux résultats sont de toute façon identiques.

**« Pourquoi c'est plus lent que le séquentiel ? »**
Le calcul est trivial (une addition par arc), alors qu'envoyer un arc en JSON coûte beaucoup plus. Quand on simule un calcul coûteux, 4 Workers donnent × 2,2. Pas × 4, parce que chaque Worker parcourt 44 % des arcs (formule 1 − (3/4)²), à cause des arcs coupés.

**« Comment paralléliser l'accessibilité ? »**
BFS par niveaux : à chaque ronde, chaque Worker étend la partie de la frontière qui lui appartient, et le Master fusionne et filtre les déjà-visités. C'est le modèle de Pregel (Google).

### Sur le DevOps

**« Pourquoi un StatefulSet pour les philosophes ? »**
Ils ont besoin d'une identité stable (P0 à P4) et de s'appeler par nom. Le StatefulSet donne `philosopher-0`, `philosopher-1`… et le service *headless* donne une adresse DNS par pod.

**« Pourquoi une seule partition Kafka ? »**
Kafka garantit l'ordre seulement à l'intérieur d'une partition. On a besoin que DONE(A) soit lu avant EATING(B). Le prix : pas de parallélisme de consommation, ce qui n'est pas grave pour un moniteur.

**« Que fait la CI ? »**
À chaque *push* : 57 tests, construction des 3 images, puis déploiement dans un vrai cluster Kubernetes éphémère (`kind`) et test de bout en bout (mode jetons, 0 violation).

---

## 6. Exercices pour vraiment comprendre (à faire avant mardi)

1. **Sabotage n°1.** Dans `TokenProtocol.evaluate()`, remplacez `heldTokens.remove(f)` par `heldTokens.get(f)`, puis lancez :
   ```bash
   ./mvnw -q -pl philosopher-service -am test -Dtest=TokenSimulationTest#voisinsSansPanne
   ```
   Le test échoue avec environ 170 violations. Expliquez pourquoi, puis remettez le code d'origine.
2. **Sabotage n°2.** Dans `NaiveSupervisorFlawsTest.doubleAttribution`, supprimez le `bothChecked.await()`. Le test devient-il fiable ? Pourquoi ?
3. **Trace.** Dans `docs/trace-jetons.txt`, suivez le jeton F2 : qui le donne à qui, et pourquoi (quelle demande était la plus ancienne) ?
4. **Calcul.** Avec 8 partitions, quelle accélération maximale prévoit la formule 1 − (1 − 1/P)² ? (Réponse : 1 / (1 − (7/8)²) ≈ 4,27.)
5. **Démo.** Passez en mode Jetons (rythme rapide), puis mettez le Worker 2 « en panne » avec le panneau Master–Worker : P2 ne reçoit plus aucun message. Observez : en quelques secondes, **toute la table** s'arrête, pas seulement ses voisins P1 et P3. Remettez « normal » : tout repart, sans aucune violation. Expliquez pourquoi tout le monde se bloque. (Indice : la demande la plus ancienne attend un jeton de P2 ; les demandes plus jeunes qui partagent une fourchette avec elle attendent derrière, et ainsi de suite. C'est un blocage « en tête de file », le prix de l'équité stricte.)

---

## 7. Ce qu'il ne faut PAS dire

- « Nos tests prouvent que c'est correct. » → Dites : « ils n'ont trouvé aucune violation en des milliers d'exécutions, et ils détectent les bugs qu'on a introduits volontairement ».
- « Le verrou résout tout. » → Il reste la famine, le goulot et le point unique de défaillance.
- « Notre protocole est meilleur que ZooKeeper. » → Il est plus rapide et plus équitable ici, mais moins robuste aux pannes.
- Prétendre ne pas avoir utilisé l'IA. Le sujet l'autorise ; ce qui compte, c'est de comprendre et de le dire honnêtement.
