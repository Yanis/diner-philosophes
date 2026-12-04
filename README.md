# Le dîner des philosophes en microservices

Projet Master Informatique — du comportement naïf à l'exclusion mutuelle distribuée, puis Master–Worker et DevOps.

Chaque philosophe est un **microservice Spring Boot**. Une seule boucle (penser → avoir faim → manger) et **six façons** d'obtenir les fourchettes, une par section du sujet, que l'on bascule en direct depuis un tableau de bord.

| Mode | Section | Principe | Résultat (5 philosophes, forte contention, 15 s) |
|---|---|---|---|
| `SPOILED` | 1 | rien de partagé | référence |
| `NAIVE` | 2 | superviseur, une fourchette à la fois | **161 violations**, interblocage possible |
| `PAIR_UNSAFE` | 3.1 | les deux d'un coup, sans verrou | **157 violations** |
| `PAIR_LOCKED` | 3.2 | les deux d'un coup, section critique verrouillée | 0 violation, attente max 1,7 s |
| `TOKEN` | 3.3 | jetons distribués + priorité de Lamport, sans superviseur | 0 violation, équité 1,000, attente max 0,26 s |
| `ZOOKEEPER` | 3.4 | verrous distribués Apache Curator | 0 violation, équité 0,995, attente max 0,5 s |

## Architecture

```
                    ┌──────────────────────────────┐
  navigateur ─────▶ │ monitor-service  :8080       │  tableau de bord, historique (Lamport),
                    │                              │  détection violations / interblocage
                    └──────▲───────────────────────┘
          événements HTTP  │  ou Kafka (topic philo-events)
     ┌──────────────┬──────┴───────┬──────────────┬──────────────┐
┌────┴────┐    ┌────┴────┐    ┌────┴────┐    ┌────┴────┐    ┌────┴────┐
│   P0    │◀──▶│   P1    │◀──▶│   P2    │◀──▶│   P3    │◀──▶│   P4    │   philosopher-service ×5
│(Master) │    │(Worker) │    │(Worker) │    │(Worker) │    │(Worker) │   jetons échangés en HTTP
└────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘
     │ sections 2-3.2              │ section 3.4
┌────┴──────────────────┐   ┌──────┴──────┐
│ supervisor-service    │   │  ZooKeeper  │
│ :8081                 │   │  :2181      │
└───────────────────────┘   └─────────────┘
```

| Module | Rôle |
|---|---|
| `common` | objets partagés : événements, modes, **horloge de Lamport** |
| `monitor-service` | reçoit les événements, reconstruit l'historique, détecte les violations, pilote la démo |
| `supervisor-service` | gestion centralisée des fourchettes (versions naïve, sans verrou, avec verrou) |
| `philosopher-service` | le philosophe ; protocole à jetons ; client ZooKeeper ; Master et Worker (graphe) |

## Lancer la démo

### Option A — sans Docker (le plus simple, Java 21+ suffit)

```bash
./scripts/demo-local.sh
```

Ouvrir http://localhost:8080. Arrêt :

```bash
./scripts/stop-local.sh
```

Lance 7 processus Java : moniteur (avec un ZooKeeper embarqué), superviseur et 5 philosophes (ports 9000 à 9004). Journaux dans `logs/`.

### Option B — Docker Compose (avec Kafka, ZooKeeper, Prometheus)

```bash
docker compose up --build
```

- Tableau de bord : http://localhost:8080
- Prometheus : http://localhost:9090 (essayer la requête `philo_meals_total`)

### Option C — Kubernetes

```bash
for m in monitor-service supervisor-service philosopher-service; do docker build --build-arg MODULE=$m -t diner/$m:latest .; done
```

```bash
kubectl apply -f k8s/00-namespace.yaml && kubectl apply -f k8s/
```

Le moniteur est exposé sur le NodePort 30080. Avec `kind`, charger d'abord les images : `kind load docker-image diner/<module>:latest`.

## Scénario de démo conseillé

1. **Gâtés** : tout le monde mange en même temps, aucune contrainte.
2. Cliquer **Rythme : rapide**, puis **Superviseur naïf** : le compteur de violations monte (deux philosophes avec la même fourchette).
3. **Paire sans verrou** : toujours des violations (course entre threads Tomcat).
4. **Paire avec verrou** : 0 violation, mais attente longue et superviseur central.
5. **Jetons distribués** : 0 violation, repas parfaitement égaux, file des demandes visible.
6. **ZooKeeper** : 0 violation avec un outil standard.
7. Panneau Master–Worker : *Degrés*, puis mettre le Worker 2 **en panne** et relancer : la tâche est réassignée, le résultat reste vérifié.

## Tests

```bash
./mvnw verify
```

57 tests (environ 35 s) : unitaires (JUnit 5, Mockito), intégration Spring Boot (3 vrais microservices HTTP, Kafka embarqué, ZooKeeper embarqué), concurrence et résilience (réseau simulé avec délais, pertes à 30 %, philosophe coupé du réseau). Détail dans [docs/RAPPORT.md](docs/RAPPORT.md#7-section-4--stratégie-de-tests).

## API principales

| Service | Route | Rôle |
|---|---|---|
| moniteur | `POST /api/events` | réception d'un événement HUNGRY / EATING / DONE |
| moniteur | `GET /api/state`, `GET /api/history` | état et historique trié par Lamport |
| moniteur | `POST /api/mode?mode=TOKEN` | change le mode de tous les services |
| superviseur | `GET /forks/{f}/available`, `POST /forks/{f}/acquire` | section 2 |
| superviseur | `POST /forks/pair/acquire?philo=&a=&b=` | sections 3.1 / 3.2 |
| philosophe | `POST /token/request`, `/token/release`, `/token/token` | protocole à jetons |
| philosophe | `POST /master/degree`, `/master/reach`, `/master/benchmark` | Master (section 5) |
| philosophe | `POST /worker/degree`, `/worker/reach/*` | Worker (section 5) |
| philosophe | `POST /admin/fault?down=true` | injection de pannes |
| tous | `GET /actuator/health`, `/actuator/prometheus` | supervision |

## Documentation

- [docs/RAPPORT.md](docs/RAPPORT.md) — rapport technique
- [docs/GUIDE-ORAL.md](docs/GUIDE-ORAL.md) — guide de préparation de la soutenance
- [docs/trace-jetons.txt](docs/trace-jetons.txt) — trace d'exécution réelle du protocole à jetons
