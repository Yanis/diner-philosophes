#!/usr/bin/env bash
# Lance toute la démo en local, SANS Docker : moniteur (+ ZooKeeper embarqué), superviseur, N philosophes.
# Usage : ./scripts/demo-local.sh [N]        (N = nombre de philosophes, 5 par défaut)
# Arrêt : ./scripts/stop-local.sh
set -euo pipefail
cd "$(dirname "$0")/.."
N=${1:-5}
mkdir -p logs

if [ ! -f philosopher-service/target/philosopher-service-1.0.0.jar ]; then
  echo "Compilation (première fois, ~1 min)…"
  ./mvnw -q -DskipTests package
fi

echo "Moniteur + ZooKeeper embarqué sur http://localhost:8080"
PHILO_COUNT=$N EMBEDDED_ZK=true nohup java -jar monitor-service/target/monitor-service-1.0.0.jar > logs/monitor.log 2>&1 &
echo $! > logs/pids
echo "Superviseur sur http://localhost:8081"
PHILO_COUNT=$N PHILO_MODE=SPOILED nohup java -jar supervisor-service/target/supervisor-service-1.0.0.jar > logs/supervisor.log 2>&1 &
echo $! >> logs/pids
sleep 6   # laisse ZooKeeper démarrer
for i in $(seq 0 $((N-1))); do
  echo "Philosophe P$i sur http://localhost:900$i"
  PHILO_ID=$i PORT=900$i PHILO_COUNT=$N PHILO_MODE=SPOILED nohup java -Xmx256m -jar philosopher-service/target/philosopher-service-1.0.0.jar > logs/philosopher-$i.log 2>&1 &
  echo $! >> logs/pids
done
echo
echo "Tableau de bord : http://localhost:8080   (journaux dans logs/)"
