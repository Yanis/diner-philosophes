#!/usr/bin/env bash
# Arrête tous les services lancés par demo-local.sh
cd "$(dirname "$0")/.."
[ -f logs/pids ] && xargs kill < logs/pids 2>/dev/null; rm -f logs/pids
echo "Services arrêtés."
