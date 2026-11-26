#!/usr/bin/env bash
# Manage a local raftkv cluster.
#
#   scripts/cluster.sh start [N]   build and start N servers (default 3) on ports 7001..
#   scripts/cluster.sh stop        stop all servers started by this script
#   scripts/cluster.sh kill ID     hard-kill one server (simulates a crash)
#   scripts/cluster.sh restart ID  restart one server with its existing data
#   scripts/cluster.sh status      show Raft status of every server
#   scripts/cluster.sh clean       stop and delete all data and logs
#
# State lives in ./.cluster (pids, logs, data). Works on Linux, macOS and
# Git Bash on Windows.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STATE="$ROOT/.cluster"
BIN="$ROOT/bin"
EXE=""
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe" ;; esac

peers() {
  local n=$1 out=""
  for i in $(seq 1 "$n"); do out+="${out:+,}$i=127.0.0.1:$((7000 + i))"; done
  echo "$out"
}

servers() {
  local n=$(cat "$STATE/size" 2>/dev/null || echo 3) out=""
  for i in $(seq 1 "$n"); do out+="${out:+,}127.0.0.1:$((7000 + i))"; done
  echo "$out"
}

build() {
  mkdir -p "$BIN"
  (cd "$ROOT" && go build -o "$BIN/" ./cmd/raftkv ./cmd/raftkvctl)
}

start_one() {
  local id=$1 n
  n=$(cat "$STATE/size")
  "$BIN/raftkv$EXE" --id "$id" --peers "$(peers "$n")" --data-dir "$STATE/data/node-$id" \
    >>"$STATE/node-$id.log" 2>&1 &
  echo $! >"$STATE/node-$id.pid"
  echo "started node $id (pid $!, log $STATE/node-$id.log)"
}

kill_one() {
  local id=$1 pidfile="$STATE/node-$1.pid"
  [[ -f $pidfile ]] || { echo "node $id not running"; return 0; }
  kill -9 "$(cat "$pidfile")" 2>/dev/null || true
  rm -f "$pidfile"
  echo "killed node $id"
}

case "${1:-}" in
  start)
    n=${2:-3}
    build
    mkdir -p "$STATE/data"
    echo "$n" >"$STATE/size"
    for i in $(seq 1 "$n"); do start_one "$i"; done
    echo "servers: $(servers)"
    ;;
  stop)
    for f in "$STATE"/node-*.pid; do
      [[ -e $f ]] || continue
      kill "$(cat "$f")" 2>/dev/null || true
      rm -f "$f"
    done
    echo "stopped"
    ;;
  kill) kill_one "${2:?usage: kill ID}" ;;
  restart) start_one "${2:?usage: restart ID}" ;;
  status) "$BIN/raftkvctl$EXE" --servers "$(servers)" status ;;
  clean)
    "$0" stop || true
    rm -rf "$STATE"
    ;;
  *)
    sed -n '2,12p' "$0"
    exit 1
    ;;
esac
