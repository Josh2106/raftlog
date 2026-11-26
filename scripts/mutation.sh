#!/usr/bin/env bash
# Mutation testing: deliberately break one safety rule at a time and check
# that the test suite notices. A test suite that still passes with a broken
# protocol is not testing that rule.
#
#   scripts/mutation.sh
#
# Each mutant is a sed expression applied to one file; the file is restored
# afterwards (also on Ctrl-C).
set -uo pipefail
cd "$(dirname "$0")/.."

# name @ file @ sed expression @ test packages and -run filter
MUTANTS=(
  "figure8-commit-rule@raft/replication.go@s/if t, _ := r.log.term(n); t != r.term {/if t, _ := r.log.term(n); false \&\& t != r.term {/@./sim -run TestFigure8Scripted"
  "readindex-no-quorum@raft/readindex.go@s/return acks >= r.members.Quorum()/return acks >= 1/@./sim -run TestLinearizableKV"
  "no-election-restriction@raft/log.go@s/return lastTerm > ourTerm ||/return true || lastTerm > ourTerm ||/@./sim"
  "vote-twice-per-term@raft/election.go@s/canVote := r.vote == m.From ||/canVote := true || r.vote == m.From ||/@./raft ./sim"
  "commit-beyond-last-new@raft/replication.go@s/if c := min(m.Commit, lastNew); c > r.log.commit {/if c := min(m.Commit, r.log.lastIndex()); c > r.log.commit {/@./raft"
  "no-request-dedup@kv/store.go@s/if cmd.Seq <= s.sessions\[cmd.ClientID\] {/if false \&\& cmd.Seq <= s.sessions[cmd.ClientID] {/@./kv"
)

backup=""
restore() { [[ -n $backup ]] && cp "$backup" "$current" && rm -f "$backup"; backup=""; }
trap restore EXIT INT TERM

killed=0
for m in "${MUTANTS[@]}"; do
  IFS='@' read -r name current expr tests <<<"$m"
  backup=$(mktemp)
  cp "$current" "$backup"
  sed -i "$expr" "$current"
  if cmp -s "$current" "$backup"; then
    echo "ERROR  $name: mutation did not apply to $current"
    restore
    exit 2
  fi
  # shellcheck disable=SC2086
  if go test -count=1 $tests >/dev/null 2>&1; then
    echo "SURVIVED  $name   (tests: $tests)"
  else
    echo "KILLED    $name   (tests: $tests)"
    killed=$((killed + 1))
  fi
  restore
done
echo "$killed/${#MUTANTS[@]} mutants killed"
[[ $killed -eq ${#MUTANTS[@]} ]]
