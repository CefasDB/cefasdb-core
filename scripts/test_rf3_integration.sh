#!/usr/bin/env bash
set -euo pipefail
# Run the timed MMR probe alone. Only the recovery fixture needs six live nodes.
tests=(go test -tags=integration -race -count=1 -timeout=15m)
result=0
"${tests[@]}" ./internal/core/query/mmr || result=1
go list -tags=integration ./... | grep -Ev '/internal/(core/query/mmr|recovery/fixture)$' | xargs "${tests[@]}" || result=1

root=$(mktemp -d)
pids=()
trap '
  if (( ${#pids[@]} )); then kill "${pids[@]}" 2>/dev/null || true; wait || true; fi
  rm -rf -- "$root"
' EXIT

peers() {
  local base=$1 prefix=${2:-} i sep=''
  for i in 1 2 3; do
    printf '%sn%d=%s127.0.0.1:%d' "$sep" "$i" "$prefix" "$((base+i))"
    sep=,
  done
}

CGO_ENABLED=0 go build -o "$root/cefasdb" ./cmd/cefasdb
for base in 19100 19200; do
  for i in 1 2 3; do
    GOMAXPROCS=2 "$root/cefasdb" -data "$root/$((base+i))" -shards 2 -replication-factor 3 \
      -storage-key-locks="$((base == 19200))" -raft-bootstrap -raft-id "n$i" \
      -mux "127.0.0.1:$((base+i))" -http "127.0.0.1:$((base+10+i))" -grpc "127.0.0.1:$((base+20+i))" \
      -raft-peers "$(peers "$base")" -raft-http-peers "$(peers "$((base+10))" http://)" \
      -raft-grpc-peers "$(peers "$((base+20))")" >"$root/$((base+i)).log" 2>&1 &
    pids+=("$!")
  done
done
deadline=$((SECONDS+45))
for port in 1911{1,2,3} 1921{1,2,3}; do
  until curl -fs --max-time 1 "http://127.0.0.1:$port/v1/cluster/status" |
    jq -e '.shardCount == 2 and (.shards | length == 2) and
      all(.shards[]; (.voters | length == 3) and (.leaderHint | length > 0))' >/dev/null; do
    if (( SECONDS >= deadline )); then
      tail -n 15 "$root"/*.log >&2
      exit 1
    fi
    sleep 0.25
  done
done
for pid in "${pids[@]}"; do kill -0 "$pid"; done
export CEFAS_RECOVERY_RF3_ENDPOINTS=127.0.0.1:19121,127.0.0.1:19221
"${tests[@]}" ./internal/recovery/fixture || result=1
exit "$result"
