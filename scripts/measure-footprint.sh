#!/usr/bin/env bash
# Measure the two shipping modes, so the README's numbers are reproduced rather
# than remembered.
#
#   scripts/measure-footprint.sh [binary] [image]
#
# Mode 1 -- "agentic long-running": the release binary as a bare process.
# Mode 2 -- "docker container":     the same code as the shipped image.
#
# Method notes, because two of these are easy to misread:
#
#   * `RssAnon` is the number that bounds density. `VmRSS` includes file-backed
#     binary text, which is page cache shared by every container running the
#     same image on a node -- counting it per instance overstates the marginal
#     cost of the second instance by several times.
#   * `docker stats` reports the cgroup's `memory.current` minus inactive file
#     pages, which is a different question from RSS and will not match it.
#
# See docs/optimization-plan.md §9 for the full methodology.
set -uo pipefail

BINARY="${1:-target/release/minion}"
IMAGE="${2:-minion-minion:latest}"

pass_env=(
  -e MINION_LLM__API_KEY=sk-measure
  -e MINION_LLM__BASE_URL=http://127.0.0.1:1/v1
  -e MINION_SERVER__ENABLED=true
  -e MINION_KAFKA__ENABLED=false
  -e MINION_TOOLS__DATABASE_URL=
  -e MINION_OBSERVABILITY__JSON_LOGS=true
)

host_env() {
  MINION_LLM__API_KEY=sk-measure \
  MINION_LLM__BASE_URL=http://127.0.0.1:1/v1 \
  MINION_SERVER__ENABLED=true \
  MINION_SERVER__API_BIND=127.0.0.1:18080 \
  MINION_SERVER__HEALTH_BIND=127.0.0.1:19090 \
  MINION_KAFKA__ENABLED=false \
  MINION_TOOLS__DATABASE_URL= \
  MINION_OBSERVABILITY__JSON_LOGS=true \
  "$@"
}

section() { printf '\n=== %s ===\n' "$1"; }

# ---------------------------------------------------------------------------
section "Binary"
# ---------------------------------------------------------------------------
if [[ -x "$BINARY" ]]; then
  printf 'path        %s\n' "$BINARY"
  printf 'size        %s bytes\n' "$(stat -c%s "$BINARY")"
  if command -v size >/dev/null; then
    size -A "$BINARY" | awk '/^\.text|^\.data|^\.bss/ {printf "%-11s %s bytes\n", $1, $2}'
  fi
  file -b "$BINARY"
else
  echo "not built: run cargo build --release"
fi

# ---------------------------------------------------------------------------
section "Cold start -- bare process (minion check)"
# ---------------------------------------------------------------------------
if [[ -x "$BINARY" ]]; then
  host_env "$BINARY" check >/dev/null 2>&1   # warm the page cache
  for i in 1 2 3 4 5; do
    start=$(date +%s%N)
    host_env "$BINARY" check >/dev/null 2>&1
    end=$(date +%s%N)
    printf 'run %d       %d ms\n' "$i" $(( (end - start) / 1000000 ))
  done
fi

# ---------------------------------------------------------------------------
section "Idle footprint -- bare process (serve --api)"
# ---------------------------------------------------------------------------
if [[ -x "$BINARY" ]]; then
  host_env "$BINARY" serve --api >/dev/null 2>&1 &
  pid=$!
  sleep 2
  if [[ -d /proc/$pid ]]; then
    grep -E '^(VmRSS|RssAnon|RssFile|VmSize|Threads):' "/proc/$pid/status" \
      | awk '{printf "%-11s %s %s\n", $1, $2, $3}'
    printf 'threads     %s\n' "$(ls /proc/$pid/task | wc -l)"
  else
    echo "process did not stay up"
  fi
  kill $pid 2>/dev/null
  wait $pid 2>/dev/null
fi

# ---------------------------------------------------------------------------
section "Image"
# ---------------------------------------------------------------------------
if docker image inspect "$IMAGE" >/dev/null 2>&1; then
  printf 'compressed  %s bytes (docker image inspect .Size)\n' \
    "$(docker image inspect "$IMAGE" --format '{{.Size}}')"
  cid=$(docker create "$IMAGE" 2>/dev/null)
  if [[ -n "$cid" ]]; then
    printf 'filesystem  %s bytes (docker export | wc -c)\n' \
      "$(docker export "$cid" | wc -c)"
    docker rm "$cid" >/dev/null
  fi
else
  echo "image $IMAGE not found"
fi

# ---------------------------------------------------------------------------
section "Cold start -- container (docker run ... check)"
# ---------------------------------------------------------------------------
if docker image inspect "$IMAGE" >/dev/null 2>&1; then
  docker run --rm "${pass_env[@]}" "$IMAGE" check >/dev/null 2>&1
  for i in 1 2 3; do
    start=$(date +%s%N)
    docker run --rm "${pass_env[@]}" "$IMAGE" check >/dev/null 2>&1
    end=$(date +%s%N)
    printf 'run %d       %d ms (includes container create/start)\n' \
      "$i" $(( (end - start) / 1000000 ))
  done
fi

# ---------------------------------------------------------------------------
section "Idle footprint -- container"
# ---------------------------------------------------------------------------
if docker image inspect "$IMAGE" >/dev/null 2>&1; then
  name="minion-measure-$$"
  docker run -d --name "$name" --memory=128m "${pass_env[@]}" \
    "$IMAGE" serve --api >/dev/null 2>&1
  sleep 4
  pid=$(docker inspect -f '{{.State.Pid}}' "$name" 2>/dev/null)
  if [[ -n "$pid" && "$pid" != "0" ]]; then
    grep -E '^(VmRSS|RssAnon|RssFile|VmSize|Threads):' "/proc/$pid/status" \
      | awk '{printf "%-11s %s %s\n", $1, $2, $3}'
  fi
  printf 'docker stats %s\n' \
    "$(docker stats --no-stream --format '{{.MemUsage}}' "$name" 2>/dev/null)"
  docker rm -f "$name" >/dev/null 2>&1
fi

# ---------------------------------------------------------------------------
section "Whole stack"
# ---------------------------------------------------------------------------
docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}' 2>/dev/null \
  | grep -E '^minion-' || echo "no minion containers running"
