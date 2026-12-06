#!/usr/bin/env bash
# Create the Kafka topics from manual/02_architecture_and_stack.md section 3 (local partition
# counts). Idempotent: a topic that already matches is left alone; a topic that is missing is
# created; a topic whose partitions or retention differ is reported as DRIFT and the script exits
# 1 without changing it (partitions cannot shrink, and a silent retention change would hide a bug).
#
# The banks come from config/banks.yaml (D88) and ONLY from there: a bank's raw topic, its partitions
# and its retention are the registry's, so the static list below holds no bank topic (it used to pin
# bank_c.raw at 3 while the registry said 6, and `make topics` printed "ok"). If a bank topic is put
# back in the static list with other numbers than the registry's, the script stops: CONFLICT.
# tx.canonical gets as many partitions as the banks' ranges need (never fewer than the static count). A topic with FEWER partitions than expected is grown, never
# shrunk, only when AML_TOPICS_GROW=1 (`make topics GROW=1`): adding partitions to tx.canonical for
# a new bank is a config change, and it is done on purpose.
#
# Run via `make topics` (needs `make up`). Redpanda has auto_create_topics_enabled=false, so a
# producer typo fails instead of creating a stray topic.
set -euo pipefail

BROKERS="${AML_KAFKA_BROKERS:-localhost:19092}"
HOUR=3600000
DAY=$((24 * HOUR))

# name  partitions  retention.ms        (single local broker, so replication factor 1)
TOPICS=(
  "tx.canonical   12  $((48 * HOUR))"
  "tx.dlq         1   $((7 * DAY))"
  "tx.late        1   $((7 * DAY))"
  "tx.features    12  $((24 * HOUR))"
  "tx.scores      12  $((48 * HOUR))"
)

# Tests set AML_TOPICS_SPEC (one "name partitions retention.ms" row per line) to run this whole
# script against a scratch topic, so they never alter a real topic. Unset = the list above.
# (while-read, not mapfile: macOS ships bash 3.2.)
if [[ -n "${AML_TOPICS_SPEC:-}" ]]; then
  TOPICS=()
  while IFS= read -r line; do
    [[ -n "${line// /}" ]] && TOPICS+=("$line")
  done <<<"$AML_TOPICS_SPEC"
fi

# The bank registry. Skipped when a test supplies its own topic spec.
if [[ -z "${AML_TOPICS_SPEC:-}" ]]; then
  ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
  registry=$(cd "$ROOT_DIR" && uv run --quiet python -m stream.banks topics) || {
    echo "config/banks.yaml is not valid (uv run python -m stream.banks check)" >&2
    exit 1
  }
  while read -r kind a b c; do
    if [[ "$kind" == "raw" ]]; then
      listed=0
      for row in "${TOPICS[@]}"; do
        if [[ "${row%% *}" == "$a" ]]; then
          listed=1
          read -r _ sp sr <<<"$row"
          if [[ "$sp" != "$b" || "$sr" != "$c" ]]; then
            echo "CONFLICT $a: the static list says partitions=$sp retention.ms=$sr, config/banks.yaml says partitions=$b retention.ms=$c (the registry is the source: remove the static row)" >&2
            exit 1
          fi
        fi
      done
      [[ "$listed" -eq 0 ]] && TOPICS+=("$a $b $c")
    elif [[ "$kind" == "canonical" ]]; then
      for i in "${!TOPICS[@]}"; do
        read -r n p r <<<"${TOPICS[$i]}"
        if [[ "$n" == "tx.canonical" && "$a" -gt "$p" ]]; then TOPICS[$i]="$n $a $r"; fi
      done
    fi
  done <<<"$registry"
fi

rpk_() { rpk "$@" -X "brokers=$BROKERS"; }

if ! existing_json=$(rpk_ topic list --format json 2>&1); then
  echo "cannot reach Kafka at $BROKERS (is the stack up? try: make up)" >&2
  echo "$existing_json" >&2
  exit 1
fi

created=0 unchanged=0 drift=0 grown=0
for row in "${TOPICS[@]}"; do
  read -r name partitions retention <<<"$row"

  if jq -e --arg n "$name" 'any(.[]; .name == $n)' <<<"$existing_json" >/dev/null; then
    desc=$(rpk_ topic describe "$name" -c --format json)
    have_p=$(jq -r '.[0].summary.partitions' <<<"$desc")
    have_r=$(jq -r '.[0].configs[] | select(.key == "retention.ms") | .value' <<<"$desc")
    if [[ "$have_p" == "$partitions" && "$have_r" == "$retention" ]]; then
      echo "ok       $name (partitions=$have_p, retention.ms=$have_r)"
      unchanged=$((unchanged + 1))
    elif [[ "${AML_TOPICS_GROW:-0}" == "1" && "$have_p" -lt "$partitions" && "$have_r" == "$retention" ]]; then
      rpk_ topic add-partitions "$name" -n "$((partitions - have_p))" >/dev/null
      echo "grown    $name: partitions $have_p -> $partitions"
      grown=$((grown + 1))
    else
      echo "DRIFT    $name: partitions=$have_p retention.ms=$have_r, expected partitions=$partitions retention.ms=$retention" >&2
      if [[ "$have_p" -lt "$partitions" && "$have_r" == "$retention" ]]; then
        echo "         (fewer partitions than expected: make topics GROW=1 adds them)" >&2
      fi
      drift=$((drift + 1))
    fi
  else
    rpk_ topic create "$name" -p "$partitions" -r 1 -c "retention.ms=$retention" >/dev/null
    echo "created  $name (partitions=$partitions, retention.ms=$retention)"
    created=$((created + 1))
  fi
done

echo "topics: created=$created unchanged=$unchanged grown=$grown drift=$drift"
[[ "$drift" -eq 0 ]]
