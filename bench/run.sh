#!/bin/sh
set -eu

DIR=$(cd "$(dirname "$0")/.." && pwd)
COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-release"}
if [ ! -x "$COMPILER" ]; then
  COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-llvm"}
fi

NATS_URL=${NATS_URL:-nats://127.0.0.1:4222}
export NATS_URL

OUT=$(mktemp -d /tmp/avant-nats-bench.XXXXXX)
trap 'rm -rf "$OUT"' EXIT

"$COMPILER" compile "$DIR/bench/bench_avant.av" "$OUT/bench_avant" --release --cpu=native
cc -O3 -march=native "$DIR/bench/bench_c.c" $(pkg-config --cflags --libs libnats) -lpthread -o "$OUT/bench_c"

echo "Running 3 rounds against $NATS_URL..."
for r in 1 2 3; do
  echo "--- Round $r ---"
  "$OUT/bench_c"
  "$OUT/bench_avant"
done
