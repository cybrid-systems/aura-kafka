#!/bin/sh
# run-tests.sh — builds a throwaway application outside the package (a path
# dependency on this checkout with [allow-native]) and runs the tests in it.
#   AURA             aura binary (default: aura on PATH)
#   AURA_KAFKA_EXT   native part (default: native/libaura_kafka_ext.so)
#   KAFKA_BOOTSTRAP  run client_test against this broker instead of the mock
#   AURA_KAFKA_BENCH=1  also run the 100k × 1 KiB throughput bench
set -u
AURA=${AURA:-aura}
ROOT=$(cd "$(dirname "$0")" && pwd)
export AURA_KAFKA_EXT="${AURA_KAFKA_EXT:-$ROOT/native/libaura_kafka_ext.so}"
APP=$(mktemp -d "${TMPDIR:-/tmp}/kafka-tests.XXXXXX")
trap 'rm -rf "$APP"' EXIT
printf '[package]\nname = "kafka-tests"\nversion = "0.0.0"\n\n[allow-native]\naura-kafka = true\n' > "$APP/aura.toml"
cp "$ROOT"/tests/*.aura "$APP/"
cd "$APP" || exit 1
"$AURA" add aura-kafka --path "$ROOT" >/dev/null || { echo "FAIL aura add --path"; exit 1; }
fail=0
run() {  # run FILE — expects ALL PASSED
  echo "== $1"
  out=$("$AURA" run --grant network,ffi "$1" 2>&1)
  printf '%s\n' "$out" | grep -v '^aura: \(preset\|project\)=' | grep -v 'CONFWARN'
  case "$out" in *"ALL PASSED"*) ;; *) echo "FAIL $1"; fail=1 ;; esac
}
run unpack_test.aura
# capabilities: without grants, loading the native part is refused
out=$("$AURA" run client_test.aura 2>&1)
case "$out" in
  *"effect-denied"*) echo "ok   denied without --grant network,ffi" ;;
  *) echo "FAIL denied without grants"; printf '%s\n' "$out" | head -5; fail=1 ;;
esac
run client_test.aura
if [ "${AURA_KAFKA_BENCH:-0}" = 1 ]; then
  "$AURA" run --grant network,ffi bench.aura 2>&1 | grep -v '^aura: \(preset\|project\)='
fi
exit $fail
