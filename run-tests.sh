#!/bin/sh
# run-tests.sh — builds a throwaway application outside the package (a path
# dependency on this checkout with [allow-native]) and runs the tests in it.
#   AURA             aura binary (default: aura on PATH)
#   AURA_KAFKA_EXT   native part (default: native/libaura_kafka_ext.so)
#   KAFKA_BOOTSTRAP  run client_test against this broker instead of the mock
#   KAFKA_SASL=1     run sasl_test only (needs KAFKA_BOOTSTRAP and
#                    KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD)
#   AURA_INCLUDE     enables tests/artifact_test.sh (local index, signing, lock)
#   AURA_KAFKA_ARTIFACT=0  skip the artifact test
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
if [ "${KAFKA_SASL:-0}" = 1 ]; then
  echo "== sasl_test.aura"
  out=$("$AURA" run --grant network,ffi sasl_test.aura 2>&1)
  printf '%s\n' "$out" | grep -v '^aura: \(preset\|project\)=' | grep -v 'CONFWARN'
  case "$out" in *"ALL PASSED"*) ;; *) echo "FAIL sasl_test.aura"; fail=1 ;; esac
  exit $fail
fi
# the lock written by aura add records the dependency
if grep -q '^\[\[package\]\]' aura.lock && grep -q 'name = "aura-kafka"' aura.lock; then
  echo "ok   aura.lock has the aura-kafka package"
else
  echo "FAIL aura.lock has no aura-kafka package"; fail=1
fi
# capabilities: without grants, loading the native part is refused
out=$("$AURA" run client_test.aura 2>&1)
case "$out" in
  *"effect-denied"*) echo "ok   denied without --grant network,ffi" ;;
  *) echo "FAIL denied without grants"; printf '%s\n' "$out" | head -5; fail=1 ;;
esac
run client_test.aura
run conf_test.aura
if [ -n "${SCHEMA_REGISTRY_URL:-}" ]; then
  run schema_registry_test.aura
else
  echo "skip schema_registry_test.aura: SCHEMA_REGISTRY_URL is not set"
fi
if [ -n "${KAFKA_BOOTSTRAP:-}" ]; then
  run tx_test.aura
  run admin_test.aura
else
  echo "skip tx_test.aura / admin_test.aura: KAFKA_BOOTSTRAP is not set (mock has no transactions/admin)"
fi
# issue #9: an application without [allow-native] is refused with a
# queryable error that names the package and the fix.
NOAPP=$(mktemp -d "${TMPDIR:-/tmp}/kafka-noallow.XXXXXX")
printf '[package]\nname = "kafka-noallow"\nversion = "0.0.0"\n\n[dependencies]\n' > "$NOAPP/aura.toml"
cat > "$NOAPP/main.aura" <<'EOF'
(require "aura-kafka/kafka" all:)
(display (kafka:version))
EOF
out=$(cd "$NOAPP" && "$AURA" add aura-kafka --path "$ROOT" >/dev/null 2>&1 && "$AURA" run main.aura 2>&1)
case "$out" in
  *"uses ffi or native code"*"allow-native"*) echo "ok   refused without [allow-native]" ;;
  *) echo "FAIL refused without [allow-native]"; printf '%s\n' "$out" | head -5; fail=1 ;;
esac
rm -rf "$NOAPP"
if [ "${AURA_KAFKA_ARTIFACT:-1}" = 1 ]; then
  if [ -n "${AURA_INCLUDE:-}" ]; then
    echo "== artifact_test.sh"
    ( cd "$ROOT" && AURA="$AURA" ./tests/artifact_test.sh ) || fail=1
  else
    echo "skip artifact test: AURA_INCLUDE is not set"
  fi
fi
if [ "${AURA_KAFKA_BENCH:-0}" = 1 ]; then
  "$AURA" run --grant network,ffi bench.aura 2>&1 | grep -v '^aura: \(preset\|project\)='
fi
exit $fail
