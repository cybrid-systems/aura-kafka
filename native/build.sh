#!/bin/sh
# build.sh — compile native/ext.c into native/libaura_kafka_ext.so.
# Env: AURA_INCLUDE (dir with aura_ext.h and aura_value_abi.h), RDKAFKA_PREFIX
# (default /usr), CC (default cc).
set -eu
cd "$(dirname "$0")"
inc=${AURA_INCLUDE:?set AURA_INCLUDE to the aura include dir (aura_ext.h)}
prefix=${RDKAFKA_PREFIX:-/usr}
${CC:-cc} -std=c11 -Wall -Wextra -O2 -shared -fPIC -I "$inc" -I "$inc/../lib" -isystem "$prefix/include" ext.c \
  -L "$prefix/lib/x86_64-linux-gnu" -L "$prefix/lib/aarch64-linux-gnu" -L "$prefix/lib" -lrdkafka \
  -o libaura_kafka_ext.so
echo native/libaura_kafka_ext.so
