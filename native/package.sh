#!/bin/sh
# package.sh — build the release artifact for one target:
#
#   <name>-<version>-<target>.tar.zst = lib<name>_ext.so + MANIFEST.json
#
# The shared object is compiled without -lrdkafka (a cross toolchain need not
# have a target librdkafka) and then patchelf records DT_NEEDED
# librdkafka.so.1. The loader resolves that soname from the host system, as
# MANIFEST.json's `libs` says.
#
#   ./native/package.sh [--target TARGET] [--dest DIR]
#
# Env: AURA_INCLUDE (dir with aura_ext.h and aura_value_abi.h), RDKAFKA_INCLUDE
# (default /usr/include), CC (default: the host gcc, otherwise the cross gcc).
set -eu
cd "$(dirname "$0")/.."
root=$(pwd)
target=
dest=$root/dist
while [ $# -gt 0 ]; do
  case $1 in
    --target) target=$2; shift 2 ;;
    --dest) dest=$2; shift 2 ;;
    -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
    *) echo "error: unknown argument $1" >&2; exit 2 ;;
  esac
done
[ -n "${AURA_INCLUDE:-}" ] || { echo "error: set AURA_INCLUDE to the aura include dir" >&2; exit 1; }
inc=$AURA_INCLUDE
[ -f "$inc/aura_ext.h" ] || { echo "error: $inc/aura_ext.h is missing" >&2; exit 1; }
[ -f "$inc/../lib/aura_value_abi.h" ] || { echo "error: $inc/../lib/aura_value_abi.h is missing" >&2; exit 1; }
rinc=${RDKAFKA_INCLUDE:-/usr/include}
[ -f "$rinc/librdkafka/rdkafka.h" ] || { echo "error: $rinc/librdkafka/rdkafka.h is missing (install librdkafka-dev)" >&2; exit 1; }
command -v patchelf >/dev/null 2>&1 || { echo "error: patchelf is required" >&2; exit 1; }
command -v zstd >/dev/null 2>&1 || { echo "error: zstd is required" >&2; exit 1; }
command -v readelf >/dev/null 2>&1 || { echo "error: readelf is required" >&2; exit 1; }

host_arch=$(uname -m)
if [ -z "$target" ]; then
  case $host_arch in
    aarch64|arm64) target=linux-arm64-gnu ;;
    x86_64|amd64) target=linux-x86_64-gnu ;;
    *) echo "error: unsupported host architecture $host_arch" >&2; exit 1 ;;
  esac
fi
case $target in
  linux-arm64-gnu|linux-aarch64-gnu)
    target=linux-arm64-gnu
    case $host_arch in aarch64|arm64) cc=${CC:-gcc} ;; *) cc=${CC:-aarch64-linux-gnu-gcc} ;; esac ;;
  linux-x86_64-gnu)
    case $host_arch in x86_64|amd64) cc=${CC:-gcc} ;; *) cc=${CC:-x86_64-linux-gnu-gcc} ;; esac ;;
  *) echo "error: unknown target $target" >&2; exit 2 ;;
esac
command -v "$cc" >/dev/null 2>&1 || { echo "error: compiler $cc is not available" >&2; exit 1; }

version=$(sed -n '/^\[package\]/,/^\[/s/^version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' aura.toml | head -1)
[ -n "$version" ] || { echo "error: [package] version is missing in aura.toml" >&2; exit 1; }
name=$(sed -n '/^\[package\]/,/^\[/s/^name[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' aura.toml | head -1)
[ -n "$name" ] || { echo "error: [package] name is missing in aura.toml" >&2; exit 1; }
object="lib$(printf '%s' "$name" | tr - _)_ext.so"

tmp=$(mktemp -d "${TMPDIR:-/tmp}/aura-kafka-pkg.XXXXXX")
trap 'rm -rf "$tmp"' EXIT INT TERM
"$cc" -std=c11 -Wall -Wextra -O2 -shared -fPIC \
  -I "$inc" -I "$inc/../lib" -isystem "$rinc" \
  native/ext.c -o "$tmp/$object"
patchelf --add-needed librdkafka.so.1 "$tmp/$object"
if ! readelf -d "$tmp/$object" | grep -q 'NEEDED.*librdkafka.so.1'; then
  echo "error: $object has no DT_NEEDED librdkafka.so.1" >&2
  exit 1
fi
cp native/MANIFEST.json "$tmp/MANIFEST.json"
chmod 755 "$tmp/$object"
chmod 644 "$tmp/MANIFEST.json"
( cd "$tmp" && tar --format=ustar --owner=0 --group=0 --mtime='@0' -cf pkg.tar "$object" MANIFEST.json )
mkdir -p "$dest"
artifact="$dest/$name-$version-$target.tar.zst"
zstd -q -19 -f -o "$tmp/$name-$version-$target.tar.zst" "$tmp/pkg.tar"
if [ -f "$artifact" ]; then
  if ! cmp -s "$tmp/$name-$version-$target.tar.zst" "$artifact"; then
    echo "error: artifact overwrite: $artifact" >&2
    exit 1
  fi
else
  cp "$tmp/$name-$version-$target.tar.zst" "$artifact"
fi
digest=$(sha256sum "$artifact" | cut -d' ' -f1)
printf '{"target":"%s","url":"file://%s","sha256":"%s"}\n' "$target" "$artifact" "$digest"
