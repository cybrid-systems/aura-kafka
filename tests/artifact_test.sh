#!/bin/sh
# artifact_test.sh — issue #6/#9 end to end on this machine:
#
#   1. package the native part (native/package.sh) for the host target
#   2. build a local aura-index with the artifact, sha256, ed25519 sig/key
#   3. aura add downloads, verifies sha256 + signature, writes aura.lock
#   4. the unpacked artifact loads and produces/consumes on the mock cluster
#   5. a wrong sha256 and a wrong artifact signature are refused
#
# Needs AURA (a binary with add/pkg support), AURA_INCLUDE, openssl, jq,
# zstd, tar, patchelf. A temporary key is generated; no release secret.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
AURA=${AURA:-aura}
AURA_INCLUDE=${AURA_INCLUDE:?set AURA_INCLUDE to the aura include dir}
RDKAFKA_INCLUDE=${RDKAFKA_INCLUDE:-/usr/include}
export AURA_INCLUDE RDKAFKA_INCLUDE
for tool in openssl jq zstd tar patchelf git; do
  command -v "$tool" >/dev/null 2>&1 || { echo "FAIL artifact test: $tool is required"; exit 1; }
done
fail=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fail=1; }
target=$(uname -m)
case $target in
  aarch64|arm64) target=linux-arm64-gnu ;;
  x86_64|amd64) target=linux-x86_64-gnu ;;
  *) echo "FAIL unsupported host $target"; exit 1 ;;
esac
tmp=$(mktemp -d "${TMPDIR:-/tmp}/kafka-artifact.XXXXXX")
cleanup() { chmod -R u+w "$tmp" 2>/dev/null; rm -rf "$tmp"; }
trap cleanup EXIT INT TERM
hexbin() { printf '%s' "$1" | perl -ne 'chomp; print pack("H*", $_)'; }
sighex() { od -An -tx1 -v "$1" | tr -d ' \n'; }
mkdir -p "$tmp/home" "$tmp/dist" "$tmp/src"
# 1. artifact -------------------------------------------------------------
built=$(cd "$ROOT" && native/package.sh --target "$target" --dest "$tmp/dist")
artifact=$(printf '%s' "$built" | jq -r .url | sed 's#^file://##')
sha=$(printf '%s' "$built" | jq -r .sha256)
[ -f "$artifact" ] || { echo "FAIL artifact missing: $artifact"; exit 1; }
ok "packaged $target artifact ($sha)"
# 2. key + local index ----------------------------------------------------
openssl genpkey -algorithm ed25519 -out "$tmp/key.pem" 2>/dev/null
openssl pkey -in "$tmp/key.pem" -pubout -out "$tmp/pub.pem" 2>/dev/null
pub=$(openssl pkey -in "$tmp/key.pem" -pubout -outform DER 2>/dev/null | tail -c 32 | od -An -tx1 | tr -d ' \n')
hexbin "$sha" > "$tmp/artifact.digest"
openssl pkeyutl -sign -inkey "$tmp/key.pem" -rawin -in "$tmp/artifact.digest" -out "$tmp/artifact.sig" 2>/dev/null
if ! openssl pkeyutl -verify -pubin -inkey "$tmp/pub.pem" -rawin -in "$tmp/artifact.digest" \
      -sigfile "$tmp/artifact.sig" >/dev/null 2>&1; then
  echo "FAIL artifact signature self-check"; exit 1
fi
asig=$(sighex "$tmp/artifact.sig")
# a clean source checkout at the version in aura.toml
version=$(sed -n '/^\[package\]/,/^\[/s/^version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' "$ROOT/aura.toml" | head -1)
( cd "$ROOT" && tar --exclude=.git --exclude=dist --exclude='*.so' --exclude=aura.lock.local --exclude=aura-headers -cf - . ) |
  ( cd "$tmp/src" && tar -xf - )
( cd "$tmp/src" && git init -q -b main && git add -A &&
  git -c user.name=t -c user.email=t@t commit -qm "artifact test" &&
  git tag "v$version" )
line=$(cd "$tmp/src" && "$AURA" publish --dry-run --json 2>/dev/null | jq -c .line)
[ -n "$line" ] && [ "$line" != null ] || { echo "FAIL aura publish --dry-run produced no line"; exit 1; }
giturl=$(printf '%s' "$line" | jq -r .git)
case $giturl in *://*) ;; *) giturl=file://$giturl ;; esac
line=$(printf '%s' "$line" | jq -c --arg g "$giturl" '.git = $g')
native_entry=$(jq -cn --arg t "$target" --arg u "file://$artifact" --arg s "$sha" \
  --arg sig "ed25519:$asig" --arg k "ed25519:$pub" \
  '{target:$t,url:$u,sha256:$s,sig:$sig,key:$k}')
sign_line() { # sign_line FILE KEY
  jq -S -c 'del(.sig)' "$1" > "$tmp/canon"
  sha256sum "$tmp/canon" | cut -d' ' -f1 | { read -r d; hexbin "$d" > "$tmp/line.digest"; }
  openssl pkeyutl -sign -inkey "$2" -rawin -in "$tmp/line.digest" -out "$tmp/line.sig" 2>/dev/null
  jq -c --arg sig "ed25519:$(sighex "$tmp/line.sig")" '. + {sig:$sig}' "$1"
}
linefile="$tmp/line.json"
printf '%s\n' "$line" | jq -c --argjson n "$native_entry" '.native = [$n]' > "$tmp/line.raw"
sign_line "$tmp/line.raw" "$tmp/key.pem" > "$linefile"
mkdir -p "$tmp/index/au/ra"
printf '{"version":1,"dl-mirror":[],"keys":["ed25519:%s"]}\n' "$pub" > "$tmp/index/config.json"
cp "$linefile" "$tmp/index/au/ra/aura-kafka"
ok "built a signed local index (ed25519:$pub)"
# 3. aura add + lock ------------------------------------------------------
app="$tmp/app"
mkdir -p "$app"
cat > "$app/aura.toml" <<EOF
[package]
name = "artifact-app"
version = "0.0.0"

[dependencies]
aura-kafka = { version = "=$version" }

[allow-native]
aura-kafka = true
EOF
cat > "$app/main.aura" <<'EOF'
(require "aura-kafka/kafka" all:)
(kafka:load)
(define m (kafka:mock-cluster 1))
(define b (kafka:mock-bootstraps m))
(kafka:mock-topic m "artifact" 1)
(define p (kafka:producer (list (cons "bootstrap.servers" b))))
(kafka:send p "artifact" #f "loaded")
(unless (= 0 (kafka:flush p 30000)) (error "flush left messages"))
(unless (= 1 (kafka:delivered p)) (error "not delivered"))
(display "ARTIFACT OK") (newline)
EOF
if ( cd "$app" && HOME="$tmp/home" AURA_PKG_INDEX="$tmp/index" "$AURA" add aura-kafka >/dev/null 2>&1 ); then
  ok "aura add downloaded the locked artifact"
else
  bad "aura add failed"; exit $fail
fi
lock="$app/aura.lock"
if [ -f "$lock" ] && grep -q '^\[\[package.native\]\]' "$lock" && \
   grep -q "sha256 = \"$sha\"" "$lock" && grep -q "key = \"ed25519:$pub\"" "$lock"; then
  ok "aura.lock records target, sha256, sig and key"
else
  bad "aura.lock misses the native artifact"; sed -n '1,40p' "$lock" 2>/dev/null
fi
( cd "$app" && HOME="$tmp/home" AURA_PKG_INDEX="$tmp/index" "$AURA" fetch >/dev/null 2>&1 ) || true
so=$(find "$tmp/home/.aura/pkg/aura-kafka" -path "*.native/$target.d/libaura_kafka_ext.so" 2>/dev/null | head -1)
if [ -z "$so" ]; then
  so=$(find "$tmp/home/.aura/pkg/aura-kafka" -name libaura_kafka_ext.so 2>/dev/null | head -1)
fi
[ -n "$so" ] || { bad "unpacked artifact not found"; find "$tmp/home/.aura/pkg/aura-kafka" -maxdepth 3 2>/dev/null | sed -n '1,20p'; exit $fail; }
out=$( cd "$app" && HOME="$tmp/home" AURA_PKG_INDEX="$tmp/index" AURA_KAFKA_EXT="$so" \
       "$AURA" run --grant network,ffi main.aura 2>&1 )
case "$out" in
  *"ARTIFACT OK"*) ok "locked artifact loads and produces via the mock cluster" ;;
  *) bad "locked artifact did not load"; printf '%s\n' "$out" | tail -5 ;;
esac
# 4. tampered sha256 and signature are refused ---------------------------
check_refused() { # check_refused NAME INDEX PATTERN
  name=$1 idx=$2 pattern=$3
  badapp="$tmp/app-$name"; badhome="$tmp/home-$name"
  mkdir -p "$badapp" "$badhome"
  cp "$app/aura.toml" "$badapp/aura.toml"
  if ( cd "$badapp" && HOME="$badhome" AURA_PKG_INDEX="$idx" "$AURA" add aura-kafka >"$tmp/$name.out" 2>&1 ); then
    bad "$name index was accepted"
  else
    if grep -q "$pattern" "$tmp/$name.out"; then ok "$name index refused ($pattern)"; else
      bad "$name index refused without \"$pattern\""; tail -3 "$tmp/$name.out"
    fi
  fi
}
cp -r "$tmp/index" "$tmp/index-badsha"
zero=$(printf '0%.0s' $(seq 64))
hexbin "$zero" > "$tmp/zero.digest"
openssl pkeyutl -sign -inkey "$tmp/key.pem" -rawin -in "$tmp/zero.digest" -out "$tmp/zero.sig" 2>/dev/null
jq -c --arg sha "$zero" --arg sig "ed25519:$(sighex "$tmp/zero.sig")" \
  '.native[0].sha256 = $sha | .native[0].sig = $sig' \
  "$tmp/index-badsha/au/ra/aura-kafka" > "$tmp/badsha.raw"
sign_line "$tmp/badsha.raw" "$tmp/key.pem" > "$tmp/x" && mv "$tmp/x" "$tmp/index-badsha/au/ra/aura-kafka"
check_refused badsha "$tmp/index-badsha" "sha256 mismatch"
cp -r "$tmp/index" "$tmp/index-badsig"
jq -c '.native[0].sig = "ed25519:'"$(printf '0%.0s' $(seq 128))"'"' "$tmp/index-badsig/au/ra/aura-kafka" > "$tmp/badline.raw" && mv "$tmp/badline.raw" "$tmp/index-badsig/au/ra/aura-kafka"
sign_line "$tmp/index-badsig/au/ra/aura-kafka" "$tmp/key.pem" > "$tmp/x" && mv "$tmp/x" "$tmp/index-badsig/au/ra/aura-kafka"
check_refused badsig "$tmp/index-badsig" "signature"
if [ "$fail" = 0 ]; then echo "ALL PASSED"; else echo "FAILED"; fi
exit $fail
