#!/usr/bin/env python3
"""Sign one aura-index NDJSON line.

    python3 scripts/sign_index_line.py [--key-file F | --key-env VAR] LINE.json

Reads one JSON object (or the last line of an NDJSON file), drops any existing
`sig`, signs the raw SHA-256 of its canonical JSON (sorted keys, no
insignificant whitespace) with ed25519, and prints the one-line object with
`sig`. The private key is a PKCS#8 PEM or 64 hex seed; it is never printed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key


def load_key(text: str) -> Ed25519PrivateKey:
    text = text.strip()
    if text.startswith("-----BEGIN"):
        key = load_pem_private_key(text.encode(), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise SystemExit("error: the signing key is not ed25519")
        return key
    if len(text) == 64:
        return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(text))
    raise SystemExit("error: the signing key is neither PKCS#8 PEM nor 64 hex digits")


def main() -> int:
    ap = argparse.ArgumentParser(description="sign an aura-index line")
    ap.add_argument("--key-file")
    ap.add_argument("--key-env", default="AURA_KAFKA_SIGNING_KEY")
    ap.add_argument("line")
    args = ap.parse_args()
    text = Path(args.key_file).read_text() if args.key_file else os.environ.get(args.key_env, "")
    if not text:
        raise SystemExit(f"error: {args.key_env} is empty (or pass --key-file)")
    key = load_key(text)
    raw = Path(args.line).read_text().strip()
    if not raw:
        raise SystemExit("error: empty line")
    obj = json.loads(raw.splitlines()[-1])
    obj.pop("sig", None)
    canon = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()
    obj["sig"] = "ed25519:" + key.sign(hashlib.sha256(canon).digest()).hex()
    print(json.dumps(obj, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
