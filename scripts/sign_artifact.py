#!/usr/bin/env python3
"""Sign native release artifacts for the aura index.

    python3 scripts/sign_artifact.py [--key-file F | --key-env VAR]
        [--url-base URL] artifact.tar.zst...

The ed25519 signature covers the raw SHA-256 of the compressed archive (the
rule in aura docs/pkg/index.md), not the hex text.  The private key is a
PKCS#8 PEM or 64 hex seed, read from --key-file or the environment variable
(default AURA_KAFKA_SIGNING_KEY), and is never printed.  For every artifact
this writes <artifact>.sig.json with target, url, sha256, sig and key; the
`native` entry in the package index is that object.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat, load_pem_private_key


def load_key(text: str) -> Ed25519PrivateKey:
    text = text.strip()
    if text.startswith("-----BEGIN"):
        key = load_pem_private_key(text.encode(), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise SystemExit("error: the signing key is not ed25519")
        return key
    if len(text) == 64:
        try:
            return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(text))
        except ValueError:
            pass
    raise SystemExit("error: the signing key is neither PKCS#8 PEM nor 64 hex digits")


def target_of(path: Path) -> str:
    name = path.name
    if not name.endswith(".tar.zst"):
        raise SystemExit(f"error: not a native artifact: {name}")
    parts = name.removesuffix(".tar.zst").rsplit("-", 3)
    if len(parts) != 4 or not parts[0]:
        raise SystemExit(f"error: cannot parse the target from {name}")
    return "-".join(parts[1:])


def main() -> int:
    ap = argparse.ArgumentParser(description="sign native release artifacts")
    ap.add_argument("--key-file")
    ap.add_argument("--key-env", default="AURA_KAFKA_SIGNING_KEY")
    ap.add_argument("--url-base", default="")
    ap.add_argument("files", nargs="+")
    args = ap.parse_args()
    if args.key_file:
        text = Path(args.key_file).read_text()
    else:
        text = os.environ.get(args.key_env, "")
    if not text:
        raise SystemExit(f"error: {args.key_env} is empty (or pass --key-file)")
    key = load_key(text)
    public = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    out: list[dict[str, str]] = []
    for raw in args.files:
        path = Path(raw)
        data = path.read_bytes()
        digest = hashlib.sha256(data).digest()
        entry = {
            "target": target_of(path),
            "url": (args.url_base.rstrip("/") + "/" + path.name) if args.url_base else "",
            "sha256": digest.hex(),
            "sig": "ed25519:" + key.sign(digest).hex(),
            "key": "ed25519:" + public,
        }
        Path(str(path) + ".sig.json").write_text(json.dumps(entry, separators=(",", ":")) + "\n")
        out.append(entry)
        print(json.dumps(entry, separators=(",", ":")))
    print(f"public key: ed25519:{public}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
