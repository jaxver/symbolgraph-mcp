#!/usr/bin/env bash
# Fetch the pinned Potion Code 16M v2 snapshot into a user cache dir.
#
# Prints the model directory on stdout; progress goes to stderr. Every file is
# checked against a pinned sha256 and the script refuses to keep a mismatching
# file. A rerun verifies the existing files and downloads nothing.
#
# The product never downloads at query time: profiles name the directory and
# the loader verifies the same hashes again.
#
# Override the cache root with SYMBOLGRAPH_MODEL_CACHE.
set -euo pipefail

REPO="minishlab/potion-code-16M-v2"
REVISION="e9d2a44ca6a05ac6685f3b23709ea57eb7352d5b"
CACHE_ROOT="${SYMBOLGRAPH_MODEL_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/symbolgraph-mcp/models}"
DIR="$CACHE_ROOT/minishlab--potion-code-16M-v2/$REVISION"

pin_for() {
  case "$1" in
    model.safetensors) echo 75cf7a6c2171b230ad19b1e7d8e0b1aee86da5a02af8e7cacedd9921d227623c ;;
    tokenizer.json) echo 107bbdcbad4bff1d299b7a4c3a2fb17c52890688b7dd0e4c9deab79d3c4f3d45 ;;
    config.json) echo 148e5691a6fcc553437156859701fba017a1ba5d340b170f17e0f3668fb861a7 ;;
    *) echo "no pin for $1" >&2; exit 1 ;;
  esac
}

sha256_of() {
  sha256sum "$1" | awk '{print $1}'
}

mkdir -p "$DIR"

for file in model.safetensors tokenizer.json config.json; do
  path="$DIR/$file"
  pin="$(pin_for "$file")"
  if [[ -f "$path" && "$(sha256_of "$path")" == "$pin" ]]; then
    echo "verified $file" >&2
    continue
  fi
  echo "downloading $file" >&2
  part="$path.part"
  curl -fsSL --retry 3 -o "$part" "https://huggingface.co/$REPO/resolve/$REVISION/$file"
  actual="$(sha256_of "$part")"
  if [[ "$actual" != "$pin" ]]; then
    rm -f "$part"
    echo "sha256 mismatch for $file: expected $pin, got $actual" >&2
    exit 1
  fi
  mv "$part" "$path"
done

printf '%s\n' "$DIR"
