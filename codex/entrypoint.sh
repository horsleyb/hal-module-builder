#!/bin/sh
set -e
# Seed default config + profile files into ~/.codex without overwriting existing ones.
for f in /home/node/.codex-defaults/*.toml; do
  [ -f "$HOME/.codex/$(basename "$f")" ] || cp "$f" "$HOME/.codex/"
done
exec "$@"
