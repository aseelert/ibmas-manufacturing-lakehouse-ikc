#!/bin/sh
# The docs site must build with --strict (broken links, pages missing from the nav), as CI does. No secret.
set -eu
[ -f .env ] || [ ! -f .env.example ] || cp .env.example .env
out=$(mktemp -d)
NO_MKDOCS_2_WARNING=1 .venv/bin/mkdocs build --strict -q -d "$out"
rm -rf "$out"
