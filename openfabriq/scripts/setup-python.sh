#!/bin/sh
# Prepares a fresh checkout: a virtualenv at .venv (ignored by git, the one bin/demo and the dbt wrapper
# look for) with the requirement files given as arguments, e.g. requirements.txt requirements-docs.txt. No secret.
set -eu
python3 -m venv .venv
for req in "$@"; do
	.venv/bin/pip install --quiet --disable-pip-version-check -r "$req"
done
