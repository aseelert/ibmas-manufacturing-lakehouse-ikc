#!/bin/sh
# Compiles every tracked Python file (syntax only, nothing runs), as CI's compileall does. No secret.
set -eu
git ls-files '*.py' | xargs -r .venv/bin/python -m py_compile
