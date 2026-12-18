#!/bin/sh
# Syntax check (bash -n) of bin/demo and every tracked .sh file. No secret.
set -eu
status=0
for f in $( { [ -f bin/demo ] && echo bin/demo; git ls-files '*.sh'; } ); do
	bash -n "$f" || { echo "syntax error: $f"; status=1; }
done
exit $status
