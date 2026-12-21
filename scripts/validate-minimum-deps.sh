#!/usr/bin/env bash
# Fails if the dependency tree holds a crate below its minimum allowed version.
#
# This is for advisories that we fix by keeping a vulnerable version out of the
# tree. Cargo.lock does not stop it from coming back: a dependency that turns on
# a default feature can pull the old version in again with no visible change.
#
# Minimums:
#   cookie 0.18.3  older versions can repeat private cookie nonces in a process
#                  that forks. actix-web and awc pull in cookie 0.16 through
#                  their `cookies` feature, so the workspace turns their default
#                  features off.
#
# This only resolves the lockfile, so it compiles nothing.
set -euo pipefail

MINIMUMS="cookie@0.18.3"

# `(*)` marks a subtree cargo already printed; strip it so entries dedupe.
packages=$(cargo tree --target all --edges normal,build,dev --prefix none --format "{p}" 2>/dev/null |
    sed 's/ (\*)$//' | awk 'NF {print $1, $2}' | sort -u)

failed=""
for minimum in $MINIMUMS; do
    name=${minimum%@*}
    min=${minimum#*@}
    for version in $(echo "$packages" | awk -v n="$name" '$1 == n {sub(/^v/, "", $2); print $2}'); do
        lowest=$(printf '%s\n%s\n' "$version" "$min" | sort -V | head -1)
        if [ "$version" != "$min" ] && [ "$lowest" = "$version" ]; then
            failed="$failed $name@$version"
            echo "error: $name $version is in the dependency tree; the minimum is $min."
        fi
    done
done

if [ -n "$failed" ]; then
    echo
    echo "See the top of scripts/validate-minimum-deps.sh for why. Find what pulls"
    echo "it in with:"
    echo
    for entry in $failed; do echo "  cargo tree -e features -i $entry --target all"; done
    echo
    echo "then turn off that dependency's default features at the workspace root."
    exit 1
fi
