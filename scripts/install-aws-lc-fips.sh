#!/usr/bin/env bash
# Builds the AWS-LC FIPS module as a shared library and installs it under $PREFIX.
#
# Enterprise builds link this install rather than compile the module themselves:
# aws-lc-fips-sys adopts it through AWS_LC_FIPS_SYS_SYSTEM_DIR, and
# install-librdkafka.sh with AWS_LC_FIPS=1 links librdkafka against it, so a
# pipeline process loads one copy of the module for Rust and Kafka alike.
#
# The AWS-LC commit is the one that aws-lc-fips-sys in the lockfile bundles.
# The install generates the Rust bindings that aws-lc-fips-sys reads, and these
# only match what aws-lc-rs expects when both sides come from the same release.
#
# Needs cmake, go, perl, a C compiler, libclang, bindgen-cli and rustfmt.
set -euo pipefail

PREFIX="${PREFIX:-/opt/aws-lc-fips}"

script_path="${BASH_SOURCE[0]:-$0}"
repo_root=$(cd "$(dirname "$script_path")/.." 2>/dev/null && pwd) || repo_root="."
lockfile="${CARGO_LOCK:-$repo_root/Cargo.lock}"

aws_lc_fips_sys_version=""
if [ -f "$lockfile" ]; then
    aws_lc_fips_sys_version=$(grep -A1 'name = "aws-lc-fips-sys"' "$lockfile" |
        grep '^version' | sed 's/version = //; s/"//g')
fi

# Checked-in source identity per aws-lc-fips-sys version. Fetching by commit OID
# rather than by tag means a retargeted upstream ref cannot change what gets
# built. A crate bump in the lockfile fails here until the new release is
# reviewed and its commit added.
case "$aws_lc_fips_sys_version" in
    # AWS-LC FIPS 4.3.0 on the 4.x branch (fips-2025-09-12-lts), which NIST
    # certificates #5595 (dynamic) and #5596 (static) cover.
    0.14.5) aws_lc_commit="7b7946806835dd6cff5039c55bc5dd0fcd92efbe" ;;
    *)
        echo "error: no pinned AWS-LC commit for aws-lc-fips-sys ${aws_lc_fips_sys_version:-<none in $lockfile>}." >&2
        echo "Review the AWS-LC FIPS release that aws-lc-fips-sys bundles and add its" >&2
        echo "commit OID to this script." >&2
        exit 1
        ;;
esac

echo "AWS-LC FIPS $aws_lc_commit (aws-lc-fips-sys $aws_lc_fips_sys_version), prefix $PREFIX"

for tool in cmake git go perl cc bindgen rustfmt; do
    command -v "$tool" >/dev/null || { echo "error: $tool is required." >&2; exit 1; }
done

jobs="${JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git init -q "$work/aws-lc"
git -C "$work/aws-lc" fetch -q --depth 1 https://github.com/aws/aws-lc.git "$aws_lc_commit"
git -C "$work/aws-lc" checkout -q --detach FETCH_HEAD
resolved=$(git -C "$work/aws-lc" rev-parse HEAD)
if [ "$resolved" != "$aws_lc_commit" ]; then
    echo "error: github.com/aws/aws-lc delivered $resolved, expected $aws_lc_commit." >&2
    exit 1
fi

# -DFIPS=1, -DBUILD_SHARED_LIBS=ON and RelWithDebInfo are the build of the security
# policy of certificate #5595; the other options change only packaging and bindings.
# ENABLE_PRE_SONAME_BUILD=OFF names the libraries libcrypto-awslcfips4.so.0 and
# libssl-awslcfips4.so.0, which executables record as NEEDED, and adds the
# libcrypto.so, libssl.so and pkg-config links under the OpenSSL names that
# aws-lc-fips-sys and librdkafka look for. ENABLE_SYMBOL_VERSIONING tags every
# symbol AWS_LC_FIPS4_*, so in a process that also loads the system OpenSSL
# (pipelines do, through libsasl2) each call binds to the library it was linked
# against.
cmake -S "$work/aws-lc" -B "$work/build" \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DCMAKE_INSTALL_LIBDIR=lib \
    -DFIPS=1 \
    -DBUILD_SHARED_LIBS=ON \
    -DENABLE_PRE_SONAME_BUILD=OFF \
    -DENABLE_SYMBOL_VERSIONING=ON \
    -DGENERATE_RUST_BINDINGS=ON \
    -DBUILD_TESTING=OFF \
    -DBUILD_TOOL=OFF >"$work/configure.log" 2>&1 || {
        echo "error: AWS-LC configure failed." >&2
        tail -30 "$work/configure.log" >&2
        exit 1
    }
if ! cmake --build "$work/build" --parallel "$jobs" >"$work/build.log" 2>&1; then
    echo "error: AWS-LC build failed." >&2
    tail -40 "$work/build.log" >&2
    exit 1
fi
cmake --install "$work/build" >"$work/install.log" 2>&1

for file in lib/libcrypto-awslcfips4.so.0 lib/libssl-awslcfips4.so.0 lib/libcrypto.so \
    include/openssl/base.h share/rust/aws_lc_bindings.rs; do
    [ -e "$PREFIX/$file" ] || { echo "error: AWS-LC did not install $file." >&2; exit 1; }
done
if command -v readelf >/dev/null &&
    ! readelf -V --wide "$PREFIX/lib/libcrypto-awslcfips4.so.0" | grep -q 'Name: AWS_LC_FIPS4_'; then
    echo "error: $PREFIX/lib/libcrypto-awslcfips4.so.0 has no AWS_LC_FIPS4 symbol versions." >&2
    exit 1
fi

echo "installed AWS-LC FIPS to $PREFIX"
