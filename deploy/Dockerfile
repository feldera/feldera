# AWS_LC_FIPS=1 (the Enterprise images) builds the shared AWS-LC FIPS module,
# which librdkafka and the Rust side of pipelines both link, into
# /opt/aws-lc-fips. Otherwise the directory stays empty.
ARG AWS_LC_FIPS=0

# The AWS-LC FIPS module with the Rust bindings that aws-lc-fips-sys reads.
FROM ubuntu:24.04 AS aws-lc-fips
ARG AWS_LC_FIPS
ENV DEBIAN_FRONTEND=noninteractive
COPY scripts/install-aws-lc-fips.sh /tmp/install-aws-lc-fips.sh
COPY Cargo.lock /tmp/Cargo.lock
RUN set -eu; mkdir -p /opt/aws-lc-fips; \
  if [ "$AWS_LC_FIPS" = "1" ]; then \
    apt-get update --fix-missing; \
    apt-get install -y git cmake build-essential golang-go perl curl ca-certificates libclang-dev; \
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal -c rustfmt; \
    . "$HOME/.cargo/env"; \
    cargo install --locked bindgen-cli@0.73.2; \
    CARGO_LOCK=/tmp/Cargo.lock PREFIX=/opt/aws-lc-fips bash /tmp/install-aws-lc-fips.sh; \
  fi

# librdkafka, built against AWS-LC rather than the system OpenSSL.
#
# This is a separate stage because building AWS-LC needs Go and cmake, and
# neither belongs in the shipped image. Only the installed library crosses over.
FROM ubuntu:24.04 AS librdkafka
ARG AWS_LC_FIPS
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update --fix-missing && apt-get install -y \
  git cmake build-essential pkg-config golang-go \
  libsasl2-dev zlib1g-dev libzstd-dev
COPY --from=aws-lc-fips /opt/aws-lc-fips /opt/aws-lc-fips
COPY scripts/install-librdkafka.sh /tmp/install-librdkafka.sh
# The script reads the librdkafka version from the lockfile, so the library and
# the crate expecting it cannot drift apart. A stale image fails loudly at the
# pkg-config probe rather than building against the wrong version.
COPY Cargo.lock /tmp/Cargo.lock
RUN AWS_LC_FIPS=$AWS_LC_FIPS CARGO_LOCK=/tmp/Cargo.lock PREFIX=/usr/local bash /tmp/install-librdkafka.sh

# The base image contains tools to build the code given that
# we need a Java and Rust compiler to run alongside the pipeline manager
# as of now. This will change later.
FROM ubuntu:24.04 AS base
ENV DEBIAN_FRONTEND=noninteractive

RUN apt update --fix-missing && apt -y dist-upgrade && apt install \
  # pkg-config is how rdkafka-sys locates the librdkafka copied in below
  pkg-config \
  # librdkafka links these; it is built in the stage above, but pipelines are
  # compiled in this image and the linker resolves them here. aws-lc-sys
  # compiles through its cc builder, so neither cmake nor libclang is needed.
  libsasl2-dev zlib1g-dev libzstd-dev build-essential \
  # To install rust
  curl  \
  # For running the SQL compiler
  openjdk-21-jre-headless -y \
  # Install locale-gen
  locales \
  # To add the nodesource debian repository
  ca-certificates gnupg \
  # Otherwise, postgresql_embedded complains when it tries to set timezeone to UTC
  tzdata \
  # Used by pipeline manager to switch runtime versions
  git \
  # Used to set capabilities to the samply profiler
  libcap2-bin

# rclone is used by cloud's sync-checkpoint crate. The Ubuntu package (1.60)
# does not have flags that it uses, for example --max-buffer-memory and
# --gcs-env-auth.
# Not RCLONE_VERSION: rclone reads RCLONE_* variables as flags (here --version).
ARG VERSION_RCLONE=1.75.2
RUN ARCH=`dpkg --print-architecture`; \
  case $ARCH in \
    amd64) SHA256=efbfe852181f7191eb3c9043ed1ab49c9b2d0ba045c61c926a5da111c939ec5c ;; \
    arm64) SHA256=b8ba161d5c837206fad79ff1aabf0a81aa02a5fb164cdbc0ff5db4160aecd278 ;; \
    *) echo "error: no rclone checksum for $ARCH" >&2; exit 1 ;; \
  esac \
  && curl -fsSL -o /tmp/rclone.deb https://downloads.rclone.org/v$VERSION_RCLONE/rclone-v$VERSION_RCLONE-linux-$ARCH.deb \
  && echo "$SHA256  /tmp/rclone.deb" | sha256sum -c - \
  && dpkg -i /tmp/rclone.deb \
  && rm /tmp/rclone.deb \
  && rclone version

# Add AWS RDS bundle to trusted certificate store
RUN curl -sS https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem \
      -o /usr/local/share/ca-certificates/aws-global-rds-bundle.crt
RUN update-ca-certificates

# Set UTF-8 locale. Needed for the Rust compiler to handle Unicode column names.
RUN sed -i -e 's/# en_US.UTF-8 UTF-8/en_US.UTF-8 UTF-8/' /etc/locale.gen && \
  locale-gen

# librdkafka from the stage above. rdkafka-sys links it dynamically, so it has
# to be here both to build pipelines and to run them.
COPY --from=librdkafka /usr/local/lib/librdkafka* /usr/local/lib/
COPY --from=librdkafka /usr/local/include/librdkafka /usr/local/include/librdkafka
COPY --from=librdkafka /usr/local/lib/pkgconfig/rdkafka*.pc /usr/local/lib/pkgconfig/
COPY --from=aws-lc-fips /opt/aws-lc-fips /opt/aws-lc-fips
RUN if [ -d /opt/aws-lc-fips/lib ]; then \
    echo /opt/aws-lc-fips/lib > /etc/ld.so.conf.d/aws-lc-fips.conf; \
  fi \
  && ldconfig \
  # A NEEDED entry for libssl or libcrypto means librdkafka found a system
  # OpenSSL and preferred it over AWS-LC, which is the failure this whole
  # arrangement exists to prevent and is invisible at run time.
  && if readelf -d /usr/local/lib/librdkafka.so.1 | grep -qE 'Shared library: \[lib(ssl|crypto)\.so'; then \
       echo "error: librdkafka links a shared OpenSSL" >&2; exit 1; \
     fi \
  # rdkafka-sys probes for librdkafka this way; failing here beats failing
  # partway through a pipeline compilation.
  && pkg-config --exists rdkafka

USER ubuntu
WORKDIR /home/ubuntu

ENV LC_ALL=en_US.UTF-8
ENV LANG=en_US.UTF-8
ENV LANGUAGE=en_US:en

# This user has the same UID and GID (1000) as the ci user on the machines so it helps with
# permissions when mounting volumes

RUN mkdir -p feldera
COPY --chown=ubuntu Cargo.lock feldera/Cargo.lock
COPY --chown=ubuntu Cargo.toml feldera/Cargo.toml
COPY --chown=ubuntu build/ feldera/build
COPY --chown=ubuntu crates/ feldera/crates
COPY --chown=ubuntu README.md feldera/README.md
RUN mkdir -p feldera/sql-to-dbsp-compiler/lib
# Copy over the rust code and sql-to-dbsp script
COPY --chown=ubuntu sql-to-dbsp-compiler/lib feldera/sql-to-dbsp-compiler/lib
COPY --chown=ubuntu sql-to-dbsp-compiler/temp feldera/sql-to-dbsp-compiler/temp
COPY --chown=ubuntu sql-to-dbsp-compiler/SQL-compiler/sql-to-dbsp feldera/sql-to-dbsp-compiler/SQL-compiler/sql-to-dbsp
# Copy over demos
RUN mkdir -p feldera/demos/sql
COPY --chown=ubuntu crates/pipeline-manager/demos/sql feldera/demos/sql

# Install cargo and rust for this non-root user
COPY --chown=ubuntu rust-toolchain.toml feldera/rust-toolchain.toml
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain $(sed -n 's/^channel *= *"\(.*\)"/\1/p' feldera/rust-toolchain.toml)
# The download URL for mold uses x86_64/aarch64 whereas dpkg --print-architecture says amd64/arm64
RUN arch=`dpkg --print-architecture | sed "s/arm64/aarch64/g" | sed "s/amd64/x86_64/g"`; \
  curl -LO https://github.com/rui314/mold/releases/download/v2.40.4/mold-2.40.4-$arch-linux.tar.gz \
  && tar -xzvf mold-2.40.4-$arch-linux.tar.gz \
  && mv mold-2.40.4-$arch-linux $HOME/mold \
  && rm mold-2.40.4-$arch-linux.tar.gz
ENV PATH="$PATH:/home/ubuntu/.cargo/bin:/home/ubuntu/mold/bin"
ENV RUSTFLAGS="-C link-arg=-fuse-ld=mold -C link-arg=-Wl,--compress-debug-sections=zlib"

# Install Samply for profiling
RUN curl --proto '=https' --tlsv1.2 -LsSf https://github.com/feldera/samply/releases/download/v0.13.2/samply-installer.sh | sh

#
# Build phase to specifically customize for the feldera OSS container
#
FROM base AS release

# Run the precompile phase to speed up Rust compilations during deployment
RUN ./feldera/build/pipeline-manager --bind-address=0.0.0.0 --sql-compiler-path=$HOME/feldera/build/sql2dbsp-jar-with-dependencies.jar --compilation-cargo-lock-path=$HOME/feldera/Cargo.lock --dbsp-override-path=$HOME/feldera --precompile
ENV BANNER_ADDR=localhost
ENTRYPOINT ["./feldera/build/pipeline-manager", "--bind-address=0.0.0.0", "--sql-compiler-path=/home/ubuntu/feldera/build/sql2dbsp-jar-with-dependencies.jar", "--compilation-cargo-lock-path=/home/ubuntu/feldera/Cargo.lock", "--dbsp-override-path=/home/ubuntu/feldera", "--demos-dir", "/home/ubuntu/feldera/demos/sql"]
