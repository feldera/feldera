# FIPS 140-3

The container images of the Enterprise edition run their cryptography on FIPS 140-3
validated cryptographic modules. This page lists the modules, shows how to run Feldera in
FIPS mode, and states what FIPS mode covers and what it leaves to the operator.

Feldera uses validated modules, Feldera itself is not a validated module.

## Cryptographic modules

| Module | Version | CMVP certificate | Used by | Used for |
|--------|---------|------------------|---------|----------|
| AWS-LC 4 Cryptographic Module (dynamic) | AWS-LC FIPS 4.3.0 | [#5595](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5595), Level 1 | Control-plane and pipeline binaries, `librdkafka` | TLS and mutual TLS of every Feldera server and client, pipeline certificates, API keys, checksums of programs and binaries |
| Go Cryptographic Module | v1.0.0 | [#5247](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5247), Level 1 | `rclone` | [Checkpoint synchronization](/pipelines/checkpoint-sync) to object storage |

The certificate names AWS-LC FIPS 4.0.0. Version 4.3.0 is a later release of the same
validated branch, which [AWS states](https://github.com/aws/aws-lc/blob/main/crypto/fipsmodule/FIPS.md#validations)
the certificate covers: later commits on the branch leave the module unchanged or fix
security issues found after validation.

Each image ships the module as `/opt/aws-lc-fips/lib/libcrypto-awslcfips4.so.0`, built
from the AWS-LC sources with the options of the security policy. Every Feldera process and
`librdkafka` load this one copy. The module tests its integrity and its algorithms when a
process loads it, and the process does not start if a test fails.

The libraries that connect Feldera to the modules:

| Library | Version | Role |
|---------|---------|------|
| `aws-lc-fips-sys` | 0.14.5 | Rust bindings to the module. It bundles the AWS-LC FIPS 4.3.0 sources, from which the images build the module |
| `aws-lc-rs` | 1.18 | Rust interface to AWS-LC, built with its `fips` feature |
| `rustls` | 0.23 | TLS, in its FIPS mode |
| `rclone` | 1.76.1 | Built with Go 1.27.5 and `GOFIPS140=v1.0.0`, which makes FIPS mode (`GODEBUG=fips140=on`) its default |

## Run Feldera in FIPS mode

Set `fips.enabled` in the [Helm chart values](helm-chart-reference.md#fips) and configure
[HTTPS](https.md):

```yaml
fips:
  enabled: true
# Certificate and key that the Feldera components serve
httpsSecretRef: feldera-https-config
# Private CA that signs a certificate for each pipeline
caSecretRef: feldera-ca-config
# Feldera components authenticate each other with client certificates
mtls:
  enabled: true
```

`fips.enabled` limits Feldera in a few ways, so that the deployment keeps its cryptography
on the validated modules:

| With `fips.enabled: true` | Effect |
|---------------------------|--------|
| The Helm chart requires `httpsSecretRef` | Feldera components exchange no data in plaintext |
| The API server, the compiler server, the Kubernetes runner, the pipelines and their coordinators start with `--fips` | Each one exits unless its TLS uses the FIPS module |
| The Helm chart refuses the [`runtime_version`](/operations/required-domains#custom-runtime-usage-optional) unstable feature | A pipeline on another runtime version builds without the module, and `cargo` downloads its crates with another TLS library |
| The Helm chart refuses `parallelCompilation.sccache.enabled` | `sccache` transfers build artifacts with its own TLS library |
| The Helm chart requires `--fips` in a `codeartifact-token` command of `compilerServer.cargo.config` | `codeartifact-token` exits unless its TLS uses the FIPS module, and it refuses `--no-verify-ssl` |
| The Helm chart refuses `pipeline.allowProfiling` | Profiling uses Linux perf events. Section 6.2 of the AWS-LC [security policy](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5595.pdf) forbids `ptrace`, `gdb`, `strace` and other Linux tracing tools in the operational environment |
| The runner checks the connectors of each pipeline | A pipeline that uses a connector outside the [FIPS list](#connectors) fails to start |

`caSecretRef` and `mtls.enabled` are not required, but they give each pipeline its own
certificate and make the compiler server, the runner and the pipelines admit only
authenticated Feldera components.

### Connectors {#connectors}

:::info
FIPS mode allows only the connectors in the table below. It denies every other connector,
because Feldera has not yet verified that its transport uses only FIPS approved
cryptography. If you need another connector in FIPS mode, contact Feldera support. Support
advises how to run the connector in a FIPS compliant way, or provides a FIPS compliant
alternative in the Enterprise edition.
:::

| Connector | Cryptography |
|-----------|--------------|
| [HTTP input and output](/connectors/sources/http) (`http_input`, `http_output`) | TLS of the pipeline server, using the FIPS module |
| [URL input](/connectors/sources/http-get) (`url_input`) | TLS client, using the FIPS module |
| [Kafka input](/connectors/sources/kafka) and [output](/connectors/sinks/kafka) (`kafka_input`, `kafka_output`) | TLS and mutual TLS through `librdkafka`, using the FIPS module, with the settings below |
| `file_input`, `file_output`, `datagen`, `nexmark` | None |

Connect Kafka connectors with TLS, and authenticate with a
[client certificate](/connectors/sources/kafka#ssl-with-pem-keys) if the broker requires
one. Do not use SASL: its mechanisms (GSSAPI, SCRAM, AWS MSK IAM) compute outside the
module, and the runner does not check for it. By default `librdkafka` also offers the X25519
key exchange and the ChaCha20-Poly1305 cipher, which are not FIPS approved, so restrict both:

```json
"security.protocol": "SSL",
"ssl.curves.list": "SecP384r1MLKEM1024:X25519MLKEM768:SecP256r1MLKEM768:P-384:P-256",
"ssl.cipher.suites": "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384"
```

`ssl.curves.list` lists the key exchange groups from strongest to weakest, so each
connection uses the strongest group that the broker supports. The first three add the
post-quantum ML-KEM to a classical key exchange; a broker without ML-KEM support falls back
to P-384 or P-256. The cipher suites use AES-256, as the
[CNSA 2.0 TLS profile](https://datatracker.ietf.org/doc/draft-becker-cnsa2-tls-profile/)
does.

Post-quantum key exchange needs TLS 1.3, and `ssl.cipher.suites` applies only to TLS 1.2.
With TLS 1.3, `librdkafka` also offers `TLS_AES_128_GCM_SHA256` and
`TLS_CHACHA20_POLY1305_SHA256`, so configure the broker to accept only TLS 1.3 and
`TLS_AES_256_GCM_SHA384` (`ssl.enabled.protocols` and `ssl.cipher.suites` in the Kafka
broker configuration).

## What FIPS mode does not cover

FIPS mode cannot enforce the items below. Each row says what the operator of the deployment
does instead.

| Item | Detail | What to do |
|------|--------|------------|
| Control-plane database | The connection to PostgreSQL uses TLS with the FIPS module when [TLS is configured](helm-chart-reference.md#external-postgresql-tls), but the password proof (SCRAM-SHA-256) is computed outside the module | Configure TLS for the database connection |
| Private Cargo registry | With `--fips`, `codeartifact-token` uses the FIPS module for its HTTPS connections to AWS CodeArtifact and AWS STS. It computes the AWS request signature (Signature Version 4, HMAC-SHA-256) outside the module; the signed request travels inside the TLS connection | Add `--fips` to the [`codeartifact-token` command](private-cargo-registry.md) |
| Rust UDFs | Crates that a UDF adds may bring their own cryptography | Set `pipeline.allowRustUdfs: false`, or allow only UDF crates that do no cryptography or use the FIPS module |
| Compiler server tools | The image holds the crates of the precompiled dependencies. `cargo` and `git` download the crates that a Rust UDF adds, with their own TLS libraries. They do not handle pipeline data | Set `pipeline.allowRustUdfs: false`, or accept non-validated TLS for these downloads |
| Clients | Browsers, the `fda` CLI, the Python SDK and ingress controllers use their own TLS libraries | Use FIPS validated clients and ingress |
| Init containers and sidecars | Containers that you add to pipeline pods are outside Feldera | Set `pipeline.allowInitContainers: false`, or add only containers that do no cryptography or use a FIPS validated module |
| SQL functions | The built-in `MD5` function runs outside the module | Do not use `MD5` to protect sensitive data |
| Debugging tools | Section 6.2 of the AWS-LC security policy forbids `ptrace`, `gdb`, `strace` and other Linux tracing tools in the operational environment. The Helm chart refuses `pipeline.allowProfiling`, but it cannot see tools that you attach yourself | Do not attach debuggers or tracing tools to Feldera containers |
| Operating environment | The certificates list the environments that the laboratories tested: Amazon Linux 2023 on AWS Graviton4, Intel Xeon and AMD EPYC for AWS-LC. Feldera images use Ubuntu 24.04. The CMVP makes no statement about a module in an environment that its certificate does not list | Work with Feldera support on finding a host and image combination that meets your requirements |

## Verify a deployment

Each component logs the state of its TLS at startup:

```bash
kubectl logs -n feldera deploy/feldera-api-server | grep "FIPS is enabled"
kubectl logs -n feldera statefulset/feldera-compiler-server | grep "FIPS is enabled"
kubectl logs -n feldera deploy/feldera-kubernetes-runner | grep -e "FIPS is enabled" -e "FIPS mode"
```

| Log line | Meaning |
|----------|---------|
| `Rustls HTTPS server config: FIPS is enabled for connections.` | The server offers only FIPS approved TLS versions, cipher suites and key exchange groups, all using the FIPS module |
| `Rustls startup default provider: FIPS is enabled for cryptography.` | A pipeline uses the FIPS module for its TLS |
| `FIPS mode: pipelines are allowed to use only these connectors: ...` | The runner enforces the FIPS connector list |

To check the modules inside an image:

```bash
# The AWS-LC module reports its version when it is loaded
kubectl exec -n feldera statefulset/feldera-compiler-server -- \
  grep -a -o -m1 "AWS-LC FIPS [0-9.]*" /opt/aws-lc-fips/lib/libcrypto-awslcfips4.so.0
# rclone reports the Go module and its default mode
kubectl exec -n feldera pipeline-<pipeline-id>-0 -- sh -c \
  'grep -a -o -m1 "GOFIPS140=v[0-9.]*" /usr/local/bin/rclone; grep -a -o -m1 "fips140=on" /usr/local/bin/rclone'
```

The API server and Kubernetes runner images have no shell. A debug container that runs as
their user (65532) and shares the process namespace of the container reads their module
through `/proc/1/root`. It reads a file and traces nothing, so it is not one of the tracing
tools that the debugging row above rules out: the `restricted` profile drops every
capability, `SYS_PTRACE` included, and passes the Pod Security `restricted` level.

- It needs kubectl 1.31 or later, where `--custom` is on by default. Without `--custom`,
  the `restricted` profile requires a non-root user that the `busybox` image does not
  set, and the debug container does not start.
- It needs permission to update `pods/ephemeralcontainers`.
- The debug container stays in the pod spec until the pod is recreated, for example by
  `kubectl rollout restart deployment/feldera-api-server deployment/feldera-kubernetes-runner`.
- In an air-gapped cluster, point `--image` at a mirrored `busybox`.

```bash
echo '{"securityContext": {"runAsUser": 65532, "runAsGroup": 65532}}' > debug-user.json
for component in api-server kubernetes-runner; do
  pod=$(kubectl get pods -n feldera -l feldera.service=feldera-$component -o name | head -1)
  kubectl debug -n feldera -it "$pod" --image=busybox --target=feldera-$component \
    --profile=restricted --custom=debug-user.json -- \
    grep -a -o -m1 "AWS-LC FIPS [0-9.]*" /proc/1/root/opt/aws-lc-fips/lib/libcrypto-awslcfips4.so.0
done
```
