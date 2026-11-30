---
title: Machine-to-machine authentication (workload identity federation)
sidebar_label: Machine-to-machine authentication
sidebar_position: 3
---

# Machine-to-machine authentication (workload identity federation)

A program that calls the Feldera API without a person authenticates with an OIDC
trust or an API key.

| Method | Credential | Lifetime | Who rotates it | Use it when |
|---|---|---|---|---|
| OIDC trust (recommended) | A JWT that the platform of the program issues | The issuer sets it, for example 1 h | The platform | The platform issues OIDC tokens: GitHub Actions, GitLab CI, Kubernetes, Jenkins with a plugin, or an OAuth client |
| API key | A string that starts with `apikey:` | No expiry | You | The platform cannot issue OIDC tokens |

With an OIDC trust, you store no secret. The program gets a short-lived token
from its platform and sends it to Feldera. Feldera accepts the token when a trust
matches it. A tenant admin registers each trust one time.

## Rules specific to Feldera

Feldera checks the signature, `exp`, `nbf`, and `iss` of a token, as other OIDC
services do. These rules are specific to Feldera:

| Rule | Effect |
|---|---|
| The token header has `"alg": "RS256"` and a `kid`. | Feldera rejects other tokens at once. |
| The JWKS of the issuer declares each signing key with `"alg": "RS256"` and `"use": "sig"`. | Feldera ignores other keys. So it rejects all tokens from an issuer whose JWKS omits `alg`, for example Microsoft Entra ID. |
| A trust without an audience pattern accepts any `aud`. | Set an audience unless the subject alone identifies the program. |
| In a subject or audience pattern, `*` matches any sequence of characters, including no characters. | A pattern without `*` must match the full value. |
| An issuer on a private address needs an operator setting. | Refer to [Issuers on a private network](#issuers-on-a-private-network). |

:::warning
Feldera handles a token from its own login provider (`auth.issuer`) as a user
login. Tenant trusts never match such a token. Give programs a different issuer,
or use an [API key](#api-keys).
:::

### Role and tenant

- A trust belongs to the tenant in which an admin creates it.
- A trust grants `read` (the default), `write`, or `admin` to each token that it
  matches.
- When a token matches more than one trust in a tenant, it gets the highest role
  of these trusts.
- When a token matches trusts in more than one tenant, the client selects a
  tenant with the `Feldera-Tenant` header. In `fda`, use `--tenant` or
  `FELDERA_TENANT`. In the Python SDK, use the `tenant` parameter.
- Platform-wide `owner` access comes only from `authorization.ownerTrusts` in
  the Helm values. Refer to [Platform owners](/get-started/enterprise/authentication/roles#platform-owners).

## Create a trust

To create, list, or delete trusts, you need the `admin` role in the tenant, or
the platform `owner` role. This command lets the jobs that run on the `main`
branch of `acme/pipelines` deploy pipelines:

```bash
fda oidc-trust create github-deploy \
  --issuer https://token.actions.githubusercontent.com \
  --subject 'repo:acme/pipelines:ref:refs/heads/main' \
  --audience https://github.com/acme \
  --role write \
  --description "Deploy pipelines from the main branch"
```

The other clients do the same operations:

| Client | Create | List | Delete |
|---|---|---|---|
| `fda` | `fda oidc-trust create` | `fda oidc-trust list` | `fda oidc-trust delete <name>` |
| Python SDK | `create_oidc_trust()` | `list_oidc_trust()` | `delete_oidc_trust()` |
| REST API | [`POST /v0/oidc_trust`](/api/#operation/post_oidc_trust) | [`GET /v0/oidc_trust`](/api/#operation/list_oidc_trust) | [`DELETE /v0/oidc_trust/{name}`](/api/#operation/delete_oidc_trust) |
| Web Console | Your profile, then **Manage OIDC trust** | The same dialog | The same dialog |

Feldera has no operation that changes a trust. To change a trust, delete it and
create it again.

## Send the token

| Client | How it sends the token |
|---|---|
| `fda` | Reads the file in `--oidc-token-file` or `FELDERA_OIDC_TOKEN_FILE` one time for each command. A platform can replace the file between commands. |
| Python SDK | Calls the function in `api_key` before each request. After an HTTP 401, it calls the function again and sends the request one more time. |
| HTTP | Sends the header `Authorization: Bearer <token>`. |

This Python client reads the token file that a platform keeps current:

```python
import os
from pathlib import Path

from feldera import FelderaClient

token_file = Path(os.environ["FELDERA_OIDC_TOKEN_FILE"])
client = FelderaClient(
    "https://feldera.example.com",
    api_key=lambda: token_file.read_text().strip(),
)
```

## Examples

### GitHub Actions

[`feldera/oidc-auth-action`](https://github.com/feldera/oidc-auth-action) gets
the OIDC token of the job and writes it to a file. It replaces the token before
the token expires, and it sets `FELDERA_OIDC_TOKEN_FILE` and `FELDERA_HOST`.

```yaml title=".github/workflows/deploy.yml"
name: Deploy pipelines
on:
  push:
    branches: [main]

jobs:
  deploy:
    runs-on: ubuntu-latest
    permissions:
      contents: read
      id-token: write # Necessary to request the OIDC token.
    steps:
      - uses: feldera/oidc-auth-action@v4
        with:
          host: https://feldera.example.com
      - uses: feldera/fda-install-action@v1
      - run: fda pipelines
```

Pin each action to a commit SHA in production workflows.

| Trust field | Value |
|---|---|
| Issuer | `https://token.actions.githubusercontent.com` |
| Audience | `https://github.com/<owner>`, the GitHub default. The `audience` input of the action requests a different value. |
| Subject | One of the default formats below |

| The job runs for | Default `sub` |
|---|---|
| A push to a branch | `repo:<owner>/<repo>:ref:refs/heads/<branch>` |
| A tag | `repo:<owner>/<repo>:ref:refs/tags/<tag>` |
| A job with an environment | `repo:<owner>/<repo>:environment:<environment>` |
| A pull request | `repo:<owner>/<repo>:pull_request` |

The default subject names the repository and the branch, but not the workflow.
To give access to one workflow only, add `job_workflow_ref` to the subject
template of the repository:

```bash
gh api -X PUT /repos/<owner>/<repo>/actions/oidc/customization/sub \
  --input - <<'JSON'
{"use_default": false, "include_claim_keys": ["repo", "job_workflow_ref"]}
JSON
```

The subject then has the form
`repo:<owner>/<repo>:job_workflow_ref:<owner>/<repo>/.github/workflows/deploy.yml@refs/heads/main`.
Other systems, for example cloud trust policies, can also read `sub`. Examine
them before you change the template.

:::warning
An audience does not limit access to one workflow. Each workflow in a repository
with `id-token: write` can request any audience.
:::

### GitLab CI

GitLab issues an ID token to each job that declares `id_tokens`. GitLab does not
replace the token while the job runs.

```yaml title=".gitlab-ci.yml"
deploy:
  image: registry.example.com/fda:latest
  id_tokens:
    FELDERA_ID_TOKEN:
      aud: feldera-acme
  script:
    - export FELDERA_OIDC_TOKEN_FILE="$(mktemp)"
    - printf '%s' "$FELDERA_ID_TOKEN" > "$FELDERA_OIDC_TOKEN_FILE"
    - fda --host https://feldera.example.com pipelines
```

| Trust field | Value |
|---|---|
| Issuer | `https://gitlab.com`, or the URL of your GitLab instance |
| Audience | The `aud` of the job, `feldera-acme` in this example |
| Subject | `project_path:<group>/<project>:ref_type:branch:ref:<branch>` by default |

### Kubernetes service account

Kubernetes mounts a service account token with a Feldera audience into the pod.
The kubelet replaces the token before it expires.

```yaml title="deployer-pod.yaml"
apiVersion: v1
kind: Pod
metadata:
  name: pipeline-deployer
  namespace: data
spec:
  serviceAccountName: pipeline-deployer
  restartPolicy: Never
  volumes:
    - name: feldera-token
      projected:
        sources:
          - serviceAccountToken:
              path: token
              audience: feldera-acme
              expirationSeconds: 3600
  containers:
    - name: deployer
      image: registry.example.com/fda:latest
      command: ["fda", "pipelines"]
      env:
        - name: FELDERA_HOST
          value: https://feldera.example.com
        - name: FELDERA_OIDC_TOKEN_FILE
          value: /var/run/secrets/feldera/token
      volumeMounts:
        - name: feldera-token
          mountPath: /var/run/secrets/feldera
          readOnly: true
```

| Trust field | Value |
|---|---|
| Issuer | The output of `kubectl get --raw /.well-known/openid-configuration \| jq -r .issuer` |
| Audience | The `audience` of the projected token, `feldera-acme` in this example |
| Subject | `system:serviceaccount:data:pipeline-deployer`. The pattern `system:serviceaccount:data:*` matches all service accounts in the namespace. |

The Feldera manager gets the discovery document and the JWKS of the cluster over
https, without credentials. Managed clusters, for example Amazon EKS, have public
issuers. Many self-managed clusters have an internal issuer. For such a cluster,
refer to [Issuers on a private network](#issuers-on-a-private-network).

### Jenkins

The [OpenID Connect Provider](https://plugins.jenkins.io/oidc-provider) plugin
makes Jenkins an OIDC issuer. By default, the issuer is `<Jenkins URL>/oidc` and
`sub` is the URL of the job. Create an **OpenID Connect id token** credential
with your audience, then bind it in the pipeline:

```groovy title="Jenkinsfile"
pipeline {
  agent any
  stages {
    stage('Deploy') {
      steps {
        withCredentials([string(credentialsId: 'feldera-oidc', variable: 'FELDERA_ID_TOKEN')]) {
          sh '''
            export FELDERA_OIDC_TOKEN_FILE="$(mktemp)"
            printf '%s' "$FELDERA_ID_TOKEN" > "$FELDERA_OIDC_TOKEN_FILE"
            fda --host https://feldera.example.com pipelines
          '''
        }
      }
    }
  }
}
```

Most Jenkins servers are on a private network. Refer to
[Issuers on a private network](#issuers-on-a-private-network).

Without the plugin, store an [API key](#api-keys) as a **Secret text**
credential and bind it to `FELDERA_API_KEY`:

```groovy
withCredentials([string(credentialsId: 'feldera-api-key', variable: 'FELDERA_API_KEY')]) {
  sh 'fda --host https://feldera.example.com pipelines'
}
```

### OAuth 2.0 client credentials

A service with a client ID and a client secret in Okta, Auth0, or Keycloak uses
the client credentials grant. Microsoft Entra ID does not work, because its JWKS
omits `alg`. Refer to [Rules specific to Feldera](#rules-specific-to-feldera).

1. In the identity provider, create a machine-to-machine application.
2. Get one access token for the application. Decode it to read `iss`, `sub`, and
   `aud`. Refer to [Troubleshooting](#troubleshooting).
3. Create a trust with these values. Many providers put the client ID in `sub`.
   Auth0 uses `<client ID>@clients`.
4. In the service, get a token from the token endpoint and write it to a file:

```bash
export FELDERA_OIDC_TOKEN_FILE="$(mktemp)"
curl -s -X POST "$TOKEN_ENDPOINT" \
  -d grant_type=client_credentials \
  -d client_id="$CLIENT_ID" \
  -d client_secret="$CLIENT_SECRET" \
  -d audience=feldera-acme \
  | jq -r .access_token > "$FELDERA_OIDC_TOKEN_FILE"
fda --host https://feldera.example.com pipelines
```

Each provider sets the audience differently. Auth0 takes the `audience`
parameter. Okta and Keycloak set it in the configuration of the authorization
server or the client. Get a new token before the old token expires.

When the service uses the same identity provider as the Web Console, use a
different authorization server with its own issuer URL, for example an Okta
custom authorization server. If you cannot, use an [API key](#api-keys).

## Issuers on a private network

| Trust type | Issuer on a private or loopback address |
|---|---|
| Tenant trust, from `fda`, the Python SDK, the REST API, or the Web Console | Permitted only when the operator sets `authorization.allowInternalTenantTrustIssuers: true` in the Helm values (`FELDERA_ALLOW_INTERNAL_TENANT_TRUST_ISSUERS`) |
| Owner trust, from `authorization.ownerTrusts` | Always permitted |

:::warning
`allowInternalTenantTrustIssuers` applies to all tenants. When it is `true`, each
tenant admin can make the Feldera manager connect to internal addresses. The
issuer uses https in all cases.
:::

## API keys

Use an API key only when the platform cannot issue OIDC tokens.

| Action | How |
|---|---|
| Create | `fda apikey create <name> --role write`, the Python method `create_api_key()`, [`POST /v0/api_keys`](/api/#operation/post_api_key), or your profile, then **Manage API Keys** in the Web Console |
| Send | `fda --auth <key>`, `FELDERA_API_KEY`, the Python parameter `api_key`, or the header `Authorization: Bearer <key>` |
| Rotate | Create a new key, give it to the program, then delete the old key with `fda apikey delete <name>` |

An API key has these limits:

- The key does not expire. It stays valid until you delete it.
- The role is `read` or `write`. To create a key, you need the `write` role.
- The key stays valid when its creator leaves the tenant. Refer to
  [Revoking access](/get-started/enterprise/authentication/roles#revoking-access).

## Troubleshooting

Feldera rejects a token that is not a JWT, or that has a header it does not
accept, at once with a message that names the cause. It rejects all other tokens
with the same HTTP 401 message `Federated token rejected`, after at least 2 s.
For those, the Feldera manager log names the cause.

| Symptom | Cause | Action |
|---|---|---|
| HTTP 401 `Malformed JWT header` or `Malformed JWT: missing iss claim` | The credential is not a JWT, or it has no `iss`. | Make sure that the token file holds only the token. |
| HTTP 401 `Unsupported JWT algorithm ...` | The issuer signs with an algorithm other than RS256. | Set the issuer to sign with RS256, or use an [API key](#api-keys). |
| HTTP 401 `JWT header missing kid` | The token header has no `kid`. | Set the issuer to put `kid` in the header, or use an [API key](#api-keys). |
| HTTP 401 `Federated token rejected` and no log line | No trust names the `iss` of the token. | Compare `iss` in the token with the issuer of the trust. |
| Log: `Federated JWT rejected: no trust relationship matches iss='...' sub='...'` | No trust matches the issuer, subject, and audience. | Copy `sub` from the log into the subject pattern of the trust. |
| Log: `Federated JWKS fetch for issuer '...' failed` | The Feldera manager cannot get the discovery document or the JWKS. | Examine the https certificate, the network path, and [the address rule](#issuers-on-a-private-network). |
| Log: `Federated JWKS fetch for issuer '...' did not complete in time` | The issuer took more than 2 s to answer, and Feldera has no keys for it in its cache. | Send the request again. Feldera continues to get the keys and puts them in its cache. |
| Log: `Federated token for issuer '...' failed verification` | The token expired, or its key or signature is not valid. | Get a new token. Examine the signing keys. |
| HTTP 401 for less than 30 s after the issuer rotates its keys | Feldera gets new keys at most one time in 30 s for each issuer. | Send the request again after 30 s. |
| HTTP 400 `Token matches trust relationships in multiple tenants` | Trusts in more than one tenant match the token. | Set the `Feldera-Tenant` header. |
| HTTP 403 `Token is not trusted in tenant '...'` | No trust in the tenant that `Feldera-Tenant` names matches the token. | Correct the header, or create a trust in that tenant. |
| HTTP 403 for one operation | The role of the trust is too low for the operation. | Create the trust again with a higher role. |

This command shows the claims of a token. It does not check the signature.

```bash
jq -R 'split(".")[1] | gsub("-"; "+") | gsub("_"; "/")
  | . + ("=" * ((4 - length % 4) % 4)) | @base64d | fromjson' \
  "$FELDERA_OIDC_TOKEN_FILE"
```

This command shows the signing keys of an issuer. Each key that signs tokens
shows `"alg": "RS256"` and `"use": "sig"`.

```bash
ISSUER=https://token.actions.githubusercontent.com
curl -s "$ISSUER/.well-known/openid-configuration" \
  | jq -r .jwks_uri | xargs curl -s | jq '.keys[] | {kid, alg, use}'
```
