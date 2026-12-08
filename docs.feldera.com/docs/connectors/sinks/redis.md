# Redis output connector

<p className="preview-note">The Redis connector is in <a href="/feature-maturity">preview</a>.</p>

Feldera allows you to output data from a SQL view to Redis.

- The user configures the Redis connector with a subset of columns that serve as a unique key for the view.
- The connector stores each row from the view in Redis, using the specified columns as the Redis key.

:::warning
You must ensure that the selected columns form a **unique key**. Using a non-unique key can lead to **data loss**.
:::

## Configuration

### Required Transport Parameters

* `connection_string` - Redis connection string.
  The connection string follows the following format:
  `redis[s]://[<username>][:<password>@]<hostname>[:port][/[<db>][?protocol=<protocol>]]`
  This is parsed by the `redis` crate
  (See docs: [Connection Parameters](https://docs.rs/redis/latest/redis/#connection-parameters)).
  Use the `rediss` scheme to connect with TLS. See [TLS](#tls).

### Optional Transport Parameters
* `key_separator` - Separator used to join multiple components into a single key.
  `:` by default.
* TLS parameters. See [TLS](#tls).
* `max_retries` - Maximum number of retries of a batch after its first attempt.
  `10` by default. `0` permits no retry. `null` retries until the write
  succeeds or the pipeline stops. See [Connection and retries](#connection-and-retries).
* `timeout` - Time limit for each network operation, for example `"60s"`.
  `"60s"` by default. The connector waits at most this long to connect, and
  at most this long for each read or write. Redis replies to a batch only
  after it runs the full transaction, so set a value that is longer than your
  largest batch takes.

### Format parameters

> Currently, only the `json` format is supported.

* `key_fields` - A **list** of columns used to form the `key` used in Redis.

## TLS

To connect with TLS, use the `rediss` scheme in `connection_string`, for
example `rediss://cache.example.com:6380/0`. Managed services such as Azure
Cache for Redis, Amazon ElastiCache, and Google Memorystore use TLS when
in-transit encryption is on. Azure Cache for Redis uses port 6380 for TLS.

By default, the connector verifies the server certificate against the system
root certificates. If a private CA signed the server certificate, supply the CA
certificate. If the server requires client certificates (mTLS), supply a client
certificate and its key.

| Parameter                 | Description |
|---------------------------|-------------|
| `ssl_ca_pem`              | A sequence of CA certificates in PEM format. These certificates replace the system root certificates. |
| `ssl_ca_location`         | Path to a file with a sequence of CA certificates in PEM format. These certificates replace the system root certificates. |
| `ssl_client_pem`          | The client certificate chain in PEM format. |
| `ssl_client_location`     | Path to a file with the client certificate chain in PEM format. |
| `ssl_client_key`          | The client private key in PEM format. |
| `ssl_client_key_location` | Path to a file with the client private key in PEM format. |
| `ssl_certificate_chain_location` | Path to a file with more certificates in PEM format. The connector sends them after the client certificate. |

The [Postgres output connector](/connectors/sinks/postgresql#connecting-with-tls--ssl)
uses the same parameters. The Redis connector does not support
`verify_hostname: false`.

Rules:

* The TLS parameters are valid only with the `rediss` scheme.
* Set at most one of the inline parameter and the `_location` parameter for
  each item.
* Set the client certificate and the client key together.
* `ssl_certificate_chain_location` needs a client certificate.
* The connector does not support the `#insecure` fragment of the `redis`
  crate, which turns off the verification of the server certificate. For a
  server with a self-signed or private CA, supply the CA certificate.

:::note
The connector reads the system root certificates each time it opens a
connection, also when `ssl_ca_pem` or `ssl_ca_location` is set. If the system
certificate store has a file that the connector cannot read or parse, the
connection fails, and the error points to that file, not to the configured CA.
:::

Use a [secret reference](/connectors/secret-references) for `ssl_client_key`.
The connector errors and logs do not show the client key, inline or from a
secret reference.

Example with a private CA and a client certificate:

```json
"transport": {
  "name": "redis_output",
  "config": {
    "connection_string": "rediss://10.0.0.5:6378/0",
    "ssl_ca_pem": "${secret:kubernetes:redis-tls/ca.crt}",
    "ssl_client_pem": "${secret:kubernetes:redis-tls/tls.crt}",
    "ssl_client_key": "${secret:kubernetes:redis-tls/tls.key}"
  }
}
```

## Example

Consider a Feldera pipeline with table `t0` and view `v0` as defined
below.

```sql
CREATE TABLE t0 (c0 INT, c1 INT, c2 VARCHAR);

CREATE MATERIALIZED VIEW v0 WITH (
'connectors' = '[
  {
    "transport": {
      "name": "redis_output",
      "config": {
        "connection_string": "redis://127.0.0.1:6379/0",
        "key_separator": ":"
      }
    },
    "format": {
        "name": "json",
        "config": {
          "key_fields": ["c0","c2"]
        }
    }
  }
]'
) AS SELECT * FROM t0;
```

We populate this table with an ad-hoc query as follows:

```sql
INSERT INTO t0 VALUES (1, 1, 'first')
```

The view `v0` will select this row from the table `t0`. This will be pushed to
redis as follows:

Key: `1:first`
Value: `"{\"c0\":1,\"c1\":1,\"c2\":\"first\"}\n"`

### Key

The key is formed by combining the values of the columns specified in the
connector definition via `key_fields`. You may specify a separator used to
form this key by defining the `key_separator` field in the connector definition.

```json
"config": {
  "key_fields": ["c0", "c1"],
  "key_separator": ":"
}
```

The key will be as follows: `c0:c1`

## Connection and retries

The connector writes each batch of updates as one Redis transaction
(`MULTI`/`EXEC`) on one long-lived connection. It opens a new connection only
after an error.

When a write fails because of a network error, a timeout, or a temporary
server state such as `LOADING`, the connector opens a new connection and
writes the batch again:

| Retry  | Wait before the retry                    |
|--------|------------------------------------------|
| 1      | None                                     |
| 2      | 0.5s                                     |
| 3      | 1s                                       |
| 4 to 7 | Twice the previous wait                  |
| 8+     | 32s                                      |

Each wait also has up to 25% random jitter, but no wait is longer than 32s.

A retry is safe: a batch only sets and deletes keys, so to write it again
gives the same result. This is also true when Redis applied the first attempt
but the reply did not arrive.

While retries fail, the connector shows as unhealthy in the pipeline
statistics, with the last error. It shows as healthy again when a subsequent
batch succeeds. The pipeline waits for the connector while it retries.

When the retries are used up, or the error is one that a retry cannot fix,
the connector reports an error and the batch is lost. The connector is not
fault tolerant.
