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
* `max_retries` - Maximum number of retries of a batch, or of the first
  connection, after the first attempt. `10` by default. `0` permits no retry.
  `null` retries until the attempt succeeds or the pipeline stops. See
  [Connection and retries](#connection-and-retries).
* `timeout` - Time limit for each network operation, as a duration string
  such as `"10s"`. `"10s"` by default. The connector waits at most this long
  to connect to Redis. It waits for the reply to a batch for as long as Redis
  is busy: see [Connection and retries](#connection-and-retries).
* `max_transaction_size` - Largest size of one Redis transaction, as a size
  string such as `"256Mi"`. Unset by default, which writes each batch as one
  transaction. When it is set, the connector writes a larger batch as several
  transactions. See [Large batches](#large-batches).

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

### Updates

The pipeline sends a change to a row as a deletion of the old row and an
insertion of the new row. In a batch, the connector writes each key with one
command:

| What the batch does to a key | Command |
|---|---|
| Inserts a row | `SET` |
| Deletes a row and inserts a row, as for an update | `SET` |
| Deletes a row | `DEL`, after every `SET` of the batch |

The connector does not send a `DEL` for a key that the batch also sets,
because the `SET` gives the same result. When `max_transaction_size` splits a
batch, the `DEL` commands go in its last transactions: see
[Large batches](#large-batches).

## Connection and retries

The connector writes each batch of updates as one Redis transaction
(`MULTI`/`EXEC`) on one long-lived connection. It opens a new connection only
after an error, or when the connection was idle for more than 60 seconds,
because a firewall, NAT gateway, or load balancer can drop an idle
connection without notice.

Redis replies to a batch only after it runs the full transaction, which can
take longer than `timeout` for a large batch. When no reply arrives for
`timeout`, the connector sends a `PING` on a new connection:

| `PING` result | What it means | What the connector does |
|---|---|---|
| No answer | Redis is busy, or cannot be reached | Shows as unhealthy and continues to wait |
| Answer | Redis is idle, so the first connection is lost | Retries the batch on the new connection |

When a write fails because of a network error, a lost connection, or a
temporary server state such as `LOADING`, `READONLY` (after a failover), or
`OOM`, the connector opens a new connection and writes the batch again. The
connector also retries the first connection when the pipeline starts.

| Retry  | Wait before the retry                    |
|--------|------------------------------------------|
| 1      | None                                     |
| 2      | 0.5s                                     |
| 3      | 1s                                       |
| 4 to 7 | Twice the previous wait                  |
| 8+     | 32s                                      |

Each wait also has up to 25% random jitter, but no wait is longer than 32s.

Retrying is safe because a batch only sets and deletes keys: writing the same
batch twice leaves Redis in the same state as writing it once. This holds even
when Redis applied the first attempt but its reply was lost.

While the connector waits or retries, its output accumulates in a queue. If
the queue fills up, the pipeline pauses until the connector catches up.
Stopping the pipeline ends any wait immediately.

While retries fail, the connector shows as unhealthy in the pipeline
statistics, with the last error. It shows as healthy again once Redis responds.

When the retries are used up, or the error is one that a retry cannot fix,
such as a wrong password or a TLS certificate that is not trusted, the
connector reports an error and the batch is lost. At startup, such an error
stops the pipeline at once. The connector is not fault tolerant.

### Large batches

Redis 7.4 and later limit the size of a transaction. If the commands that a
transaction queues are larger than the server's `client-query-buffer-limit`
(1 GiB by default), Redis closes the connection and discards the transaction.
A large batch, such as the first output of a backfill, can be larger than this
limit. Redis counts each `SET` as the length of its key and value plus 27
bytes, and each `DEL` as the length of its key plus 19 bytes. Redis versions
before 7.4 do not apply this limit to transactions.

When the connector starts, it reads `client-query-buffer-limit` with
`CONFIG GET`. This changes what happens when a batch that is larger than the
limit loses its connection:

| `CONFIG GET` | What the connector does |
|---|---|
| Answered | Does not retry the batch. It reports an error that gives the size of the batch and the limit, and the batch is lost. |
| Refused, for example because the user cannot run `CONFIG` | Retries the batch, as after any lost connection, and each retry fails the same way. The error gives the size of the batch. |

To write such a batch, do one of these:

* Raise `client-query-buffer-limit` on the Redis server, for example with
  `CONFIG SET client-query-buffer-limit 2gb`. Each batch stays one
  transaction.
* Set `max_transaction_size` below the server's limit, for example `"256Mi"`.
  The connector then writes a batch that is larger as a sequence of
  transactions, each not larger than `max_transaction_size`.

With `max_transaction_size`, a batch no longer reaches Redis all at once:

| | Without `max_transaction_size` | With `max_transaction_size` |
|---|---|---|
| What a reader can see | All of a batch, or none of it | A part of a batch, while the connector writes it |
| A key that the batch updates | Changes from the old value to the new value | Changes from the old value to the new value, and is never missing between two transactions, because the batch sends no `DEL` for it (see [Updates](#updates)) |
| A key that the batch deletes | Deleted with the rest of the batch | Deleted in the last transactions of the batch, after all its sets |
| A failed transaction | The batch is lost | Redis keeps the earlier transactions of the batch, and the rest of the batch is lost. The error says how many updates Redis applied. |
| A retry | Writes the batch again | Writes again only the transaction that failed |

An update that is larger than `max_transaction_size` gets a transaction of its
own.
