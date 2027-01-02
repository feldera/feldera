---
pagination_next: null
pagination_prev: null
---

# Changelog

[Release notes](https://github.com/feldera/feldera/releases/) for the Open
Source edition can be found on github.

## Unreleased

- Incompatible change (SQL): `SPLIT` of an empty string with an empty
  delimiter now returns an empty array.  Before, it returned an array with
  one empty string.  The other results of `SPLIT` do not change.

- Incompatible change (SQL): a cast of a string, or of a `VARIANT` that
  holds a string, to `DECIMAL` now rounds correctly when the string has more
  than 38 significant digits
  ([#8550](https://github.com/feldera/feldera/issues/8550)).  The extra
  digits were ignored before:
  `CAST('20000000000000000000000000000000000000.6' AS DECIMAL(38, 0))`
  gave `20000000000000000000000000000000000000` and now gives
  `20000000000000000000000000000000000001`.  A value that rounds out of
  range is now an error, or `NULL` with `SAFE_CAST`.  A pipeline that
  resumes from a checkpoint of an older version keeps the old values, and a
  later delete or update of such a row leaves wrong rows in its views or
  stops the pipeline.  If your program casts such strings, clear the storage
  of the pipeline when you move it to this version, and clear the tables
  that its output connectors write.

- Incompatible change (REST API, HTTP input connector): the pipeline now
  refuses an `/ingress` request when input to the table stays on hold for
  about 20 seconds and the pipeline accepted no data from the request.
  Input is on hold while the pipeline or the connector is paused, while the
  pipeline bootstraps, and while the input buffer of the connector is full.
  The answer is `429 Too Many Requests` with the error code
  `IngressPaused`, and it is safe to
  [send the request again](/connectors/sources/http#input-on-hold).  Before,
  the pipeline held the request with no limit: the API server answered 503
  after 30 seconds, and the pipeline applied the data later
  ([#8233](https://github.com/feldera/feldera/issues/8233)).  A client that
  sends data while input can be on hold for more than 20 seconds must now
  send the request again after a 429.  The Python SDK does this
  automatically.  A pipeline that runs an older runtime version keeps the
  old behavior.  The API server also no longer limits the time of an
  `/ingress` request to 30 seconds.  Before, a request whose upload took
  longer got `503 Service Unavailable`, and the pipeline still applied the
  data.  The API server now gives up on a request only when, for 30 seconds,
  the pipeline takes no data of the request and does not answer.

- Behavior change (SQL): `%` and `MOD` with a `REAL` or `DOUBLE` operand
  compute a floating point value. The operands were converted to `DECIMAL`
  before.
  - The type of the result is `REAL` or `DOUBLE` instead of `DECIMAL`.
  - Modulus by zero returns `NaN` instead of a runtime error.

- Incompatible change (SQL): the columns that `UNNEST` creates have names in
  lower case: `key` and `value` for a map, and `ordinality` for `WITH
  ORDINALITY` ([#8742](https://github.com/feldera/feldera/issues/8742)).  The
  names were in upper case, so a program could use them only in quotes.
  - Remove the quotes from `"KEY"`, `"VALUE"`, and `"ORDINALITY"`.
  - The columns of a `SELECT *` view have the new names in its output.
  - If another table in the query has a column with the same name, write the
    name of the table in front of the column, e.g., `t.value`.
  - If the array holds `ROW` values that have a field `ordinality`, give new
    names to all columns, e.g., `UNNEST(a) WITH ORDINALITY AS t(x, y, pos)`.

- Incompatible change (SQL): the offset of a `ROWS` window frame must be an
  integer ([#8728](https://github.com/feldera/feldera/issues/8728)).  Other
  offsets, such as `INTERVAL '1' DAY`, `TRUE`, or `1 + 0.5`, are now errors.

- Behavior change (SQL): `SIGN` of a `DECIMAL` value has type `DECIMAL(1, 0)`
  instead of the type of its argument, which cannot always hold 1 or -1.

- Behavior change (SQL): the result of `ROUND` and `BROUND` of a
  `DECIMAL(p, s)` value has a different type, because rounding can add a
  digit.
  - `ROUND(value)` has type `DECIMAL(p, 0)`, like `CEIL` and `FLOOR`.
  - `ROUND(value, digits)` and `BROUND(value, digits)` have type
    `DECIMAL(p + 1, s)`, or `DECIMAL(38, s)` if `p` is 38.

- Behavior change (SQL): `TRUNC` of a signed integer has the type of its
  argument, like `TRUNCATE`. The type was `DOUBLE`.

- Behavior change (SQL): `DATEDIFF(HOUR, left, right)` of `TIMESTAMP` values
  is an error; it ignored the time of the values. Use `TIMESTAMPDIFF`.

- Behavior change (SQL): `BROUND` of a `REAL` or `DOUBLE` value is an error;
  it ignored the fraction of the value. Cast the value to `DECIMAL` first.

- Behavior change (SQL): a `ROW` type or a user-defined type with field names
  that differ only in case, such as `ROW("a" INT, "A" INT)`, is an error.

- Behavior change (SQL): the size of a `SESSION` window must be positive and
  cannot depend on `NOW()`, like for `TUMBLE` and `HOP`.  Any other size is an
  error.

- Behavior change (SQL): a `CAST` to `TIMESTAMP` of a constant string that is
  not a valid timestamp, such as `'2025-02-30 10:00:00'`, is a runtime error,
  like the same `CAST` of a column.  The result was another timestamp.

- Behavior change (SQL): `POWER(1, NaN)` is `1`.  It was `NaN`.

- Behavior change (SQL): `VAR_POP`, `VAR_SAMP`, `STDDEV_POP`, `STDDEV_SAMP`,
  `COVAR_POP`, `COVAR_SAMP`, `REGR_SXX`, and `REGR_SYY` over floating point
  values are `NaN` when one of the values is an infinity or `NaN`.  They could
  be `0` or an infinity.  `VAR_SAMP`, `STDDEV_SAMP`, and `COVAR_SAMP` of one
  row are still `NULL`.

- Behavior change (SQL): `ARG_MIN` and `ARG_MAX` return `NULL` when all the
  compared values are `NULL`.  They returned the value of one of the rows.

- Behavior change (SQL): the windows of `HOP` always start at a multiple of
  the slide and contain the timestamps of their rows.  When the size was not
  a multiple of the slide, the windows started at other times.  A row in a
  gap between windows no longer produces a result.

- Behavior change (SQL): `SUM` and `AVG` over `REAL` values add the values
  as `DOUBLE`.  The type of the result is still `REAL`, but the last digits
  can be different.

- Behavior change (SQL): a window frame with `EXCLUDE` is an error for all
  window functions. `FIRST_VALUE`, `LAST_VALUE`, and aggregates over a whole
  partition ignored the clause. `EXCLUDE NO OTHERS`, the default, is accepted.

- Behavior change (SQL): `TIMESTAMPADD` of milliseconds, microseconds, or
  nanoseconds to a `DATE` has type `TIMESTAMP`. The type was `DATE`, which
  lost the time.

- Behavior change (SQL): comparisons between `DECIMAL` values with different
  types [do not round the values](/sql/comparisons#comparing-numbers). A value
  with too many digits for the common type causes a runtime error.

- A support bundle with `no_user_data` now has `logs.txt`. Before, the option
  left out the log. The pipeline log lines at the debug level that give the
  text of an error, a panic message, or a value that a connector keeps out of
  the other levels now have the target `feldera_user_data`. This text can quote
  pipeline data. The option removes these lines. For a pipeline whose runtime
  is older than v0.402.0, it removes all lines of the pipeline and keeps the
  lines of the manager. The logs endpoint has the same filter for a snapshot
  (`follow=false&no_user_data=true`). A `logging` filter for one module, such
  as `dbsp_connectors=debug`, no longer selects the lines with the new target:
  use `debug`, or add `feldera_user_data=debug`.

- Output connector status now includes a `record` field when an error quotes
  rows from a failed Postgres statement, an oversized CSV or JSON record,
  a JSON record with a very large weight, or a duplicate index key and its
  updates. The static Avro encoder also marks out-of-range numbers and
  non-string map keys that it quotes. A support bundle with `no_user_data`
  replaces the whole message in `stats.json` and removes the `record` field.
  The pipeline logs the text of these errors only at the debug level, on a
  line with the target `feldera_user_data`.
  If a Postgres statement causes a lost transaction, `record` includes the
  server reason.

- Behavior change (Redis output connector): the connector now keeps one
  connection open and retries a failed batch, for about 2 minutes by default.
  Before, the batch was lost at once.  While it retries, the pipeline can
  stall.  The new settings `max_retries` and `timeout` control this.  See
  [Connection and retries](/connectors/sinks/redis#connection-and-retries).

- Behavior change (SQL): `DISTINCT` in the window functions `FIRST_VALUE`,
  `LAST_VALUE`, `LAG`, and `LEAD` is an error also with `IGNORE NULLS` or
  `RESPECT NULLS`; it was ignored.

- Behavior change (SQL): a window that refers to a named window, such as
  `SUM(x) OVER (w ROWS CURRENT ROW)`, uses its own frame. The frame was
  ignored. If `w` refers to another named window, the `PARTITION BY` and
  `ORDER BY` of that window are not ignored anymore.

- Behavior change (time zones): `CONVERT_TIMEZONE` and the casts and literals
  of `TIMESTAMP WITH TIME ZONE` with a zone name use the IANA time zone
  database 2026f instead of 2025b.
  - `America/Vancouver`, `America/Edmonton`, `America/Winnipeg`,
    `Africa/Casablanca` and the zones that follow them were an hour off since
    autumn 2026.
  - Every zone with daylight saving time had no summer time from the year 2100
    on.
  - `EST5EDT`, `CST6CDT`, `MST7MDT` and `PST8PDT` can give other times before
    1967. They follow the rules of the United States, and no longer the local
    ones of New York, Chicago, Denver and Los Angeles.
  - A view keeps the rows that it computed before the upgrade. Recompute it
    from its inputs if it has such a time.

- Rust UDFs: the conversions of `Timestamp`, `TimestampTz`, `Date` and `Time`
  to and from `chrono` types, such as `to_dateTime` and `from_date`, are
  deprecated, because `chrono` is no longer maintained. Use `to_jiff` and
  `from_jiff`, which have the types of the [`jiff`](https://docs.rs/jiff)
  crate.

- Breaking change (preprocessors): the dates, times and timestamps of a
  `VariantValue` are `jiff::civil` types instead of `chrono` types. A
  preprocessor that reads one, such as `kafka_timestamp`, must use the new
  type.

- Breaking change (Rust client): the times in the responses of the
  `feldera-rest-api` crate are `feldera_datetime::DateTime` values in UTC
  instead of `chrono::DateTime<Utc>`. The JSON of the REST API is the same.

- Rust API change (`feldera-types` and `feldera-adapterlib` crates): public
  fields and functions that had `chrono::DateTime<Utc>`, such as
  `CompletedWatermark` and `Watermark::new`, have `jiff::Timestamp`.
  `DevTweaks.now_offset` has `feldera_datetime::DateTime`. The JSON is the
  same.

- PostgreSQL output connector: a pipeline pod that died during a network
  partition left a session that stayed idle in a transaction and kept its row
  locks, so the restarted pipeline waited for them, for 15 minutes or more
  ([#8307](https://github.com/feldera/feldera/issues/8307)). The connector now
  sends `SET LOCAL lock_timeout` and `SET LOCAL idle_in_transaction_session_timeout`
  in one statement after `BEGIN` of each batch transaction. Two new fields set
  them: `lock_timeout`, which defaults to `"30s"`, and
  `idle_in_transaction_timeout`, which defaults to `"5m"`. The server ends the
  session of a dead pod after the idle limit, and a statement that waits longer
  than `lock_timeout` for a lock fails with `55P03`, which the connector writes
  again. `SET LOCAL` replaces a value from the server configuration, from
  `ALTER ROLE` or `ALTER DATABASE`, and from the `options` of the URI. If you set
  `lock_timeout` in the URI `options` or with `ALTER ROLE`, put the value in the
  connector field, or set the field to `"0s"`. A field set to `"0s"` sends no
  setting, so the value of the session applies, and with both fields at `"0s"`
  the connector sends no extra statement. A worker thread that encodes for
  longer than the idle limit between two flushes loses its transaction and
  writes the batch again, which drops its part of the batch when
  `max_retries` is `0`. Raise `idle_in_transaction_timeout` for a pipeline that
  encodes for that long.
  A lock timeout uses one attempt of `max_retries`; before, a wait for a lock
  used none. With a finite `max_retries`, keep
  `(max_retries + 1) × lock_timeout` longer than `idle_in_transaction_timeout`
  (with the defaults, a `max_retries` of 10 or more), or set a shorter
  `idle_in_transaction_timeout`. Otherwise a restarted pipeline can drop the
  batch before the server ends the session of the dead pod.

- Behavior change (PostgreSQL output connector): the connector now waits at
  most 5 minutes for PostgreSQL to respond to a login, a statement, or a
  `COMMIT`. Before, it waited indefinitely, for example 15 minutes or more
  when a pooler lost its connection to the server while a `COMMIT` was in
  flight ([#8307](https://github.com/feldera/feldera/issues/8307)). When a
  statement times out, the connector cancels it and writes the batch again
  through a new connection. The new `response_timeout` field sets the limit,
  and `"0s"` disables it. Set a longer limit if a statement or a `COMMIT` on
  the table can take more than 5 minutes, or if the server uses synchronous
  replication. See
  [Calls that hang](/connectors/sinks/postgresql#calls-that-hang).

- Behavior change (SQL): a view declared with `DECLARE RECURSIVE VIEW` is
  always [`DISTINCT`](/sql/recursion#semantics), even when the program does
  not use it recursively.  Before, a view that was not used recursively
  could contain duplicate rows.

## v0.401.0

- Enterprise images: the API server, Kubernetes runner, pipeline executor and
  compiler server images move from Ubuntu to Wolfi base images.
  - The API server and Kubernetes runner images have no shell and run as user
    65532 instead of root. `kubectl exec` into them no longer works; the
    [FIPS page](/get-started/enterprise/fips) shows how to check their
    cryptographic module with a debug container.
  - The API server drains its connections before it stops only on Kubernetes
    1.30 or later, where its pre-stop hook uses the kubelet's sleep action. On
    older clusters a rolling upgrade can fail requests that reach an API
    server pod while it stops.
  - Downgrade: pipelines compiled by this version or later do not start on the
    pipeline executor of an earlier version. After a downgrade, compile them
    again with the earlier version, for example with `fda update-runtime
    <pipeline>` or the
    [`/update_runtime`](/api/#operation/post_update_runtime) endpoint.
    Pipelines compiled before the upgrade keep running after it and after a
    downgrade.

- Behavior change (Kafka input connector): a fault-tolerant pipeline that
  resumes from a checkpoint whose Kafka offsets are no longer in the topic
  now fails to start, as
  [documented](/connectors/sources/kafka#tolerating-missing-data-on-resume),
  unless `resume_earliest_if_data_expires` is true. Before, the connector
  started without an error and skipped to the end of each such partition, so
  it lost records, including records still in the topic
  ([#8419](https://github.com/feldera/feldera/pull/8419)). The error names
  the partition and says if retention deleted the records or if the topic
  may have been deleted and created again. A checkpoint from another shard,
  or with more partitions than the topic has, now also stops the pipeline
  from starting. A partition added to the topic after the checkpoint is read
  from its earliest offset.

## v0.400.0

- Pipeline status: `connector_stats` in `deployment_runtime_status_details`
  now lists the connectors that have a fatal error (`failed`) and the
  connectors that are unhealthy (`unhealthy`).  Before, a connector could
  stop while the pipeline status stayed `Running`, and only the status of
  that connector showed the problem
  ([#8400](https://github.com/feldera/feldera/issues/8400)).

- Delta Lake input: a `filter` or `snapshot_filter` on a `REAL` or `DOUBLE`
  column now reads the same rows as the same condition in SQL. Before, a
  condition such as `x > 100` or `x < 10` could drop a row where `x` is NaN,
  because the Delta log and Parquet statistics leave NaN out of a column's
  min and max ([#8086](https://github.com/feldera/feldera/issues/8086)). A
  condition such as `x = 50` could also read a NaN in a data file whose
  other values are all 50 as 50. Now a condition on a `REAL` or `DOUBLE`
  column skips no data files. Conditions on other columns still skip files.
  A multihost snapshot that resumes from a checkpoint of an older version
  continues to skip files as that version did, so that all of the hosts
  divide the same files.

- Iceberg input connector: after a restart during the initial snapshot, the
  connector continues after the last group of data files that it read. See
  `snapshot_chunk_size`. An older version refuses such a checkpoint. A version
  before v0.393.0 reads the whole snapshot again, and the rows read before the
  checkpoint appear twice.

## v0.399.0

- Delta Lake input connector: the connector can now read a table from a
  [Delta Sharing](/connectors/sources/delta#delta-sharing) server that offers
  the directory-based access mode.  Set `uri` to
  `delta-sharing://<share>.<schema>.<table>` and `delta_sharing_endpoint` to
  the URL of the server.  The connector authenticates with a bearer token,
  with an OIDC token that it reads from a file, or with a client certificate
  (OAuth with mutual TLS, RFC 8705).  The table can be in Amazon S3, Azure
  Blob Storage, or Google Cloud Storage.

- Behavior change (logs, pipeline manager): the log of the pipeline manager
  no longer holds the content of records at the `info` level and above. A
  failed request to a pipeline shows the URL without its query string, which
  can hold an ad hoc query. A fatal error of a pipeline shows its error code.
  The API does not change: the status of a pipeline has its fatal error.

- Output connectors: a pipeline that stops while a checkpoint waits for an
  output connector no longer completes that checkpoint if the stop cuts the
  output short. Before, an output connector that gave up a write because of
  the stop, for example after a fatal error, still counted the write as
  done. The pipeline then completed the checkpoint, and did not send that
  output again after the restart
  ([#8218](https://github.com/feldera/feldera/issues/8218)). Now the
  pipeline does not complete the checkpoint, so it starts again from the last
  completed checkpoint, if there is one, and produces the output since then
  again. This also applies to a distributed Delta Lake output connector in a
  multihost pipeline when the host of its leader stops first.

- Behavior change (logs): the log of a pipeline no longer holds the content
  of records at the `info` level and above.

  | Log line | Before | Now |
  |---|---|---|
  | Parse error of an input connector | The text of the parser, the field and the invalid input | The connector and the event number |
  | Encode error of an output connector | The text of the encoder | The connector |
  | Error of a file, URL, Redis, S3, Delta Lake, Iceberg, Postgres or DynamoDB connector, of an output postprocessor, or of an ad hoc query | The error text | The connector, what failed and the kind of an I/O error. The error texts of Kafka, NATS, S2, Pub/Sub, HTTP, clock, datagen and Nexmark connectors stay |
  | Error of checkpoint storage or of an object store | The error text | The kind of the error |
  | Panic, for example a SQL runtime error | The panic message, which can quote a value | The location in the Rust code. For a SQL runtime error, also the SQL position and the error without its values, for example `line 3 column 12: Cannot convert [value withheld] to INTEGER` |
  | Error response of `/ingress`, of an ad hoc query, of a connector command, or for an invalid parameter | The full text | The number of parse errors, or the kind of the error |
  | Resume from a checkpoint | The recent error texts and the stored position of each connector | The numbers of the errors, and the names of the connectors with a position |

  The API does not change. The status of a connector has its most recent
  errors, and the response of a request has its error. At the `debug` level
  (for example `"logging": "debug"` in the runtime configuration), the log
  also has the start of each of these texts, cut to 512 bytes. Set this level
  only where the log can hold pipeline data.

- Bug fix (Python SDK): `listen(...).to_pandas()` and `foreach_chunk` failed with
  `OutOfBoundsDatetime` for a `DATE` or `TIMESTAMP` value before 1677 or after
  2262, such as `9999-12-31 23:59:59`, and lost the whole chunk.  The
  DataFrame columns for `DATE` and `TIMESTAMP` now have the type
  `datetime64[us]`, not `datetime64[ns]`, so all values from year 1 to 9999
  convert ([#8371](https://github.com/feldera/feldera/issues/8371)).  Code
  that compares these columns with `datetime64[ns]` values needs the unit
  `us`.

- Connectors: a parse error in the connector status now has a `record` field
  with the input record that the error quotes.  `message` still contains the
  same text.  The quoted record is now at most 4096 bytes long in the
  status, in the log, and in the error response of HTTP ingress; before, most
  formats quoted the whole record.  When a message is too long for the status,
  the pipeline now shortens the text around the record and keeps the record
  whole.

- Use the new support bundle option `no_user_data` (`fda support-bundle --no-user-data`)
  when connector errors can quote data records (rows that the pipeline reads or
  writes). In `stats.json`, it replaces the whole message of each parse error
  and each encode error with `Message removed because no_user_data is true.`
  It does the same for a transport error, a fatal error, or a health description
  that quotes a record. It removes the `record` field from each error whose
  message it replaces. Other transport errors, fatal errors, and health
  descriptions keep their text. They can contain values that an external system
  reports, such as a database error. The option leaves out the log. The manifests
  keep only the HTTP status of a failed step. The option applies to the data
  that this download collects and the data that the manager collected earlier.
  An older Feldera instance ignores the option. `fda` and the Python SDK then
  stop with an error and do not save the bundle.

- HTTP ingress no longer stops at 100 tables. Before, the first push to a
  table, for each format, took one of the pipeline's 100 API connection slots
  and kept it until the pipeline stopped. The first push to the 101st table
  then failed with `429 ApiConnectionLimit`, and so did each new `/egress`
  request. HTTP ingress now takes no slot.

- Behavior change (logs, connectors): the log lines of the Delta Lake,
  Iceberg, S3, HTTP output, Postgres and DynamoDB connectors at the `info`
  level and above no longer show values of the data: timestamp bounds, data
  file paths, query plans, rejected rows and keys. A Postgres error shows its
  SQLSTATE code. The `debug` level has the detail, cut to 512 bytes. The
  Delta Lake connector also no longer shows the credentials of its `uri` in
  the log. With `verbose: 1`, the Delta Lake input connector logs the table
  version and the number of actions of each log entry at `info`, and the
  start of each action at `debug`. Before, it logged the full entry at
  `info`.

## v0.398.0

- Behavior change (output connectors): when a pipeline with the
  `exactly_once` fault tolerance model starts again and replays its journal,
  output connectors now send the replayed output without the
  [output buffer](/connectors#configuring-the-output-buffer), one batch for
  each transaction. Before, the buffer could cancel a replayed delete with an
  insert that the sink already had, and a sink that is not fault tolerant,
  such as `postgres_output`, kept the deleted row
  ([#8318](https://github.com/feldera/feldera/issues/8318)). The buffer is in
  use again for the output that follows the replay.
- Connectors: without `timestamp_column` and `distributed`, the Delta Lake
  input connector reads the initial snapshot in groups of data files (new
  option `snapshot_chunk_size`, default `10Gi`). It records its position
  after each group. With `transaction_mode: none`, a pipeline that restarts
  from a checkpoint continues after the last group that it read. With another
  transaction mode, the connector uses groups only if the pipeline can resume
  an open transaction after a restart, and otherwise reads the snapshot in one
  query, as before. A runtime
  older than v0.393.0 does not resume from such a checkpoint correctly: it
  skips the rest of the snapshot.

- The [PostgreSQL sink](/connectors/sinks/postgresql#postgresql-defaults-on-update)
  can now reset an extra column to its database default on update. For example,
  add `{"name": "updated_at", "on_update": "default"}` to `extra_columns` to
  track writes without putting `NOW()` in the view. Existing string entries
  still work. The Rust field now takes `Vec<PostgresExtraColumn>` instead of
  `Vec<String>`, and OpenAPI accepts strings or objects in the array.

- A Kafka input or output connector that starts while the broker is not
  reachable for a short time now retries until `initialization_timeout`
  (default `60s`) passes. Before, a fault longer than a 10 s broker call
  failed the pipeline start. The Kafka input connector has the new
  `initialization_timeout` setting.
  - An unknown topic still fails at once, and a SASL authentication error
    fails after one attempt (10 s at most).
  - A wrong `bootstrap.servers` address or TLS setting looks like an
    unreachable broker, so the input connector now fails after
    `initialization_timeout` instead of 10 s. The output connectors already
    waited that long.
  - The error now includes the cause that librdkafka reports, for example
    `SSL handshake failed`. Before, it said only `BrokerTransportFailure`.

- Connectors: the Pub/Sub input connector authenticates with `credentials`
  when they are set.  Before, it always used Application Default Credentials
  (ADC) instead, so it failed to start where ADC were not configured, and
  elsewhere authenticated as the ADC principal.  With `emulator` set, it now
  ignores `credentials`.

- Behavior change (authentication): when the API server cannot get the
  signing keys of the authentication provider, a request with a bearer token
  now gets `503 Service Unavailable` with the error code
  `AuthProviderUnavailable` and a `Retry-After` header.  Before, it got
  `401 Unauthorized`, as if the token were invalid.  This applies when the
  provider does not answer or answers with a server error.  The Python SDK
  sends such a request again.

  At startup, the API server now reads the signing keys before it serves
  requests, so a later provider outage does not fail the first login.  It
  tries a failed request to the provider again for up to 20 seconds.  After
  that time, the server stops if it has no OIDC discovery document, as
  before, and it starts without the keys if only the keys are missing
  ([#8244](https://github.com/feldera/feldera/issues/8244)).  A host name in
  `FELDERA_AUTH_ISSUER` that does not resolve looks like a provider that does
  not answer, so the server now stops after about 20 seconds, not at once.

## v0.397.0

- Incompatible change (`VARIANT`, Rust UDFs): the setting
  `FELDERA_FLAT_VARIANT` and the enum `feldera_sqllib::Variant` are removed.
  `VARIANT` values always use `feldera_sqllib::SqlVariant`, which is the
  default since v0.368.0.  A program that still sets `FELDERA_FLAT_VARIANT`
  compiles with an "Unknown setting" warning.

  A program that sets `FELDERA_FLAT_VARIANT` to `OFF` changes in two ways.
  A user-defined function written against `Variant` does not compile; write
  it against [`SqlVariant`](/sql/udf).  Tables and views that keep `VARIANT`
  values do not find their checkpointed state: the pipeline reports these
  tables and views, and waits for approval before it rebuilds them.
  Programs that do not set the option to `OFF` are not affected.

- Incompatible change (SQL): Feldera supports only the UTF-8 character set.
  A type with a `CHARACTER SET` other than UTF-8, such as
  `VARCHAR CHARACTER SET "ISO-8859-1"`, and a string literal with a
  non-Unicode character set, such as `_LATIN1'abc'` or `N'abc'`, are now
  rejected.  Remove the `CHARACTER SET` clause or the prefix.  `U&'...'` and
  `E'...'` literals can now be compared with `VARCHAR` values, and a cast of
  such a literal to `VARBINARY` gives its UTF-8 bytes
  ([#8323](https://github.com/feldera/feldera/issues/8323)).

## v0.396.0

- Behavior change (SQL): SQL `NULL` values and `VARIANT` values now
  convert consistently (see [the `VARIANT` type](/sql/json#the-variant-type)).
  Before, some conversions produced a `VARIANT` value that was neither
  `NULL` nor `VARIANTNULL()`: `IS NULL` was false, the value was not equal
  to `VARIANTNULL()`, and `TYPEOF` returned `'NULL'` for it.  These
  conversions now produce `NULL`:
  - A `NULL` value cast to `VARIANT`.
  - A `NULL` element of an array, or a `NULL` value of an object, read from
    a `VARIANT`: `CAST(ARRAY[x] AS VARIANT)[1]` is `NULL` when `x` is
    `NULL`.  This applies to indexing, to a cast of a `VARIANT` to an
    `ARRAY`, a `MAP`, or a user-defined type, and to the value argument of
    the lambdas of `VARIANT_FILTER`, `VARIANT_MAP`, `VARIANT_DEEP_FILTER`
    and `VARIANT_DEEP_MAP`.

  Two other conversions change:
  - A `NULL` value of a user-defined type inside an `ARRAY` or a `MAP`
    stays `NULL` when the `ARRAY` or `MAP` is cast to `VARIANT`.  Before,
    it converted to an object whose fields are all `null`.  A value whose
    fields are all `NULL` still converts to such an object.
  - A `VARIANT` that does not store a `MAP`, such as `VARIANTNULL()` or a
    number, is `NULL` when cast to a `ROW` type or a user-defined type.
    Before, it converted to a value whose fields are all `NULL`.

  The results of `TO_JSON` change with these values:
  `TO_JSON(CAST(x AS VARIANT))` is now `NULL` when `x` is `NULL`; before,
  it was the string `null`.  `TO_JSON(VARIANTNULL())` is still the string
  `null`, and a `NULL` element of an array, or a `NULL` value of an object,
  is still `null` in the string that `TO_JSON` returns.

- Enterprise (Kubernetes): with the Helm value `pipeline.binaryCache: s3`, a
  pipeline pod keeps a copy of its binary and program info in `binary-cache/`
  of the pipeline's S3 [checkpoint sync](/pipelines/checkpoint-sync) bucket.
  A recreated pod, for example after a node drain, then starts while the
  compiler server is down.  The default, `none`, keeps the current behavior.
  See the [Helm chart reference](/get-started/enterprise/helm-chart-reference).

- Unstable feature `staged_program`: a new program can compile while the
  pipeline runs its active program, and the next start uses it without a
  compilation.  Use `PATCH /v0/pipelines/{name}/staged` and
  `/start?staged_program_version=N`, `Pipeline.stage()` in the Python SDK, or
  `fda program stage`.  See
  [Compiling a new program before the restart](/pipelines/modifying#compiling-a-new-program-before-the-restart).

- Connectors: the DynamoDB output connector has a new gauge,
  `dynamodb_output_workers_waiting_for_slot`, the number of worker threads
  that wait for a write slot right now.  The existing
  `dynamodb_output_semaphore_wait_microseconds` histogram records a wait only
  when it ends, so a wait behind a chunk that retries without end did not show.
  See [Retries and health](/connectors/sinks/dynamodb#retries-and-health).

- Incompatible change (SQL): `GEOGRAPHY` is now the name of a built-in type,
  which Feldera does not support yet.  To use a user-defined type named
  `geography`, write its name in quotes, as in `c "geography"`.  Before,
  `c geography` was accepted.  Tables and columns named `geography` are
  unchanged.

- Behavior change (Kafka output connector): when the pipeline uses the
  `exactly_once` fault tolerance model, the pipeline now ignores
  [`enable_output_buffer`](/connectors#configuring-the-output-buffer) on a
  `kafka_output` connector and logs a warning. Before, a restart could cause
  the sink to get duplicate records and lose deletes
  ([#8145](https://github.com/feldera/feldera/issues/8145)). Thus, the
  connector now writes one Kafka transaction for each step that has output,
  which can increase the transaction and message rate.

- Connectors: the Redis output connector supports TLS.  Use the `rediss://`
  scheme in `connection_string`.  The TLS options of the Postgres connectors,
  such as `ssl_ca_pem` and `ssl_client_key`, set a private CA and a client
  certificate.  See [TLS](/connectors/sinks/redis#tls).

- Deprecation (SQL): `NULL` map keys are deprecated.  A `MAP` constructor
  such as `MAP[k, v]`, or a `MAP(sub-query)`, still creates a map with a
  `NULL` key when the key is `NULL`, but the pipeline now logs an error
  the first time this happens.  A future release will report a runtime
  error instead.  To avoid `NULL` keys, replace them, for example with
  `COALESCE(k, '')`, or remove the rows with `WHERE k IS NOT NULL`.  See
  [NULL map keys](/sql/map#null-map-keys).

- Connectors: each error in the connector status now has a `fatal` flag.  The
  flag stays after the pipeline resumes from a checkpoint.  For errors from
  older checkpoints without this flag, the status reports `fatal: false`.
  `fatal_error` shows the first fatal error of the current run only, as before.

- Behavior change (connectors): connectors now report errors and health with
  the same meaning.  A fatal error means that the connector stopped.  A
  non-fatal error means that the connector lost some data and continues.  A
  connector that retries, and loses no data, reports itself unhealthy, and
  healthy again when it stops retrying.  If you monitor the errors or the
  health of connectors, these reports change
  ([#8166](https://github.com/feldera/feldera/issues/8166)):
  - A retry is now reported in the health, and no longer as an error, in the
    NATS input and output, the Kafka fault-tolerant output, and the
    PostgreSQL output connectors.  A failed acknowledgment in the Pub/Sub
    input connector is now only a warning in the log.
  - Lost data is now reported only as an error, and no longer keeps the
    connector unhealthy, in the Kafka output without fault tolerance, and in
    the DynamoDB, Delta Lake, Iceberg, and PostgreSQL output connectors.  A
    batch that the PostgreSQL output connector drops is now a non-fatal
    error, because the connector continues.
  - The S3 input connector retries a failed object listing `max_retries`
    times, and then reports a fatal error.  Before, the input ended as if
    it had read all the objects.
  - The Pub/Sub input connector reports a fatal error when its message
    stream ends.  Before, it stopped reading with no report.
  - The PostgreSQL CDC input connector reports a non-fatal error for an
    update that it skips because of unchanged TOAST columns, and for a
    `TRUNCATE` of the source table.  It also reports its health.
  - The Kafka fault-tolerant input, NATS input, and S2 input connectors stop
    when a record fails to flush, which is a fatal error.  Before, they
    continued to read.

- Incompatible change: `GET /v0/pipelines/{name}/samply_profile?latest=true`
  returns 204 No Content without a `Retry-After` header when no Samply
  profile was collected. Before, it returned 400 with `NoSamplyProfile`.
  Without `latest`, the response is unchanged.

- Connectors: the teardown of a pipeline no longer waits for a PostgreSQL
  output connector whose server or connection pooler does not answer.  This
  is the teardown inside the pipeline process: after a suspend, or after a
  fatal error of the circuit.  A forced stop was not affected, because it
  ends the pipeline process.  A graceful stop of a pipeline with checkpoints
  first makes a checkpoint, which still waits for the output of the
  connector, so it can stay in `Suspending`; use `/stop?force=true` in that
  case.  A writer thread that sees the stop before it sends `COMMIT` rolls
  back its part of the batch.

- Connectors: the Avro input format refuses a schema with a recursive type (a
  named type that contains itself) or a `fixed` type larger than 512 MiB, also
  in fields that the table does not use.  Before, a message for such a schema
  could stop the pipeline.

- Connectors: the S3 input connector counts its records in the order in
  which it queues them.  Before, with more than one object read at a time, a
  completion token could report `complete` while records that were counted
  when the token was issued were still waiting to be processed.

- Connectors: when a PostgreSQL output writer thread cannot encode a row, it
  reports an error. It writes no rows from its part of the batch in the
  transaction whose encode failed. The other writer threads commit their parts.
  If the thread lost the reply to an earlier commit, that transaction may
  already have written rows. Before, the thread that had the row could write
  some of its rows in the failed batch or in the next batch.

- Connectors: the Kafka input and output connectors no longer accept the
  librdkafka options that run a command or load code in the pipeline:
  `sasl.kerberos.kinit.cmd`, `plugin.library.paths`, `ssl.engine.location`,
  `ssl.engine.id`, and `ssl.providers`.  A connector that sets one of them
  fails with an error that names the option.  Because librdkafka puts
  `sasl.kerberos.principal` and `sasl.kerberos.keytab` into its `kinit` shell
  command, their values cannot start with `-`, the principal can only contain
  ASCII letters, digits, and `.`, `_`, `/`, `@`, `-`, `+`, `=`, `:`, `,`, and
  the keytab cannot contain `"`, `$`, `` ` ``, `\`, `%`, or a control
  character.

- Connectors: an output connector with an output buffer no longer moves its
  processed counts back when a step of an open transaction follows its
  initial snapshot, or is the first step that it sees.  Before, completion
  tokens could wait until the next commit.

- The PostgreSQL output connector has a new option, `max_retries`. By
  default, the connector now writes a batch again until it succeeds, for each
  failure that can go away, and reports itself as unhealthy in the meantime.
  Before, it dropped the batch after 10 attempts. This includes a login that
  the server rejects after the pipeline started, for example after a password
  change: the connector now waits for access, where before it dropped each
  batch. The connector also reports itself as unhealthy when a database call
  has no answer and no error for 30 seconds. A failure that comes back each
  time now stops the output of the connector until the cause is corrected.
  Examples are a role that is configured as read-only, and one row that a
  trigger or an extension rejects with an internal error (`XX000`). The
  output buffer of the connector then fills, and the whole pipeline stops
  taking input, so its other output connectors stop too. No checkpoint
  completes in the meantime, and a suspend of the pipeline waits. Set
  `max_retries` to `9` to drop a batch after 10 attempts, as before. See
  [connection loss and connection
  poolers](/connectors/sinks/postgresql#connection-loss-and-connection-poolers).

- Connectors: the writer threads of the PostgreSQL output connector no
  longer wait for each other while they hold a transaction.  Each thread
  commits its part of a batch when it is done.  Before, a pool of a
  connection pooler that was smaller than the number of threads stopped each
  batch until the pooler timeout, and a row lock between two threads (from a
  trigger, a foreign key or a second unique index) hung the batch.  A reader
  can now see a part of a batch for longer.

- Connectors: the metric `batch_records_written` of the PostgreSQL output
  connector no longer keeps the records of an attempt that failed, when the
  connector writes a batch again.

- Checkpoint sync now removes old checkpoints of multihost pipelines from the
  bucket, with the same retention settings as for a single-host pipeline.
  Before, the checkpoints of a multihost pipeline stayed in the bucket
  forever. Each host keeps its part of the newest checkpoint that all hosts
  published, because a restore uses that checkpoint.

- Behavior change (Delta Lake input connector): a Spark `INT96` timestamp
  before the year 1677 or after the year 2262 now reads as its real value
  in every mode.  Before, a value such as 9999-12-31 read as a date in
  1816.  A row that a pipeline ingested before the upgrade keeps the old
  value, so a later delete of that row in the Delta table does not match
  it.  To correct such rows, ingest the table again from the start.

- Delta Lake input connector: the error for a table whose commits a catalog
  manages (the `catalogManaged` table feature) now names the feature.  The
  connector cannot open such a table through a storage location.

- Behavior change (Delta Lake output connector): a commit to a table on a
  local file system now syncs the commit to disk, so that the commit
  survives a crash.  Each such commit takes longer: in a test, one commit
  took 18 ms instead of 8.5 ms, and a write of 4 million rows in 250 commits
  took about 5% longer.  Commits to object stores, such as S3, do not
  change.

- Delta Lake output connector: the connector now writes to a table that
  uses the `inCommitTimestamp`, `domainMetadata` or `vacuumProtocolCheck`
  table feature.  Before, it refused such a table.

- Delta Lake output connector: a table that enables the
  `checkpointProtection` writer feature now fails at start, with an error
  that names the feature.  Before, the first commit failed with a less
  clear error.  See [Delta Lake output connector](/connectors/sinks/delta).

- Iceberg input connector: a `variant` column now reads as `VARIANT`, both
  shredded and unshredded.  Before, reading a `variant` column failed.

- Behavior change (Iceberg input connector): three reads now return the
  correct value.  A `timestamptz` column stored as `INT96`, as Spark can
  write it, reads as its value; before, it read as NULL.  A struct whose
  selected fields are all missing from a data file reads as a struct of
  NULL fields; before, the whole struct read as NULL.  A `snapshot_filter` on a column
  that a file does not contain, or on a column whose type was widened,
  keeps the matching rows; before, it could drop them.  A row that a
  pipeline ingested before the upgrade keeps the old value, so a later
  delete of that row in the Iceberg table does not match it.  To correct
  such rows, ingest the table again from the start.

- Behavior change (ad hoc queries and the `snapshot_filter` of the Delta
  Lake and Iceberg input connectors): `->>` and `IS [NOT] DISTINCT FROM`
  now bind with standard SQL precedence.  Before, `a IS DISTINCT FROM b
  AND c` meant `a IS DISTINCT FROM (b AND c)`, and `j ->> 'k' = 'v'`
  meant `j ->> ('k' = 'v')`.

- Behavior change (ad hoc queries and the `snapshot_filter` of the Delta
  Lake and Iceberg input connectors): `AT TIME ZONE` on a `TIMESTAMP_TZ`
  value now returns a `TIMESTAMP` that holds the local time in that zone,
  as in PostgreSQL.  Before, it kept the same instant and changed only the
  zone it displayed in.  `AT TIME ZONE` on a `TIMESTAMP` value is unchanged.

- Parquet files that Feldera writes, for example through the Delta Lake
  and Iceberg output connectors, mark the minimum and maximum of `REAL`
  and `DOUBLE` columns with the IEEE 754 total order.  A reader that does
  not support this order ignores these values.  pyarrow 26 ignores them,
  and DuckDB 2.0 reads them.  Such a reader can read more data, but the
  results do not change.  The statistics in the Delta log and in Iceberg
  manifests do not change.

- Incompatible change (Enterprise, Kubernetes): the Kubernetes runner
  refuses to start if the
  [network policy](/get-started/enterprise/helm-chart-reference#network-policy)
  has a field that it does not know, for example `port:` in place of
  `ports:`.  Before, the runner ignored such a field, so a rule with a
  misspelled field could admit more traffic than intended.  Before you
  upgrade, check `pipeline.networkPolicy.extraIngress` and fix or remove
  any field that the runner does not know.  The runner's log names the
  field.

- The exactly-once Kafka output connector now recovers from a fatal producer
  error, such as a fenced producer, without a pipeline restart. A broker fences
  the producer when it expires a transaction that was open longer than
  `transaction.timeout.ms`, for example during a network outage. Before, the
  connector stopped its output with a "fenced by a newer instance" error until
  the pipeline restarted. Now it does what a restart does, and retries until
  it succeeds: it creates a new producer, reads the last committed position
  from the topic, and sends the transaction again, or skips it if another
  producer already committed it. See
  [Exactly-once delivery and recovery](/connectors/sinks/kafka#exactly-once-delivery-and-recovery).

- Connectors: a Kafka output connector with the JSON `insert_delete` update
  format accepts an `index`.  It then writes one message for each key that a
  step changes, with the index columns as the message key, and writes an
  update as one `insert` event.  See [Output with an
  index](/formats/json#output-with-an-index).

## v0.395.0

- Incompatible change (connectors): a distributed input connector that
  feeds a table with `LATENESS` now fails to start, unless it synchronizes
  its hosts, because a host that reads ahead of the others could make
  their input late.  A distributed Kafka connector can now set
  `synchronize_partitions` to synchronize its hosts, and a distributed
  Delta Lake or Iceberg connector can now set `timestamp_column` (with
  `transaction_mode` set to `none`).  To keep such a pipeline running,
  synchronize the connector, or remove `distributed`.

- Behavior change (Kafka input connector): with `synchronize_partitions`,
  the connector now ingests all of the records whose timestamps are less
  than the earliest of its partitions' latest timestamps plus the
  table's `LATENESS` (for an integer column, set `lateness_unit_ms`),
  instead of one record at a time while every partition has a record
  waiting.  A partition that has received all of its records no longer
  stops the other partitions.

- Rust API change (`feldera-types` crate): `S2InputConfig.auth_token` and
  `S2OutputConfig.auth_token` now have type `Secret`.
  `PostgresTlsConfig.ssl_client_key` and `PubSubInputConfig.credentials` have
  type `Option<Secret>`. NATS uses `Option<Secret>` for `Auth.jwt`, `Auth.nkey`,
  and `Auth.token`, and `Secret` for `UserAndPassword.password` and
  `Credentials::FromString`. Iceberg uses `Option<Secret>` for `secret_access_key` and
  `session_token` in `GlueCatalogConfig` and `S3TablesCatalogConfig`, and for
  `credential` and `token` in `RestCatalogConfig`.
  `S3InputConfig.aws_secret_access_key` and `DynamoDBWriterConfig.aws_secret_access_key`
  also have type `Option<Secret>`. The debug output of a `Secret` shows `[REDACTED]`.
  Use `Secret::new(value)` to create a secret and `expose_secret()` to read it.
  The JSON configuration, the REST API, and the OpenAPI schema do not change.

- Rust API change (`dbsp_connectors`, `feldera-adapterlib`, `feldera-datagen`, and `feldera-iceberg` crates):
  `input_transport_config_to_endpoint`, `output_transport_config_to_endpoint`,
  `create_integrated_input_endpoint`, and `create_integrated_output_endpoint`
  each take the endpoint secret redactor as a new argument.
  `InputEndpointStatus::new` and `ControllerStatus::add_output` take it too.
  So do the constructors for `DeltaTableInputEndpoint`, `DeltaTableWriter`,
  `IcebergInputEndpoint`, `IcebergOutputEndpoint`, `ClockEndpoint`,
  `GeneratorEndpoint`, and `DynamoDBOutputEndpoint`.
  `InputTransportFactory::endpoint` also takes the redactor.
  `InputConsumer::report_diagnostic` and `OutputEndpointCallbacks::report_diagnostic`
  forward the message to `error` by default. `ConnectorDiagnostic::from_library`
  and `ConnectorDiagnostic::from_anyhow` redact the error and its causes with the endpoint redactor.
  For transport errors, the controller message and the error details show the same text.
  Both show the error and the causes the connector reports. This applies to all
  connectors except Postgres output and Postgres CDC input.
  This Rust API change needs no configuration change.

- Connectors: if a Postgres query fails after startup, the message shows
  `FATAL error on input endpoint '<name>'` only once. If TLS setup fails,
  the Postgres connector lists each cause. If a driver reports a full URL
  from a secret reference, the message shows the reference. Before, it showed
  `postgres://user:[REDACTED]@...`.

- Connectors: one output batch bigger than `max_queued_records` no longer
  stops the pipeline until the output connector writes all of it.  The
  pipeline now waits only when the queued records are in two or more batches.
  Before, a pipeline in which each transaction's output was bigger than the
  limit waited for each transaction's output before it started on the next,
  so output and processing did not overlap.  An output connector can now
  queue up to two such batches, where before it queued one.  See
  [`max_queued_records`](/connectors#max_queued_records).

- Enterprise (multihost): the Kafka output connector supports
  `distributed: true` when it has an `index` and no `postprocessor`.  Each
  host writes the part of the output on its own workers, divided by the index
  key, so all of the updates to one key come from one host.  See
  [Distributed connectors](/connectors/sinks/kafka#distributed-connectors).
  Before, `distributed` had no effect on a Kafka output connector.  A
  connector that already sets it, with an `index`, now runs on every host,
  and the first restart after the upgrade writes all of the index to the
  topic again.

- DBSP startup storage accounting now includes checkpoint files in nested directories and continues past unreadable child directories.

- Enterprise (Kubernetes): with the Helm value `pipeline.networkPolicy.enabled`,
  the Kubernetes runner creates a NetworkPolicy for each pipeline.  The policy
  admits only the API server and the runner on port 80, and only the pods of
  the same pipeline on the multihost ports 8080 and 9000, so that pipelines
  cannot reach each other.  It is off by default.  See [network
  policy](/get-started/enterprise/helm-chart-reference#network-policy).

## v0.394.0

- Behavior change (Delta Lake input connector): the default
  [`transaction_mode`](/connectors/sources/delta#transactions) is now
  `always`. Before, it was `none`. A connector that does not set
  `transaction_mode` now ingests the initial snapshot in a Feldera
  transaction, and each later table commit in a transaction of its own.
  Without `timestamp_column`, the full snapshot is one transaction. While a
  transaction is open, the pipeline produces no output and takes no
  checkpoints, and the input of the other connectors becomes part of the
  transaction. Thus, views first update after the pipeline has ingested the
  full snapshot, and a pipeline that fails during the snapshot ingests the
  snapshot again from the start. Set `"transaction_mode": "none"` to keep
  the old behavior, or `"catchup"` to batch several table commits into one
  transaction. A distributed connector in `snapshot_and_follow` mode no
  longer has to set `transaction_mode`.

## v0.393.0

- The PostgreSQL output connector in materialized mode now writes an update
  of a row that is not in the table. Before, the `UPDATE` did not change the
  table, so a row that is missing because an earlier batch failed to write
  stayed missing until its key was deleted and inserted again. This repairs
  a missing row only when its key gets an update. It does not make the table
  complete. The connector still updates the rows that are
  there with an `UPDATE`, and inserts the other rows with
  `INSERT ... ON CONFLICT (key) DO UPDATE`. So an update of a missing row
  fires `INSERT` triggers, and fails if the table has a `NOT NULL` column
  with no default that the view does not write. With
  `on_conflict_do_nothing`, updates do not change.

- In the Enterprise edition, the garbage collection that follows a checkpoint
  push works in passes of bounded size and starts no pass after 5 minutes,
  leaving the other expired checkpoints to later pushes. Neither the pipeline
  nor rclone holds the names of every file of a large backlog in memory any
  more, and the next push waits for the garbage collection no longer than the
  time budget plus one pass. The new `sync` settings `gc_pass_new_files`,
  `gc_files_per_delete` and `gc_time_budget` set the limits; see [Garbage
  collection](/pipelines/checkpoint-sync#garbage-collection).

- Added the [Iceberg output connector](/connectors/sinks/iceberg), in preview.
  It appends the changes of a view to an Iceberg table as CDC rows, through
  a REST, AWS Glue, or Amazon S3 Tables catalog.
- The PostgreSQL output connector now connects again and writes the batch
  again when a connection pooler, such as PgBouncer, ends the session with
  an error of its own (SQLSTATE `08P01`). Before, it dropped the batch. It
  still drops a batch that fails in 10 attempts. See [connection loss and
  connection
  poolers](/connectors/sinks/postgresql#connection-loss-and-connection-poolers)
  and [issue 8014](https://github.com/feldera/feldera/issues/8014).

- The PostgreSQL output connector now writes a batch again when the server
  cannot write through the session of the connector, for example on a
  read-only server after a failover (SQLSTATE `25006`), or when a statement
  fails for a cause on the server side: a cancelled statement, a lock that
  is not available, a deadlock, a serialization failure, a shortage of disk
  space or memory, a system error or an internal error. Each new attempt
  uses a new connection. The connector makes at most 10 attempts, the first
  one included, and then drops the batch. See [connection loss and
  connection
  poolers](/connectors/sinks/postgresql#connection-loss-and-connection-poolers).

## v0.391.0

- Security: with client certificates (`mtls.enabled`), a pipeline admits
  only its own coordinator and hosts to the `/coordination/*` routes.  Before,
  the control plane and the clients of `mtls.extraClientUris` could also call
  them, and so, for example, activate a multihost host with connectors of
  their choice before its coordinator did.  A pipeline without a coordinator
  refuses these routes with 400 Bad Request and error code `NoCoordinator`.
  The leader of a distributed output connector refuses a report that names a
  host that is not a follower.  Restart running pipelines so that they run on
  the fixed runtime.

## v0.385.0

- Security: pipeline diagnostics replace registered Secret values with their
  references in the pipeline log, in `/status`, and in the connector errors of
  `/stats`. Connector errors, debug log lines, and compile errors that printed
  a whole configuration, URI, or option value now name the endpoint and the
  option only. The API server removes connection credentials from stored
  deployment errors, returned status details, pipeline events, and support
  bundle collections, including those stored before this release. URL and
  Postgres keyword passwords become `[REDACTED]`, including escaped and
  multiline keyword values. Where the end of a credential cannot be
  established, the diagnostic is cut off at the credential. Collections stored
  before this release are sanitized at export. Bundle metadata failure reasons
  are also sanitized. Format configuration errors no longer echo rejected
  scalars, and their `details` no longer carry a `config` key, and JSON
  logging redacts fields before encoding them. A stored collection item that
  cannot be decoded is left out of the bundle with a reason. Restart running
  pipelines so that they run on the fixed runtime. Warning: inline credentials
  in SQL and connector configuration are still exported in the support
  bundle's `pipeline_config.json`. See [secret
  references](/connectors/secret-references#diagnostics).

## v0.384.0

- Incompatible change (REST API, fda): the endpoint
  `GET /v0/pipelines/{pipeline_name}/circuit_profile`, which returned the
  circuit profile as graphviz `.dot` files in a zip archive, is removed, and so
  is the `fda circuit-profile` command.  A support bundle no longer contains
  `circuit_profile.zip`.  To get the circuit profile, use
  `GET /v0/pipelines/{pipeline_name}/circuit_json_profile`, which returns it as
  JSON, or open a support bundle in the profile viewer of the Web Console.

- Incompatible change: a paused pipeline no longer processes the input that
  its connectors buffered.  The input waits until the pipeline resumes.
  Forced input to HTTP input connectors is still processed.  The pipeline
  reports `Paused` only after the step in progress at the pause is complete,
  so after `pause()` returns, the views change only because of HTTP input,
  or in a few cases such as a transaction commit or a checkpoint.  See
  [Pausing a pipeline](/tutorials/testing#pausing-a-pipeline) and
  [issue 7568](https://github.com/feldera/feldera/issues/7568).

## v0.383.0

- Checkpoint sync (Enterprise): a `bucket` that starts with `az://` syncs
  checkpoints to Azure Blob Storage through its native API, so an S3 gateway
  in front of the storage account is no longer necessary. See
  [Azure Blob Storage](/pipelines/checkpoint-sync#azure-blob-storage).

- Incompatible change (checkpoint sync, Enterprise): Feldera now checks the
  `sync` configuration each time a pipeline starts. Before, only a start in
  standby mode did the checks. A pipeline does not start if `read_bucket` is
  the same location as `bucket`, if `read_bucket` and `bucket` are in
  different object stores, or if the deprecated `standby` field is `true`. See
  [Configuration checks at start](/pipelines/checkpoint-sync#configuration-checks-at-start).
- Delta Lake and Iceberg input connectors: the conversion of the data that
  the connector reads to SQL records is faster. In a benchmark of this
  conversion with rows of about 100 columns, it takes about 70% less time.
  The conversion now runs on its own pool with one thread per CPU core, so it
  no longer delays other work in the pipeline.
- Delta Lake and Iceberg input connectors: when `num_parsers` is not set, it
  is now the number of CPU cores available to the pipeline, at most 16.
  Before, it was 4. All connectors of a pipeline together keep at most two
  record batches per CPU core in the parsers, so many connectors, or a large
  `num_parsers`, no longer add memory use for each connector. In the REST
  API, `num_parsers` can now be `null`, which means that it is not set.

## v0.382.0

- Incompatible change (support bundles): in new collections,
  `pipeline_config.json` no longer has `program_info.dataflow`, which was a
  copy of `dataflow_graph.json`.

- The API server now accepts JSON request bodies of up to 64 MiB. Before, the
  limit was 2 MiB. When you create or update a pipeline, the body holds its SQL
  program, Rust UDF code, configuration, name, description and tags. Change the
  limit, in bytes, with `--max-json-body-bytes` or
  `FELDERA_MAX_JSON_BODY_BYTES` (in the Helm chart, through
  `controlPlane.env`). The server holds each body in memory while it parses
  it, so a lower limit caps the memory one request can use. A request over the
  limit gets `413 Payload Too Large`, and the message now names the setting.

- Delta Lake: applying a deletion vector no longer fails on Parquet files that
  Databricks Photon writes with 256-value `DELTA_BINARY_PACKED` miniblocks, as
  it does for tables with `delta.parquet.format.version = 2.12.0`. Before, the
  read failed with `cannot skip miniblock of size 256`, and the input connector
  retried the file without making progress.

- Incompatible change (Enterprise): the compiler server image no longer
  includes the AWS CLI.  In `credential-provider` values, replace
  `aws codeartifact get-authorization-token` with `codeartifact-token`, which
  fetches CodeArtifact tokens for private Cargo registries.  See
  [Private Cargo registry](/get-started/enterprise/private-cargo-registry).

- Incompatible change: if both `max_rss` and `resources.memory_max` are
  set, the pipeline's memory budget is the smaller of the two.  Before, it
  was `max_rss`.  A pipeline whose `datafusion_memory` is not less than
  `resources.memory_max` now fails to start with a
  `DatafusionMemoryExceedsBudget` error.  To start it, make
  `datafusion_memory` smaller.  A resize of `memory_max` now changes the
  budget of a running pipeline also when `max_rss` is set.

- Storage: a pipeline now keeps only its newest checkpoint on storage.
  Before, it also kept the checkpoint before it, which could use as much
  storage again as the pipeline's state.  A multihost pipeline deletes
  the older checkpoint when every host has written the newest one.

- Enterprise (multihost): the Delta Lake output connector, with `mode` set to
  `append` and `update_mode` set to `cdc`, and the null output connector,
  support `distributed: true`.  On other output connectors, it still has no
  effect.  A distributed output connector runs on every host, and each host
  writes the part of the output on its own workers.  A distributed Delta Lake
  output still commits each transaction once.  It does not support output
  buffering.  See
  [Distributed connectors](/connectors/sinks/delta#distributed-connectors).

- Incompatible change (multihost): a multihost pipeline no longer supports
  `send_snapshot`.  A pipeline with an output connector that sets it fails to
  start, and HTTP egress refuses `send_snapshot=true`.  To read the whole of a
  view, use an ad hoc query.

- Behavior change (multihost): a new multihost pipeline keeps the state of
  each materialized view on all of its hosts, instead of on the one host that
  runs the view's output connectors, so that a large view's work spreads over
  all hosts.  A pipeline that restarts from a checkpoint keeps the layout of
  its checkpoint, so the upgrade does not move the state of existing
  pipelines.  The runtime setting `dev_tweaks.view_integrals` chooses the
  layout: `all_hosts` spreads the state of an existing pipeline, and
  `one_host` keeps it on one host.  A change of layout rebuilds the state of
  the views, as a bootstrap, which by default waits for approval (see
  [Modifying a pipeline](/pipelines/modifying)) and needs the tables that the
  views read to be materialized.  It cannot be a concurrent bootstrap.

## v0.380.0

- Incompatible change (SQL): the compiler no longer supports the `INTERNED`
  column annotation, and a program that uses it fails to compile.  Remove the
  annotation to get the same results.  `INTERNED` is no longer a reserved
  keyword.

## v0.379.0

- Incompatible change (Enterprise, Kubernetes): with
  `kubernetesRunner.enablePerPipelineNamespace`, a pipeline can select a
  namespace with `resources.namespace` only if the operator lists the
  namespace in the Helm value `kubernetesRunner.allowedPipelineNamespaces`
  as an exact name or a pattern.  Before, such a pipeline could select any
  namespace.  A pipeline that already runs in another namespace can still
  be stopped.

- Iceberg input: in follow mode, a retry after a failed read no longer
  ingests the rows that the failed read already ingested. Before, a retry
  ingested them again, and a deleted row could get a negative weight on a
  table without a primary key.

- OIDC (login and federated tokens): when a refresh of an issuer's signing
  keys fails, the API server keeps using the keys it fetched before, for up to
  1 hour.  Before, one failed fetch refused every token of that issuer with a
  401 for the refresh cooldown, which is 30 seconds for federated tokens.
- Connectors: Feldera now rejects a connector with `max_queued_records` (or
  `max_queued_size`) set to 0. Before, such a configuration was accepted, but
  the connector never read or wrote any data.

- Behavior change (support bundle): the download starts at once. While it
  collects new data, it writes a line every 10 seconds to `collection_log.txt`,
  so a proxy does not close a slow download. Each request to the pipeline stops
  after 120 seconds, including its response body.

- Behavior change (Python SDK): `Pipeline.support_bundle()` no longer retries
  a bundle that collects new data, because each retry starts a new collection.

## v0.378.0

- API: when the API server cannot open a connection to a pipeline, it now
  sends a 503 with error code `PipelineInteractionConnectFailed`. Before, it
  sent `PipelineInteractionUnreachable`, the code it also uses when the
  connection fails during a request. The request was not sent, so a client
  can safely retry it. The Python SDK and the Rust client now retry it for
  all requests, HTTP ingress included.

- Enterprise (Kubernetes): `POST`, `PUT`, and `PATCH /v0/pipelines` also
  refuse a `runtime_config` with `resources.memory_min` or
  `resources.memory_max` above `kubernetesRunner.upperLimitMemoryMegabyte`, or
  with both `storage_min` and `storage_max` when
  `kubernetesRunner.enableStorageAutoscaling` is off, with a 400
  `InvalidRuntimeConfig` error.  A `PATCH` of `deployment_config` refuses
  memory above the limit.  Before, the next start failed.  See
  [Resource limits](/pipelines/configuration#resource-limits).

- Behavior change: on all installations, `POST`, `PUT`, and
  `PATCH /v0/pipelines` refuse a `runtime_config` with `resources.memory_min`
  more than `resources.memory_max`, with a 400 `InvalidRuntimeConfig` error.
  A pipeline stored with such values still loads.

- Iceberg input connector: follow mode reads V3 deletion vectors, so
  merge-on-read `DELETE`, `UPDATE` and `MERGE` stream as changes.

- Behavior change (Iceberg input connector): follow mode stops with an error
  when a snapshot deletes rows and the table still has V2 delete files. Before,
  it could emit rows that were already deleted.

- Behavior change (Iceberg input connector): a read that a retry cannot fix,
  such as a read of a missing file in follow mode, now fails at once.

## v0.377.0

- Experimental (Enterprise, Kubernetes): `deployment_config` in
  `PATCH /v0/pipelines/{name}` can also grow the storage of a running pipeline,
  through `storage_min` and `storage_max`, and change its volume attributes
  class, through `volume_attributes_class`.  `storage_min` and `storage_max` can
  only increase, and only when they are already set.  A resize outside the
  [resource limits](/pipelines/configuration#resource-limits) of the
  installation is refused.  See
  [Resizing a running pipeline](/pipelines/configuration#resizing-a-running-pipeline).
  A start that keeps storage now takes the volume attributes class from the
  last deployment.  If you changed the class of a stopped pipeline before this
  upgrade, change it again before its next start.

- Enterprise (Kubernetes): with the Helm value `mtls.enabled`, the hosts of a
  multihost pipeline exchange data over TLS.  Each host presents its pipeline
  certificate and admits only hosts of the same pipeline.  Set
  `dev_tweaks.tls_exchange` to `false` to exchange data in plaintext.  See
  [Client certificates](/get-started/enterprise/https#client-certificates).

- Bug fix (Iceberg input connector): nested columns in data files without
  field ids, such as files added with `add_files`, now read their real values
  instead of NULL. If the table has no name mapping, these columns now read as
  NULL instead of values matched by position. A follow pipeline that read such
  a file before the upgrade can show wrong rows when the file is deleted later.

- Behavior change (CSV output): a connector with the `index` property fails at
  startup. Before, the connector ignored the index and wrote each update as a
  delete and an insert. Remove `index` from the connector to get the same
  output as before.

- Behavior change (JSON output with `"update_format": "debezium"` and the
  default `kafka_connect_json_converter` flavor): the schema in the value of
  each message now declares `before`. Before, it declared only `after` and
  `op`, so a Kafka Connect consumer got each `d` event without the deleted
  row. Messages are larger, because the schema of the row is in each message
  twice.

## v0.376.0

- Behavior change (Python SDK): a request that is not idempotent, such as
  HTTP ingress, `patch_pipeline` or a checkpoint, no longer retries after a
  502, 503 or 504 response or a read timeout, because the server may already
  have applied it and a retry could apply it twice (for example, insert the
  same rows twice). It still retries a connect timeout, a 408 or 429
  response, and a 503 whose error code shows the request was not applied
  (`DeadlockDetected`, `LockTookTooLong`, `PipelineInteractionNotDeployed`,
  `CompilerUnavailable`). GET requests and idempotent requests keep the full
  retry policy.
- Behavior change (DynamoDB output): a `BatchWriteItem` request that fails
  with a retryable error, throttling included, is retried with backoff
  against the `max_retries` budget instead of dropping the chunk once the
  AWS SDK's own attempts run out. One budget now covers unprocessed items,
  transient transaction cancellations, retryable request errors, temporary
  credential failures, and item collections over their size limit. An error
  that a retry cannot fix, such as a validation error or a missing table,
  drops the chunk at once in both write modes, where transactional mode used
  to retry it, and the other chunks of the step are still written, where a
  failed chunk used to drop the rest of the step uncounted. Stale credentials
  and unknown transaction cancellation reasons are retried. The connector
  reports itself unhealthy once a chunk has retried for ten seconds and after
  a chunk gives up, and healthy again once the writes land. The metric
  `dynamodb_output_retries_total` counts retries as they start, and the gauge
  `dynamodb_output_retrying_chunks` shows the chunks retrying now.
  Diagnostics retain cancellation causes without dumping raw HTTP responses
  or returned item data.
  See [Retries and health](/connectors/sinks/dynamodb#retries-and-health).

- Bug fix (Python SDK, fda): `commit_transaction(transaction_id=N)` and
  `fda commit-transaction` failed with "doesn't match current active
  transaction" if an earlier transaction, for example one that a connector
  started, was still committing. Without a transaction ID, they returned
  before the API's transaction committed. Now both wait for the transaction
  that `start_transaction` started.

- `POST /v0/pipelines/{pipeline_name}/commit_transaction` accepts optional
  `transaction_id` and `incarnation_uuid` query parameters, and
  `start_transaction` returns `incarnation_uuid`. With them, the pipeline
  commits only the named transaction. A retry of the last commit succeeds
  and does nothing. A commit of a transaction that a pipeline restart lost
  fails, with `IncarnationUuidMismatch` if the request has
  `incarnation_uuid`. The Python SDK and `fda` send both. In Python,
  `Pipeline.start_transaction_response()` returns both values, and
  `commit_transaction()` takes `incarnation_uuid`. See
  [Transactions](/pipelines/transactions).

## v0.373.0

- With `FELDERA_REFUSE_LOCAL_FILE_URIS=true`, Delta Lake and Iceberg connectors
  refuse local paths, such as `file:///etc` or `/etc`, also when a secret or an
  environment variable holds the path.

- Behavior change (exactly-once Kafka output): the connector no longer limits
  delivery retries to five, and a failed commit no longer leaves the connector
  stuck while the pipeline runs. It keeps the records of the open transaction,
  aborts the transaction after a delivery failure, sends the records again,
  and commits, with a backoff of up to ten seconds, until the commit succeeds
  or the pipeline stops. It reports unhealthy while it recovers. A fatal
  producer error or an unclassified transaction error holds the output thread
  until the pipeline is stopped instead of dropping later output. Fencing by
  another instance or by the broker after a transaction timeout requires a
  restart. Records the client refuses are reported once, even when first
  discovered during replay. A refusal by the broker, a revoked permission, a
  missing topic or a transaction longer than `transaction.timeout.ms` is
  reported as a connector error after three aborts in a row, and no record is
  dropped. Above 64 MiB the kept records spill to a file in
  the pipeline's storage directory. New metrics `kafka_output_transaction_aborts_total`,
  `kafka_output_commit_retries_total` and `kafka_output_replay_spool_bytes`.
  See [Exactly-once delivery and recovery](/connectors/sinks/kafka#exactly-once-delivery-and-recovery).

- Enterprise (Kubernetes): `POST`, `PUT`, and `PATCH /v0/pipelines` refuse a
  `runtime_config` with a `resources.storage_class` or
  `resources.volume_attributes_class` that is not on the allowlist of the
  installation, or a `resources.storage_min` or `resources.storage_max` above
  `kubernetesRunner.upperLimitStorageMegabyte`, with a 400
  `InvalidRuntimeConfig` error.  Before, the API accepted these values and the
  next start failed.  On all installations, `storage_min` cannot be more than
  `storage_max`.  A pipeline stored with such values still loads.  See
  [Resource limits](/pipelines/configuration#resource-limits).

- Incompatible change (SQL): date arithmetic now matches the SQL
  standard.  An interval holds whole numbers in every field except
  `SECOND`, and an operation that produces an interval truncates the value
  toward zero to the last field of its type (see
  [the interval types](/sql/datetime#the-interval-types)):
  - A cast between interval types:
    `CAST(INTERVAL '19' MONTH AS INTERVAL YEAR)` is now `INTERVAL '1' YEAR`
    instead of 19 months, so `DATE '2020-01-01' + CAST(INTERVAL '19' MONTH
    AS INTERVAL YEAR)` is now 2021-01-01 instead of 2021-08-01.
    `CAST(INTERVAL '25' HOUR AS INTERVAL DAY)` is now `INTERVAL '1' DAY`
    instead of 25 hours.
  - A cast of a number with a fraction: `CAST(1.5 AS INTERVAL YEAR)` is
    now `INTERVAL '1' YEAR` instead of 18 months, and
    `CAST(-1.5 AS INTERVAL DAY)` is now `INTERVAL '-1' DAY` instead of
    -36 hours.
  - The product or the quotient of an interval and a number, which has
    the type of the interval: `INTERVAL '1' YEAR * 1.5` is now
    `INTERVAL '1' YEAR` instead of 18 months, and `INTERVAL '1' DAY / 2`
    is now `INTERVAL '0' DAY` instead of 12 hours.
  - The difference of two dates, times or timestamps, which has the type
    of its qualifier and counts the boundaries of its last field between
    the two values: `(DATE '2021-01-01' - DATE '2020-12-31') YEAR` is now
    `INTERVAL '1' YEAR` instead of 0 months, and
    `(DATE '2021-03-01' - DATE '2020-01-01') YEAR` is now
    `INTERVAL '1' YEAR` instead of 14 months.  `TIMESTAMPDIFF` does not
    change.

## v0.372.0

- Behavior change (non-fault-tolerant Kafka output): temporary delivery
  failures are retried without a deadline by default, replacing the former
  five-minute limit. When the broker is down the producer queue fills,
  the connector blocks, and the pipeline waits behind it until the broker is
  back. Set `message.timeout.ms` or its alias `delivery.timeout.ms` in the
  transport configuration to restore a bound. Permanent errors and explicit
  timeout or retry limits can still lose records. The connector reports
  unhealthy after a failed delivery, or when a message has waited ten seconds
  for delivery with no delivery completed meanwhile, and recovers after
  successful delivery when no messages remain overdue.
  Broker connection failures are logged as warnings and no longer counted
  as connector errors, since the queued records are not lost.
  Metrics prefixed `kafka_output_` expose producer queue depth, delivery
  counts, and queue wait time. See
  [Kafka output delivery and metrics](/connectors/sinks/kafka#delivery-retries-and-backpressure).

- NATS input connector: the client library is updated to async-nats 0.51.0,
  which fixes spurious missing-heartbeat errors while messages are buffered
  and pull consumers looping on `409 Exceeded MaxRequest*`. The `max_batch`,
  `max_bytes` and `max_expiry` consumer settings now reach the server, where
  earlier releases dropped them. A consumer that the library recreates is
  named `<prefix>_<uuid>_<n>`, and the connector deletes it together with its
  own. See [consumer lifecycle](/connectors/sources/nats#consumer-lifecycle).

## v0.371.0

- Delta Lake input connector: `uc://` tables can use Databricks workload
  identity federation. Set `unity_client_id`, `databricks_host` and
  `unity_federated_token_file` (for example a Kubernetes service account
  token) instead of `unity_client_secret`. See
  [Unity catalog](/connectors/sources/delta).

- Enterprise (Kubernetes): with the Helm value `mtls.enabled`, the compiler,
  runner, pipeline and coordinator servers require client certificates.  A
  pipeline may only download its own binary and program info, and may not
  call the runner or another pipeline.  Clients that reach a pipeline
  directly, instead of through the API server, are refused.  It requires
  `httpsSecretRef`, `caSecretRef` and cert-manager.  Restart running
  pipelines after you turn it on.  `mtls.extraClientUris` lets external
  clients, such as sidecars, call pipelines directly.  See
  [client certificates](/get-started/enterprise/https#client-certificates).

- Enterprise (Kubernetes): with `caSecretRef` set, pipeline pods mount only
  the certificate of `httpsSecretRef`, not its key, and the API server mounts
  only the certificate of `caSecretRef`.

- Incompatible change (Enterprise, Kubernetes): a pipeline can select a
  Kubernetes service account with `resources.service_account_name` only if
  the operator lists the account in the Helm value
  `pipeline.allowedServiceAccountNames`.  The list is empty by default, so a
  pipeline that sets `resources.service_account_name` fails to start until
  the operator adds its account.  The service account is the pipeline pod's
  Kubernetes identity: list only accounts without Kubernetes API
  permissions, such as accounts that only carry an IRSA role.  The chart
  refuses its own control-plane service accounts in the list.

- Incompatible change (Enterprise, Kubernetes): pipeline pods no longer get
  a Kubernetes API token (`automountServiceAccountToken: false`) or the
  environment variables that Kubernetes adds for each service in the
  namespace (`enableServiceLinks: false`).

- Incompatible change: `env` in the runtime configuration reserves more
  names: `BASH_ENV`, `BASHOPTS`, `ENV`, `IFS`, `PATH`, `PS4`, `SHELLOPTS`,
  `GCONV_PATH`, `GLIBC_TUNABLES`, `LOCPATH`, `NLSPATH`, `OPENSSL_CONF`,
  `OPENSSL_ENGINES`, `OPENSSL_MODULES`, and names that start with
  `BASH_FUNC_` or `LD_`.  The API refuses a pipeline that sets one, and an
  existing pipeline that sets one fails to start until the variable is
  removed.

## v0.370.0

- Experimental (Enterprise, Kubernetes): a resize of `memory_max` with
  `PATCH /v0/pipelines/{name}` also changes the memory budget of the
  running pipeline, unless `max_rss` is set.  A smaller budget applies at
  once, so the pipeline moves state to storage before the pod shrinks.  A
  larger budget applies when the pod has grown.  See
  [Resizing a running pipeline](/pipelines/configuration#resizing-a-running-pipeline).

- `GET /v0/pipelines/{pipeline_name}/logs` accepts `follow=false`, which
  returns the retained logs and ends the response instead of waiting for
  new lines. Support bundles use it to collect logs, and so does `fda logs`
  without `--watch`. In Python, `Pipeline.logs(follow=False)` and
  `FelderaClient.get_pipeline_logs(name, follow=False)` request it.

- Python SDK: `FelderaClient` can now list, look up and delete API keys
  (`list_api_keys()`, `get_api_key()`, `delete_api_key()`) and manage the
  members of the current tenant (`list_tenant_members()`,
  `add_tenant_member()`, `set_tenant_member_role()`,
  `remove_tenant_member()`), matching `fda apikey` and `fda member`.

- Bug fix (Parquet output): a deletion in the output of a view with a Parquet
  output connector crashed the pipeline.  The connector now reports an
  encoder error for that batch instead; the Parquet format still cannot
  represent deletes.

- Incompatible change (PostgreSQL CDC input connector): a connector whose
  `source_table` has `INHERITS` children used to deliver the children's rows
  in its initial read, but never their later changes. The initial read now
  delivers the parent's own rows only, as the change stream always did. A
  pipeline that reads `public.orders` and relied on seeing the rows of
  `public.orders_archive INHERITS (public.orders)` gets them after the
  upgrade only once the child has a connector of its own: run
  `ALTER PUBLICATION feldera_orders ADD TABLE public.orders_archive` and
  attach a second `postgres_cdc_input` connector with
  `"source_table": "public.orders_archive"` to the same Feldera table. See
  [Inherited tables](/connectors/sources/postgresql-cdc#inherited-tables).

- PostgreSQL CDC input connector: the special values `infinity` and
  `-infinity` of a `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` column, and the `TIME`
  value `24:00:00`, have no counterpart in the Feldera types. A row that holds
  one is now reported as a malformed record and skipped, like any other row
  that fails to parse; all other values of these columns are unaffected. The
  connector used to report an etl decoding error for such a row instead.

- Incompatible change (SQL): `REAL` and `DOUBLE` `-0.0` and `0.0` are
  not distinguished.  An operation that produced `-0e0` now produces `0e0`:
  for example, casting `-x` to a string gives `0.0` when `x` is zero,
  and `1e0 / -0e0` is `Infinity`.

- Incompatible change (input formats): an input value of type `DATE`,
  `TIME`, `TIMESTAMP` or `TIMESTAMP WITH TIME ZONE` outside the legal range
  is now a parse error.  Before this change, such a
  value was accepted: for example, a timestamp of `253402300800000000`
  microseconds in an Avro or Parquet input became `10000-01-01 00:00:00`.

- Incompatible change (SQL): `<`, `<=`, `>` and `>=` are no longer
  allowed between `ROW` values, and neither are `BETWEEN`, `GREATEST`,
  `LEAST`, `GREATEST_IGNORE_NULLS` and `LEAST_IGNORE_NULLS` with `ROW`
  arguments, so some programs that used to compile are now rejected.
  The same holds for `ARRAY` and `MAP` values that contain `ROW` values,
  such as `ROW(x INT) ARRAY`; `=` and `<>` remain allowed on them.
  These operations placed a `NULL` field before any other value, so
  `ROW(1, NULL) < ROW(1, 2)` was `true`; standard SQL gives `NULL`.
  Compare the fields instead, for example
  `r.x < s.x OR (r.x = s.x AND r.y < s.y)`.  A user-defined type
  declared with `CREATE TYPE ... AS (...)` is a `ROW` type, so the
  restriction covers its values too.  `ORDER BY`, `MIN` and `MAX` still
  accept `ROW` values.  See
  [comparing `ROW` values](https://docs.feldera.com/sql/comparisons#comparing-row-values).

## v0.369.0

- Python SDK: the new `reloadable_tables` argument of `Pipeline.start()`,
  `start_paused()`, `start_standby()`, and `restart()` lists the tables that
  bootstrapping may reload. With `bootstrap_policy=BootstrapPolicy.ALLOW`, the
  SDK approves the bootstrap only if each modified table is in the list.
  Otherwise it raises `TableReloadNotAllowedError`, and the pipeline stays in
  `AwaitingApproval`. See
  [Approving reloads of selected tables](/pipelines/modifying#approving-reloads-of-selected-tables-python-sdk).

- Avro output connectors encode views with `ROW` (user-defined type) columns
  under a generated schema: each `ROW` becomes a nested record, named after its
  path in the view, such as `v_c` for column `c` of view `v`, `v_a_item` for
  the elements of an array column `a`, and `v_m_value` for the values of a map
  column `m`. Before, such a view failed with "not implemented: Avro encoding
  for user-defined SQL types".

- Incompatible change (SQL): a `DATE` computation whose result is before
  `0001-01-01` or after `9999-12-31` now stops the pipeline with an
  error.  Before this change, such a computation produced an illegal
  date: for example, `DATE '9999-12-31' + INTERVAL '1' DAY` produced
  `10000-01-01`.

- Incompatible change (SQL): the same applies to `TIMESTAMP` and
  `TIMESTAMP WITH TIME ZONE` computations, whose legal range is
  `0001-01-01 00:00:00` to `9999-12-31 23:59:59.999999`.

- Incompatible change (SQL): a cast from a number to `TIMESTAMP` keeps
  the fraction of a second, as documented: `CAST(1500 AS TIMESTAMP)` is
  now `1970-01-01 00:00:01.500`, and `CAST(1.5e0 AS TIMESTAMP)` is
  `1970-01-01 00:00:00.0015`.  Before this change, the result had no
  fractional seconds (`1970-01-01 00:00:01`).

- Incompatible change (user-defined preprocessors): connector metadata
  attributes are now `VariantValue`s instead of `Variant`s.
  `ConnectorMetadata::get_by_name` returns `Option<&VariantValue>`, and
  `ConnectorMetadata::get`, which took a `Variant` key, is removed.
  Replace a pattern such as `Some(Variant::String(topic))` with
  `Some(VariantValue::String(topic))`, where `topic` is a Rust `String`.
  `feldera_sqllib` re-exports `VariantValue`.  See
  [`ConnectorMetadata`](/sql/udf#connectormetadata).

- Incompatible change (connectors): some connector metadata attributes
  have new types.  Casts such as
  `CAST(CONNECTOR_METADATA()['avro_schema_id'] AS INT UNSIGNED)` and
  `CAST(CONNECTOR_METADATA()['kafka_headers'] AS MAP<STRING, VARBINARY>)`
  give the same results as before; only a program that reads the raw
  `VARIANT` value can see the difference.
  - The Avro format reports `avro_schema_id` as a `BIGINT` instead of an
    `INT UNSIGNED`.
  - The Kafka connector reports a header without a value as a `VARIANT`
    null instead of a SQL `NULL` in `CONNECTOR_METADATA()['kafka_headers']`.
  - In the `connector_metadata` parameter of the HTTP input connector, a
    non-negative integer is a `BIGINT` instead of a `BIGINT UNSIGNED`, and
    a number with more than 38 digits is rejected.

- Bug fix (SQL): a column `DEFAULT` that applies `TYPEOF` or `TO_JSON` to
  `CONNECTOR_METADATA()`, and a `VARIANT` column with
  `DEFAULT VARIANTNULL()`, failed to compile.  A column default now reads
  connector metadata as a `SqlVariant`, like every other `VARIANT` value,
  so building a pipeline also no longer reports a deprecation warning for
  each table and view.

- Bug fix (Delta Lake output connector): with the default
  `"variant_encoding": "variant"`, writing a `VARIANT` that holds some
  `DECIMAL` values, such as `1500000000` or `0.0000000001`, failed,
  although the Parquet variant encoding can hold them.  The connector now
  writes these values.

## v0.368.0

- In a multihost pipeline, a Kafka input connector can now divide the
  partitions of its topic among the hosts, and a Delta Lake or Iceberg input
  connector can divide the data files of its snapshot.  Set the new connector
  attribute [`distributed`](/connectors#distributed) to `true`.  See
  distributed connectors for
  [Kafka](/connectors/sources/kafka#distributed-connectors),
  [Delta Lake](/connectors/sources/delta#distributed-connectors), and
  [Iceberg](/connectors/sources/iceberg#distributed-connectors).

- Incompatible change (SQL): a cast from `DOUBLE` or `REAL` to `DECIMAL`
  now gives the same result as Calcite.  It uses the shortest decimal form
  of the value, then truncates it to the scale.  Before, the cast
  sometimes lost a digit or added digits: `CAST(0.29e0 AS DECIMAL(10, 5))`
  gave `0.28999` and now gives `0.29000`, and
  `CAST(-99.99e0 AS DECIMAL(38, 20))` gave `-99.99000000000000262144` and
  now gives `-99.99000000000000000000`.  A `REAL` is converted to `DOUBLE`
  first, so `CAST(CAST(0.1e0 AS REAL) AS DECIMAL(38, 20))` gives
  `0.10000000149011612000`.  An input format that gives a binary
  floating-point value for a `DECIMAL` column now also keeps all the
  digits of its shortest form, instead of only 16.  JSON input does not
  change.

- Python SDK: preserve view columns and their pandas types when an output batch is empty.

- Experimental: the Delta Lake output connector can keep a table equal to
  its view instead of appending a change log. Set `update_mode` to `merge`: the
  connector appends each new row version and marks the old one deleted
  in a deletion vector, so a reader sees one live row per key and a
  flush never rewrites a data file. An existing target table must have
  `delta.enableDeletionVectors` set, and the pipeline must be the only
  process writing rows to it. `auto_compact` has the
  connector compact the table itself, which reclaims the superseded
  rows. See [merge mode](/connectors/sinks/delta#merge-mode).

- Incompatible change (`VARIANT`, Rust UDFs): `VARIANT` values are
  implemented by the `SqlVariant` Rust struct.  This feature previously
  required `SET FELDERA_FLAT_VARIANT = 'ON'`.

  A user-defined function that takes or returns a `VARIANT` now receives
  `feldera_sqllib::SqlVariant`, which names whichever representation
  `VARIANT` uses, rather than the enum `feldera_sqllib::Variant`.
  `SqlVariant` is not an enum, so code that matched on `Variant::String(..)`
  and the other arms needs rewriting.  The enum is deprecated and will be
  removed.

  Because connectors still report record metadata as the enum, building a
  pipeline reports one deprecation warning per table and view, naming
  `Variant` in code the compiler generates rather than in anything you
  wrote.  Those warnings are harmless and go away with the enum.  Connector
  metadata itself will move to `SqlVariant` in a future release, so a
  preprocessor that matches on the arms of the enum will need rewriting
  then; see [`ConnectorMetadata`](/sql/udf#connectormetadata).

  The storage formats of the two representations are not compatible, so a
  pipeline with a `VARIANT` column rebuilds its state from scratch on
  upgrade: a view is recomputed from its inputs, and a table re-ingests from
  its connector.  The pipeline does not do this on its own.  It reports the
  tables and views it would rebuild and waits for approval, so an upgrade
  never discards state without consent.

  Setting [`FELDERA_FLAT_VARIANT`](/sql/grammar#experimental-options) to
  `OFF` keeps the previous behavior on both counts: the program's
  user-defined functions continue using the legacy representation and need
  no changes, and the pipeline resumes from its existing checkpoint instead
  of rebuilding.  Set it before the pipeline runs with the new
  representation: once the pipeline checkpoints, setting it no longer
  recovers the earlier state.

## v0.367.0

- Pipelines without fault tolerance no longer write a checkpoint on
  `SIGTERM`.  On Kubernetes, Force Stop also sends `SIGTERM`, so such a
  pipeline could keep a checkpoint the user did not ask for.

- Incompatible change (SQL compiler): a pipeline compiled with this release
  cannot reuse the state that an earlier release saved for its views.  When
  the pipeline resumes from such a checkpoint, it must bootstrap all its views
  from its tables, which takes more time than a typical bootstrap.  Materialized tables can reuse their existing saved state.

- Incompatible change (SQL compiler): a pipeline whose program uses `NOW()`
  cannot resume from a checkpoint that an earlier release saved.
  Bootstrapping a pipeline compiled with a previous version of the
  compiler will be impossible. After recompilation stop the pipeline, clear its storage, and start it again.  The
  pipeline then ingests all its input data again.

- Avro input connector: the new `cdc_field` property names a field that holds
  the operation type of each raw Avro record: `I` (insert), `U` (upsert), or
  `D` (delete).  A Feldera Avro output connector with `cdc_field` set writes
  these values.  See
  [Ingesting change data capture (CDC) records](/formats/avro#ingesting-cdc-records).

- Incompatible change (pipeline process): the pipeline binary reads its
  configuration file as JSON only, so its `--config-file` argument must name
  a JSON file. The pipeline manager writes `config.json` and no longer writes
  `config.yaml`. A pipeline binary has preferred `config.json` since release
  0.155.0, so a pipeline pinned to that release or a later one is not
  affected. In the Enterprise edition, the pipeline `ConfigMap` carries only
  `config.json`.

- Bug fix (Iceberg input connector): in `snapshot_and_follow` mode, a pipeline
  that restarted from a checkpoint taken after the connector read the
  initial snapshot read that snapshot again, so a table without a primary
  key got duplicate rows.  Now the connector continues to follow the table
  after the last snapshot that it ingested.  A checkpoint taken before this
  fix still makes the connector read the snapshot again once.  See
  [Iceberg input connector](/connectors/sources/iceberg).

- Deprecation (pipeline and connector configuration): every size setting now
  takes a string with a unit, in the format Kubernetes uses for a quantity,
  such as `"16G"`, `"4Gi"`, `"512Mi"` or `"4096"`. Accepted units are `k`,
  `M`, `G`, `T`, `P` and `E` (powers of a thousand) and `Ki`, `Mi`, `Gi`,
  `Ti`, `Pi` and `Ei` (powers of 1024), each with or without a trailing `B`;
  a bare number is a number of bytes. A setting whose old name counted
  megabytes or mebibytes refuses a quoted number with no unit, such as
  `"16000"`, since the unquoted `16000` meant megabytes: write `"16G"`. Each
  setting loses the unit from its name, so `memory_mb_max` becomes
  `memory_max`, and the settings whose name carried no usable unit take a
  name that says what they measure, as the table below shows. The old name remains a deprecated alias of the new one
  and takes the bare number it always took, so an existing configuration
  keeps working, and the pipeline logs a warning that names the setting and
  the value to write instead. Writing both names of one setting is an error.
  The old names are removed no earlier than release 0.369.0.

  The NATS consumer's `max_bytes` is not part of this scheme: it is a NATS
  pull option passed through as NATS spells it.

  | Old name (unit)                          | New name                       |
  |------------------------------------------|--------------------------------|
  | `max_rss_mb` (MB)                        | `max_rss`                      |
  | `datafusion_memory_mb` (MB)              | `datafusion_memory`            |
  | `storage.cache_mib` (MiB)                | `storage.cache_size`           |
  | `storage.min_storage_bytes` (bytes)      | `storage.min_spill_size`       |
  | `storage.min_step_storage_bytes` (bytes) | `storage.min_step_spill_size`  |
  | `resources.memory_mb_min`, `resources.memory_mb_max` (MB) | `resources.memory_min`, `resources.memory_max` |
  | `resources.storage_mb_min`, `resources.storage_mb_max` (MB) | `resources.storage_min`, `resources.storage_max` |
  | `resources.autoscaling.storage.scale_threshold_available_mb` (MB) | `resources.autoscaling.storage.scale_threshold_available` |
  | connector `max_queued_bytes` (bytes)     | `max_queued_size`              |
  | `dev_tweaks.storage_mb_max` (MiB)        | `dev_tweaks.storage_max`       |
  | `dev_tweaks.fbuf_slab_bytes_per_class`, `lazy_input_map_key_block_bytes`, `exchange_channel_capacity_bytes` (bytes) | `fbuf_slab_size_per_class`, `lazy_input_map_key_block_size`, `exchange_channel_capacity` |
  | File input `buffer_size_bytes` (bytes)   | `buffer_size`                  |
  | DynamoDB and Postgres output `max_buffer_size_bytes` (bytes) | `max_buffer_size` |
  | Postgres CDC `batch.max_bytes` (bytes)   | `batch.max_size`               |
  | `deployment_config.resources.memory_mb_min`, `memory_mb_max` (MB) | `memory_min`, `memory_max` |

  For a client that reads the configuration back:

  - A configuration is stored under the new names the next time it is saved,
    and the API then returns it under those names, as `"16G"` rather than
    `16000`. A pipeline stored before this change and not saved since comes
    back under the old names, so a client must accept either.
  - The OpenAPI schema lists only the new names.
  - The Python SDK's `Resources`, `Storage` and `RuntimeConfig` take the new
    arguments as strings such as `"16Gi"`, and read them back from either
    spelling. The old arguments and attributes such as `memory_mb_max` remain
    as deprecated properties that return a whole number of the old unit and
    warn. The SDK writes each setting to the server under the name it was
    given, so code that uses the old arguments keeps working against an
    older server.
  - The web console reads the memory and storage limits of a pipeline from
    either spelling.

  Upgrade `fda` together with the server. An `fda` older than this change
  reads a configuration stored under the new names as if those settings were
  unset. `fda set-config` takes `memory_min`, `memory_max`, `storage_min`,
  `storage_max`, `max_rss`, `datafusion_memory` and `min_spill_size` as
  sizes; its megabyte and byte keys keep working and say which key to use.

  When the pipeline manager starts a pipeline pinned to an older runtime with
  `runtime_version`, or one compiled by an earlier release and not yet
  updated, it writes the pipeline's configuration under the old names, in the
  runtime configuration and in every connector. A size that is not a whole
  number of the old unit rounds up, so a small limit never becomes `0`. A
  runtime from before the duration rename gets both the old duration and the
  old size names; one from between the two renames gets only the old size
  names. The configuration stored by the API is not changed.

- Incompatible change (pipeline process): the pipeline binary reads its
  configuration file as JSON only, so its `--config-file` argument must name
  a JSON file. The pipeline manager writes `config.json` and no longer writes
  `config.yaml`. A pipeline binary has preferred `config.json` since release
  0.155.0, so a pipeline pinned to that release or a later one is not
  affected. In the Enterprise edition, the pipeline `ConfigMap` carries only
  `config.json`.

## v0.366.0

- Incompatible change (ad-hoc queries): the `hash` result format and
  `Pipeline.query_hash()` in the Python SDK return a different hash for the
  same rows than earlier releases.  Compare only hashes taken from the same
  release.

- Incompatible change (ad-hoc queries and connector filters): ad-hoc queries,
  and the `filter` and `snapshot_filter` properties of the Delta Lake and
  Iceberg connectors, now evaluate some SQL differently.  Filters that compare
  a timestamp or date with a string, such as `ts > '2024-01-01'`, are not
  affected.
  - A number compared with a string is compared as a number, not as text.
    For example, `bigint_col BETWEEN '10' AND '20'` now selects the values
    from 10 to 20.  A string that is not a number makes the query fail,
    instead of matching nothing.
  - `sqrt` of a negative number and `power(0, -1)` fail, instead of returning
    NaN and infinity.
  - A scalar subquery that returns more than one row fails.
  - `median` of an integer column returns a floating-point value.
  - `-0.0` and `0.0` are equal and group together.
  - `EXTRACT(ISODOW FROM ...)` returns 1 (Monday) to 7 (Sunday), instead of
    0 to 6.
  - `CAST(json_get(...) AS VARCHAR)` returns the JSON text of a number,
    boolean, object or array, instead of NULL.
  - `values` is no longer accepted as a column alias without `AS`: write
    `SELECT x AS values`, not `SELECT x values`.

- Incompatible change (Delta Lake connectors): DynamoDB commit locking on S3
  is no longer supported.  If the
  [storage parameters](/connectors/sinks/delta#storage-parameters) set
  `AWS_S3_LOCKING_PROVIDER = 'dynamodb'`, the connector logs an error and
  ignores it.  Commits use conditional writes, which stop two writers from
  overwriting each other's commit on a store that supports them, such as
  Amazon S3.

- Incompatible change (Delta Lake connectors): the connector properties
  `aws_profile`, `aws_role_arn`, `aws_web_identity_token_file` and
  `aws_role_session_name` no longer have an effect.  Set the matching
  environment variables (`AWS_PROFILE`, `AWS_ROLE_ARN`,
  `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_SESSION_NAME`) in the pipeline's
  environment instead, as IRSA on Amazon EKS does.  `aws_region` still selects
  the S3 region, but to assume an IAM role, also set `AWS_REGION` in the
  environment.  Other properties, such as `aws_access_key_id` and
  `aws_secret_access_key`, work as before.

- Delta Lake input connector: in `snapshot` mode, an empty string in a string
  partition column now reads as `''` instead of NULL, the same as in `follow`
  mode.  A `filter` or `snapshot_filter` that compares a string partition
  column with a number, such as `part = 2024`, now reads all files instead of
  only the matching partition, and fails if a partition value is not a number.
  Write `part = '2024'` instead.

- Iceberg input connector:
  - When the connector reads a snapshot, it matches the columns of a data file
    without field ids by the table's `schema.name-mapping.default` property,
    instead of by column position.
  - The `gcs.service.path` property is renamed to `gcs.service.host`.  The old
    name still works.
  - Each read call has a time limit, set by `opendal.io-timeout-ms`.  The
    default is 60 seconds.

- Incompatible change (Parquet and Delta Lake output, ad-hoc queries): a `MAP`
  value with a NULL key can no longer be written to Parquet or Delta Lake, or
  returned by an ad-hoc query.  This fails with `cannot serialize null into
  non-nullable array`.  Parquet does not allow NULL map keys.

- Deprecation (pipeline and connector configuration): every duration setting
  now takes a string with a unit, such as `"500ms"`, `"30s"`, `"1h30m"` or
  `"30d"`. Accepted units are `ns`, `us` (or `µs`), `ms`, `s`, `m`, `h`, and
  `d`, and several terms in a row are summed. Most settings keep their name
  with the unit dropped, so `clock_resolution_usecs` becomes
  `clock_resolution`; the others take a new name, as the table below shows.
  The old name remains a deprecated alias of the new one, so an existing
  configuration keeps working, and the pipeline logs a warning that names the
  setting and the value to write instead. Writing both names of one setting
  is an error. The old names are removed no earlier than release 0.368.0.

  The Delta connector's `log_retention_duration` is not part of this scheme:
  it passes a `"interval 30 days"` string through to Delta Lake and keeps its
  own syntax.

  | Old name (unit)                        | New name                            |
  |-----------------------------------------|--------------------------------------|
  | `max_buffering_delay_usecs` (µs)        | `max_buffering_delay`       |
  | `clock_resolution_usecs` (µs)           | `clock_resolution`          |
  | `provisioning_timeout_secs` (s)         | `provisioning_timeout`      |
  | `fault_tolerance.checkpoint_interval_secs` (s) | `fault_tolerance.checkpoint_interval` |
  | `storage.backend.config.ioop_delay` (ms) | `storage.backend.config.ioop_latency` |
  | `storage.backend.config.sync.pull_interval` (s) | `storage.backend.config.sync.standby_pull_interval` |
  | `storage.backend.config.sync.push_interval` (s) | `storage.backend.config.sync.checkpoint_push_interval` |
  | `storage.backend.config.sync.retention_min_age` (days) | `storage.backend.config.sync.min_retention` |
  | `max_output_buffer_time_millis` (ms)    | `max_output_buffer_time`    |
  | URL input `pause_timeout` (s)           | `pause_linger`             |
  | Kafka input `group_join_timeout_secs` (s) | `group_join_timeout`      |
  | Kafka output `initialization_timeout_secs` (s) | `initialization_timeout` |
  | NATS `connection_timeout_secs`, `request_timeout_secs`, `inactivity_timeout_secs`, `retry_interval_secs`, `publish_timeout_secs` (s) | the same names without `_secs` |
  | NATS consumer `max_expires` (`{secs, nanos}` object) | `max_expiry`  |
  | Pub/Sub `timeout_seconds`, `connect_timeout_seconds` (s) | `timeout`, `connect_timeout` |
  | Avro `registry_timeout_secs` (s)        | `registry_timeout`          |

  For a client that reads the configuration back:

  - A configuration is stored under the new names the next time it is saved,
    and the API then returns it under those names. A pipeline stored before
    this change and not saved since comes back under the old names, so a
    client must accept either.
  - The OpenAPI schema lists only the new names.
  - The Python SDK's `RuntimeConfig` reads `.clock_resolution` and the other
    duration attributes as strings such as `"1ms"`, whichever name the
    configuration holds. The old attributes such as `.clock_resolution_usecs`
    remain as deprecated properties that return a whole number of the old
    unit and warn. The SDK writes each setting to the server under the name
    it was given, so code that uses the old arguments keeps working against
    an older server.
  - An output connector stored by an earlier release shows its buffer time as
    `"213503982334d14h25m51s615ms"`. This is the old default of 2^64 - 1
    milliseconds, means the same, and can be left alone.

  Upgrade `fda` together with the server. An `fda` older than this change
  reads a configuration stored under the new names as if those settings were
  unset, and `fda set-config` then writes defaults over every duration
  setting it did not change.

  When the pipeline manager starts a pipeline pinned to an older runtime with
  `runtime_version`, or one compiled by an earlier release and not yet
  updated, it writes the pipeline's configuration under the old names, in the
  runtime configuration and in every connector. A value that is not a whole
  number of the old unit rounds up, so a short timeout never becomes `0`. The
  configuration stored by the API is not changed. In the Enterprise edition,
  pinning a runtime older than this change does not compile, because the
  platform's enterprise crates, which such a pipeline builds against, use the
  new settings. Also in the Enterprise edition, checkpoint garbage collection
  now keeps a checkpoint for the full `min_retention`: it no longer subtracts
  a one-hour allowance for clock skew, so a checkpoint may be kept up to an
  hour longer than before.

  In a rolling upgrade of a pipeline with a standby, upgrade the standby
  before the leader: a standby on an earlier release cannot read a checkpoint
  the upgraded leader writes.

  `fda set-config` takes `max_buffering_delay` and `clock_resolution` as
  durations, and its `checkpoint_interval` key accepts a duration such as
  `5m` as well as the bare number of seconds it took before.

- Pipelines write a checkpoint on `SIGTERM` before they exit.  See
  [Writing checkpoints](/pipelines/fault-tolerance#writing-checkpoints).

- Bug fix (Python SDK): `Pipeline.checkpoint(wait=True)` returned normally
  when the checkpoint failed.  It now raises `RuntimeError` with the error
  the pipeline reported, as `Pipeline.sync_checkpoint(wait=True)` already
  did.

- Bug fix (Python SDK): the connector methods (`input_connector_stats()`,
  `pause_input_connector()`, `generate_completion_token()` and the others)
  failed with `UnknownEndpoint` for a quoted table or view name that contains
  a character such as `#`, `?`, `%` or `/`.

- The pipeline manager's `--pg-embed-port` option (environment variable
  `FELDERA_PG_EMBED_PORT`) sets the port of the embedded Postgres instance,
  which was fixed at 8082.  The default is still 8082.

## v0.365.0

- The Kafka output connector now writes keyed messages with exactly-once
  fault tolerance, for example from the JSON `debezium` format or from
  `key_fields`.  These messages were previously reported as errors and not
  written.  Messages with the same key now go to the same partition in order,
  so consumers can share a topic's partitions.  Keyless messages are written
  as before.  Tombstones are still not supported in this mode.  See
  [message keys with exactly-once fault tolerance](/connectors/sinks/kafka#message-keys-with-exactly-once-fault-tolerance).

- New connector (`nats_output`): write view output to a NATS subject. The
  connector publishes to JetStream: each message is acknowledged by the
  server before the pipeline moves on, every message carries a `Nats-Msg-Id`
  derived from its content so that output replayed after a restart is
  deduplicated by the server within the stream's duplicate window, and
  static headers can be attached to every message. The message size limit is
  discovered from the bound stream at connect time (the stream's
  `max_message_size`, else the server's max payload) and can be overridden;
  a record over the limit fails the pipeline with an error naming the record
  and the limit, instead of reaching the server. See
  [NATS output connector](/connectors/sinks/nats).

- New experimental option (SQL): `FELDERA_LAZY_UPSERT = ON` makes the
  pipeline use an optimized implementation for tables with a primary
  key.  This implementation does not support partial updates (JSON
  `update` events).  The option is off by default.  A change of the
  option can make the pipeline re-ingest its input data.  See
  [`FELDERA_LAZY_UPSERT`](/sql/grammar#experimental-options) and
  [Bootstrapping](/pipelines/modifying#bootstrapping).

- Experimental (Enterprise, Kubernetes): `deployment_config` in
  `PATCH /v0/pipelines/{name}` changes the CPU and memory of a running pipeline
  without a restart, and `GET` returns them.  The resize lasts across restarts until storage is
  cleared or CPU or memory is changed in the runtime configuration.  Enable it with the Helm value `kubernetesRunner.enablePipelineResize`.  See
  [Resizing a running pipeline](/pipelines/configuration#resizing-a-running-pipeline).

- Behavior change (Enterprise, Kubernetes): pipeline StatefulSets now use the
  `OnDelete` update strategy.  To apply StatefulSet changes (e.g.,
  `kubectl rollout restart`, `kubectl edit`, etc.), delete the pod.

- The Kafka output connector with exactly-once fault tolerance no longer
  forces `batch.size`, `batch.num.messages` and `linger.ms` to their
  minimums, which sent every message in its own request and limited
  throughput.  librdkafka's defaults now apply, so output batches messages,
  and large transactions finish before the transaction timeout.  The three
  options can now be set in `fault_tolerance.producer_options`; before, any
  other value was rejected.  See
  [fault tolerance options](/connectors/sinks/kafka#fault-tolerance-options).

## v0.362.0

- Incompatible change (SQL): the `emit_final` property of a view must
  specify a column name.  The documentation also allowed a column number,
  such as `'emit_final' = '0'`, but the compiler ignored numeric values:
  the view emitted every change, as if it had no `emit_final` property.  A column
  number is now a compilation error.  See
  [`emit_final`](/tutorials/time-series#emitting-final-values-of-a-view-with-emit_final).

- Incompatible change (SQL): a view with an `emit_final` property can no
  longer be used in the definition of another view.  The other view read
  the rows before `emit_final` held them back, not the final rows.  Define
  a separate view without `emit_final` and use that view instead.  See
  [`emit_final`](/tutorials/time-series#emitting-final-values-of-a-view-with-emit_final).

- Bug fix (SQL): casting a `DATE`, `TIMESTAMP`, or `TIMESTAMP WITH TIME
  ZONE` to a string now pads the year to four digits:
  `CAST(DATE '0001-01-01' AS VARCHAR)` is `'0001-01-01'`.  For years
  before 1000 the result used to omit the leading zeros (`'1-01-01'`).

## v0.360.0

- Storage now uses LZ4 compression by default, instead of Snappy.  LZ4
  compresses better in about the same amount of time and decompresses
  several times faster.

- Incompatible change (SQL): `PARSE_JSON` now fails at runtime if its
  argument is not valid JSON.  It used to return a value that `IS NULL`
  did not recognize as `NULL`, although the documentation promised a SQL
  `NULL`.  The new function `TRY_PARSE_JSON` returns a SQL `NULL` for
  invalid JSON; replace `PARSE_JSON` with `TRY_PARSE_JSON` in programs
  whose input may hold invalid JSON.  See
  [`TRY_PARSE_JSON`](/sql/json#try_parse_json).

## v0.358.0

- Incompatible change (SQL): a `RANGE` window frame with a bound of the
  form `n PRECEDING` or `n FOLLOWING` now requires an `ORDER BY` column
  that cannot be `NULL`.  A program using e.g.,
  `RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW`
  over a nullable timestamp, now fails to compile.  This can be worked around
  by declaring the column `NOT NULL`, or by filtering out the `NULL` values first,
  for example with `WHERE ts IS NOT NULL`.  See [Unsupported
  operations](/sql/unsupported-operations#range-frames-with-offsets-over-nullable-columns).

- Bug fix (Python SDK): `Pipeline.listen()` and `Pipeline.foreach_chunk()`
  returned a `NULL` value of a `CHAR` or `VARCHAR` column as the string
  `'None'`.  These columns now have the pandas type `string`, so a `NULL`
  value is a missing value (`None` in `to_dict()`), and `pandas.isna()`
  finds it.

- NATS input connector: retries now back off exponentially with jitter,
  from `retry_interval` up to the new `retry_max_interval`
  (default `5m`). A connector that previously retried every 5 seconds now
  waits up to 5 minutes between attempts while NATS stays unavailable; set
  `retry_max_interval` equal to `retry_interval` to restore a fixed
  interval. The new optional `retry_max_attempts` stops the connector with a
  fatal error after that many consecutive failed retries.

- NATS input connector: JetStream consumers are now always named
  `<prefix>_<uuid>`, where the prefix is `consumer_config.name` or the table
  name, and are deleted when the connector pauses, stops, retries, or finishes
  a replay, instead of waiting for the server to expire them. A consumer whose
  create request timed out is deleted too, since an overloaded server may
  still create it after the client has given up.

- NATS input connector: new metrics `input_connector_nats_consumers_created_total`,
  `input_connector_nats_consumers_deleted_total`,
  `input_connector_nats_consumer_delete_failures_total`,
  `input_connector_nats_retries_total`, `input_connector_nats_consecutive_failures`,
  and `input_connector_nats_retry_state`.

- NATS input connector: the pipeline name is now injected into the JetStream
  consumer's metadata under the `pipeline` key, so consumer metrics can be
  correlated with pipeline metrics (e.g. `prometheus-nats-exporter` with
  `-jsz_consumer_meta_keys=pipeline`).

## v0.356.0

- Bug fix (SQL): `DATEDIFF(QUARTER, left, right)` mixed whole years with
  calendar quarters and often returned wrong values; for example,
  `DATEDIFF(QUARTER, DATE '2020-06-15', DATE '2021-01-01')` returned -1
  instead of 2. It now divides the elapsed months by 3, as
  `TIMESTAMPDIFF(QUARTER, left, right)` does, so views using it may produce
  different results after they are recompiled.

- Incompatible change (user-defined aggregates): the accumulator type of a
  user-defined aggregate written in Rust must now implement
  `dbsp::dynamic::OrdRepr` for its rkyv archived form, so that an archived
  value can be ordered against an unarchived one without deserializing it.
  Storage searches file-backed data by comparing archived keys, and every
  type that can be a key or a value of a Feldera collection needs the
  comparison; the same therefore holds for any type used as a key or a
  value with the `dbsp` crate's Rust API. A type whose `Archive` and `Ord`
  are both derived can add `#[derive(feldera_macros::OrdRepr)]`, which
  compares the fields in the order `#[derive(Ord)]` does. A type with a
  hand-written `Archive` implementation, such as the `I256Wrapper`
  accumulator in the documentation, needs a hand-written
  `impl OrdRepr<T> for ArchivedT` whose `ord_cmp` agrees with the type's
  `Ord` on every pair of values; a disagreement makes lookups return wrong
  rows. Without the implementation the pipeline fails to compile with
  `the trait bound ... OrdRepr<...> is not satisfied`. See
  [User-defined aggregates](/sql/udf#user-defined-aggregates).

## v0.352.0

- Cluster monitoring data that has gone stale is now reported as such
  instead of being served as current. The cluster monitor is the only
  writer of cluster monitor events, and in the enterprise edition it runs
  within the runner, so when the runner dies, its last write kept reporting
  every service healthy indefinitely. Once the latest event is older than
  30 minutes it carries `stale: true`, `GET /v0/cluster_healthz` reports
  `all_healthy: false` and answers `503`, and the web console shows a
  banner instead of an "Operational" status. This also affects retries:
  the Rust and Python clients call that endpoint after a `502` to decide
  whether to retry immediately, so while monitoring is down they wait
  their fixed pause instead.

## v0.351.0

- Incompatible change (PostgreSQL CDC input connector): an unqualified
  `source_table` names a table in the `public` schema. A pipeline whose
  `source_table` gives a bare name for a table outside `public` no longer
  matches that table, and fails to start with an error that lists the tables
  the publication carries. Give the qualified name instead, for example
  `"sales.orders"`. See
  [PostgreSQL CDC input connector](/connectors/sources/postgresql-cdc).

- The PostgreSQL CDC input connector never checkpoints part of a table's
  initial read. It blocks checkpoints and suspend requests until the whole read
  has reached the circuit and the connector's replication state records it,
  which can take as long as the read of a large table, longer while the
  pipeline is paused, and may need a forced stop. A pipeline that stops or
  crashes before a read finishes, a fault-tolerant pipeline that starts with no
  checkpoint, and a pipeline that resumes from a checkpoint taken before a
  later read of the table finished all read the table again; a primary key on
  the Feldera table makes the repeated rows replace the originals. After
  upgrading, a fault-tolerant pipeline whose table had no changes since its
  initial read reads it once more, because earlier checkpoints carry no record
  of the read. See
  [PostgreSQL CDC input connector](/connectors/sources/postgresql-cdc).

- Bug fix (PostgreSQL CDC input connector): a fault-tolerant pipeline no longer
  loses changes when it crashes. The connector reads changes in batches, and it
  could tell PostgreSQL that a batch was safely held while part of that batch
  was still on its way into the pipeline. A checkpoint taken at that moment
  held only the part that had arrived, while PostgreSQL, told it could move on,
  stopped offering the rest, so a crash before the next checkpoint lost those
  changes. The connector now reports a batch only once all of it has arrived,
  and waits for the checkpoint that holds it rather than for one that may
  predate it when an output connector runs behind. Stopping a pipeline now also
  reports the batches a checkpoint already holds, instead of leaving them
  unreported: an unreported batch made the next start read the whole source
  table again, which a large table made expensive (#7122). See
  [PostgreSQL CDC input connector](/connectors/sources/postgresql-cdc).

- The PostgreSQL CDC input connector moves to a newer etl. It no longer fails
  intermittently with `Missing shared table state` when a table hands off from
  its initial read to streaming. etl runs more migrations on the source
  database: a second source migration extends its `ALTER TABLE` event trigger
  to `ALTER PUBLICATION`, which needs the same superuser privileges as the
  first, and four state-store migrations, one of which retypes the
  `snapshot_id` columns in schema `etl`, so an earlier Feldera version cannot
  start a CDC pipeline against a source database this version has migrated
  unless the `etl` schema is dropped first, which repeats every table's
  initial read. The initial read uses etl's current defaults: batches of up to
  32 MiB instead of 8 MiB and four copy connections per table instead of two.
  See [PostgreSQL CDC input connector](/connectors/sources/postgresql-cdc).

## v0.350.0

- The pipeline logs stream can be resumed instead of replayed from the
  start of the buffer. Passing `cursor=<epoch>:<sequence>` to
  `GET /v0/pipelines/{pipeline}/logs` returns only the lines that follow
  that position, and the response reports where the stream starts in the
  `feldera-logs-epoch`, `feldera-logs-seq` and `feldera-logs-gap`
  headers. A request without a `cursor` behaves as before. In Python, use
  `Pipeline.resume_logs` or `FelderaClient.resume_pipeline_logs`, which
  returns the open stream and its `LogPosition`.

- Bug fix (Delta Lake input connector, `cdc` mode): a CDC read no longer
  decodes columns the pipeline does not need. A column the SQL table
  never declares, and that no connector expression names, is left out of
  the read. This also fixes a transaction such as `UPDATE` or `MERGE`
  that rewrote a file while changing only such a column: its `add` and
  `remove` actions did not cancel, and the connector re-emitted the
  rewritten rows as inserts (#7116).

- Bug fix (Delta Lake input connector): a Unity Catalog Uniform table read
  every column as NULL in `follow` and `cdc` mode and in the follow half of
  `snapshot_and_follow`.  Its columns are now matched by field id.

- Bug fix (Delta Lake input connector, `cdc` mode): a `uc://` table read no
  rows from a commit's files unless they carried a deletion vector.  Such a
  table's location is path-less, so the listing the read planned resolved to
  nothing (#7112).

- Bug fix (Delta Lake input connector): a struct nested in an array or a map
  of a column-mapped table read its neighbor's values in `follow` and `cdc`
  mode, because its fields were paired by name and such a file shares no field
  name with the table's schema.

- Bug fix (Delta Lake input connector, `snapshot` mode): a struct nested in an
  array or a map of an id-mapped table read its fields exchanged when the log
  listed them in a different order than the data file.  A container's children
  are now relabeled by field id before the struct cast pairs them (#7279).

- Incompatible change (Delta Lake input connector): in `follow` and `cdc` mode
  a data file holding a null element of an array or a map the Delta table
  declares `NOT NULL` is now rejected.  Such a file used to read through, so a
  pipeline ingesting one now fails where it did not before.

- Incompatible change (SQL compiler): the `WATERMARK` column annotation is
  removed, and a table that declares one no longer compiles.  There is no
  replacement. The annotation was experimental and undocumented, and a table that
  combined it with a `PRIMARY KEY` never compiled.  `WATERMARK` is no longer a
  reserved keyword, so a program may use it as an identifier, and a column's
  `watermark` property no longer appears in a program's schema.

- The Kafka connector's `sasl.mechanism = OAUTHBEARER` authentication can now
  target GCP Managed Service for Apache Kafka, in addition to AWS MSK. Set the
  new `oauth_provider` field to `gcp` to mint tokens from Google Application
  Default Credentials, including the GKE metadata server under Workload
  Identity. See
  [Kafka input connector](/connectors/sources/kafka#how-to-write-connector-config) (#6886).

- The NATS input connector implements the authentication methods its
  schema already declared: a bare `nkey` seed (Ed25519
  challenge-response), `jwt` with the seed that signs the connection
  nonce (decentralized/operator-mode auth with the JWT and seed as two
  secrets rather than one `.creds` file), `token`, and
  `user_and_password`. Previously only `credentials` took effect and
  the rest were silently ignored; configuring more than one method is
  now rejected. A new `tls` section in `connection_config` sets
  `require_tls` and `root_certificates_file` for servers whose
  certificates a private CA signs. See
  [NATS input connector](/connectors/sources/nats).

- Behavior change (SQL compiler): a program that declares `LATENESS`,
  declares an `append_only` table, or filters with `NOW()` now gets an
  `Unbounded state` warning for each join, aggregate, `DISTINCT`,
  window function, or primary-key index whose state may grow without
  bound. Existing pipelines of this kind compile with warnings, and a
  program that sets `FELDERA_WARNINGS_ARE_ERRORS = ON` fails to compile
  until the state is bounded or the warning is silenced with
  `SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON`. See
  [Unbounded state warnings](/sql/streaming#unbounded-state-warnings).

- The SQL compiler emits the warning `Floating point equality` for
  constructs that compare `REAL` or `DOUBLE` values for equality:
  comparison operators, `IN`, `GROUP BY`, `DISTINCT`, `UNION`,
  `INTERSECT`, `EXCEPT`, `PARTITION BY`, `NATURAL JOIN`, `USING`, and
  the ties of `RANK`, `PIVOT`, and the array and map functions that
  compare elements or keys.  Each warning points at the clause that
  compares.  `SET FELDERA_IGNORE_WARNING_FLOATING_POINT_EQUALITY = ON`
  silences it; a program that sets `FELDERA_WARNINGS_ARE_ERRORS` and
  compares floating point values no longer compiles until it does.
  See [comparing floating point values](/sql/comparisons#comparing-floating-point-values).

## v0.344.0

- The Delta Lake and Iceberg input connectors read a `VARIANT` column
  stored in the Parquet variant binary encoding, which is how Delta
  Lake's `variant` type stores one. Values keep the types the writer
  encoded, so a date inside a `VARIANT` arrives as a date rather than
  as a string. A `VARIANT` column stored as JSON text still reads as
  before, and the two can sit side by side in one table.

- Breaking change (Delta Lake output connector): a `VARIANT` column is
  now written as the Delta `variant` type rather than as JSON text in a
  `string` column, so values keep the types they have in Feldera. Set
  `variant_encoding` to `json_string` for the previous encoding, which
  is also what appending to a table whose `VARIANT` column is already a
  `string` requires. See
  [VARIANT](/connectors/sinks/delta#variant).

## v0.343.0

- The `bloom_false_positive_rate` storage setting now applies when a
  Bloom filter is read as well as when it is written.  Lowering it and
  restarting a pipeline reduces Bloom filter memory without rewriting
  any batches, and raising it again restores the accuracy the batches
  were written with.  See [Memory management](/operations/memory).

  Batches written at a rate finer than 0.1 use a new filter format, so
  a checkpoint written by this or a later version cannot be resumed by
  an earlier version.  Checkpoints written by earlier versions continue
  to be read.

## v0.340.0

- Output connectors can be paused, like input connectors: a paused
  output connector discards the output of its view instead of writing it
  to its sink, which lets a pipeline run on while a sink is unavailable.
  Set `paused` in the connector configuration to create it paused, and
  use `POST /v0/pipelines/{pipeline}/views/{view}/connectors/{connector}/{start,pause}`
  or `fda connector <pipeline> <view> <connector> start|pause` at
  runtime. The connector status reports a `paused` field, the web console
  shows it, and the paused state survives a restart. Output produced
  while a connector is paused is not replayed when it is started. See
  [connector orchestration](/connectors/orchestration#output-connectors).

- Python: `Pipeline.pause_input_connector` and
  `Pipeline.start_input_connector` (and their `FelderaClient`
  counterparts) name the kind of connector they act on, matching the new
  `pause_output_connector` and `start_output_connector`.
  `pause_connector` and `resume_connector` still work but are
  deprecated and now raise a `DeprecationWarning`.

- Breaking change (fda): `--auth-token-command` and
  `FELDERA_AUTH_TOKEN_COMMAND` are removed. `--oidc-token-file` and
  `FELDERA_OIDC_TOKEN_FILE` take the path of a file holding a bearer
  token, which `fda` reads once per invocation; `feldera/oidc-auth-action`
  v3.0.1 and later export that variable. For a command that prints a
  token, pass its output as `--auth "$(...)"`.

## v0.337.0

- Breaking change (SQL): comparing a `UUID` with a character or binary value
  now converts that value to a `UUID`, the same direction as comparing a
  string with a number.  Previously the `UUID` was converted to the other
  operand's type, so `u <> ''` was always `FALSE`.  A value that does not
  denote a `UUID` is now a runtime error rather than a comparison that
  silently fails (#6883).

- Breaking change (SQL): converting a string to a `UUID` now follows
  PostgreSQL: 32 hexadecimal digits of either case, optionally enclosed in
  braces, optionally separated by a hyphen after any complete group of four
  digits.  Forms such as `123e4567e89b12d3a456426655440000` and
  `{123e4567-e89b-12d3-a456-426655440000}` are now accepted, while the URN
  form `urn:uuid:123e4567-e89b-12d3-a456-426655440000` is rejected, as are
  strings with leading or trailing blanks.  Malformed strings are rejected
  instead of denoting a different `UUID`: the literal `UUID '1-2-3-4-5'`
  used to mean `00000001-0002-0003-0004-000000000005`.  `UUID` literals
  follow the same rules as the cast.  Converting a binary value to a `UUID`
  now requires exactly 16 bytes; a longer value used to be truncated.  See
  [UUID operations](https://docs.feldera.com/sql/uuid).

- `/checkpoint` and `/checkpoint/sync` now return an `incarnation_uuid`
  that can be used with their corresponding status calls to detect if
  the pipeline restarts.  If it does, the operation itself must be restarted
  (the most common use of the Python API does this automatically).

## v0.333.0

- Breaking change (SQL): `=`, `<>` and `!=` are no longer allowed between
  `ROW` values, so some programs that used to compile are now rejected.
  The previous implementation of these operations did not follow the
  standard SQL semantics, which requires that `ROW(NULL) = ROW(NULL)` evaluates
  to `NULL` (in our implementation it would evaluate to `TRUE`).

  Instead of these operators, use `IS NOT DISTINCT FROM` (or its
  shorthand `<=>`) and `IS DISTINCT FROM` instead.  A user-defined type declared with
  `CREATE TYPE ... AS (...)` is a `ROW` type, so the restriction covers its
  values too.

  The restriction also covers the forms that ask for `ROW` equality without
  writing `=`: a join condition, `NATURAL JOIN`, `USING`, `IN`,
  `CASE value WHEN`, `NULLIF`, and a comparison between two row constructors
  such as `(a, b) = (c, d)`.  See
  [comparing `ROW` values](https://docs.feldera.com/sql/comparisons#comparing-row-values)
  for the accepted rewrite of each form.

- Joining on `ROW` values is now supported, using
  `ON left.r IS NOT DISTINCT FROM right.r` (#3398).

## v0.330.0

- Feldera's membership table now authorizes every login: a user acts
  in the tenants they hold a membership in, whether or not the token's
  `tenants` claim names them. The claim, the issuer tenant, and the
  per-`sub` personal tenant become provisioning strategies that create
  memberships at login, gated by the new
  `authorization.provisionOnLogin` (default `true`). Set it to `false`
  so that access comes only from memberships granted through
  `POST /v0/tenant/users` and the web console, with no claim mapping
  maintained at the identity provider. See
  [Tenant Assignment Strategies](/get-started/enterprise/authentication#tenant-assignment-strategies)
  and the
  [migration guide](/get-started/enterprise/authentication#migrating-to-feldera-managed-memberships).

- Breaking change (revocation): narrowing a token's `tenants` claim no
  longer revokes access, because membership rows from past logins stay
  live. While `provisionOnLogin` is `true`, removing a member does not
  keep them out either: the claim re-enrolls them on their next login,
  so full revocation takes both levers. Audit memberships per tenant
  with `GET /v0/tenant/users` before or right after upgrading, and see
  [Revoking access](/get-started/enterprise/authentication/roles#revoking-access).
  Managed tenancy (the `tenants` claim) is deprecated in favor of
  Feldera-managed memberships. Two smaller visible changes: some
  login-path refusals answer `403` or `400` where they answered `401`,
  and a claim entry a multi-tenant user does not select no longer
  creates a missing tenant at login (create tenants explicitly with
  `POST /v0/tenants`).

- Member lists now carry the name and email the identity provider
  holds for each member, and whether that provider vouches for the
  email, so an administrator recognizes a member without decoding an
  OIDC `sub`. `GET /v0/tenant/users` gains `display_name` and
  `email_verified`; the web console's member list and `fda member list`
  show both.

- Renaming a tenant no longer requires updating identity provider
  claim mappings once `provisionOnLogin` is `false`: memberships
  reference the tenant by id, not by name.

- Owners can retrieve a single tenant by name or identifier through
  `GET /v0/tenants/{tenant_id}` or `fda tenant get`, so provisioning
  automation such as an operator reconcile loop checks for a tenant
  with one request instead of filtering `GET /v0/tenants`. See
  [Changing your authentication setup](/get-started/enterprise/authentication#changing-your-authentication-setup).

- `POST /v0/tenants` is now idempotent: creating a name that already
  exists returns the existing tenant with `200 OK` instead of failing
  with `409 Conflict`, and a fresh name still returns `201 Created`.
  Both responses carry the tenant's `id`, `name`, and
  `initial_provider`. `fda tenant create` is the CLI counterpart.

## v0.329.0

- Backward-incompatible change in the `dbsp` crate Rust API: the
  `add_input_set` operator was removed, together with the `SetHandle`
  type and the dynamic variants `dyn_add_input_set` and
  `dyn_add_input_set_mono`. To keep set semantics (duplicate inserts
  and deletes of absent elements are no-ops), use `add_input_map` with
  the element as both key and value; its upsert semantics subsumes set
  semantics. If the input contains no duplicates, `add_input_zset` is
  a cheaper alternative, but the caller must guarantee that weights
  stay 0 or 1. SQL pipelines are not affected: the SQL compiler never
  generated input sets.

## v0.328.0

- Input connectors support the `soft_delete` property, which ingests
  deletions as insertions and reports the original polarity of each
  record in the `is_delete` metadata attribute, so that a table
  represents the stream of updates it receives rather than the current
  contents of that stream. See
  [Soft deletes](/connectors#soft-deletes).

- Connectors that ingest columnar data, e.g., Delta Lake, Iceberg, and
  the Parquet format, now populate columns that default to
  `CONNECTOR_METADATA()`. Previously such a column was always `NULL`
  for these connectors.

## v0.327.0

- Role-based access control (RBAC). Access is now governed by per-user,
  per-tenant roles (`read` < `write` < `admin` < `owner`) rather than every
  authenticated user having full access to their tenant. See
  [Roles](/get-started/enterprise/authentication/roles) for the model.

  Upgrading an existing authenticated installation: before RBAC every
  authenticated user had read and write access; after the upgrade a returning
  user starts with no membership and is admitted at the configured default role.
  Set `authorization.defaultRole: write` (the binary default is `read`; the Helm
  chart sets it to `write` in `values.yaml`) so returning users keep their read
  and write access, and set
  `authorization.owners` to bootstrap a platform owner, who can then grant
  `admin` to whoever manages users and OIDC trust. The default role is applied
  and recorded on a user's first login after the upgrade, so set it before the
  first post-upgrade logins; changing it later does not re-grade users who have
  already logged in (an owner or admin adjusts those individually). Tighten
  `defaultRole` back to `read` once explicit roles are provisioned.

- A tenant is now identified by its name alone. Before, a tenant was keyed by
  `(name, OIDC issuer)`, so changing `auth.issuer` created a second, empty
  tenant of the same name and stranded the pipelines on the first one, which
  no login could reach. Logins now resolve the existing tenant across an
  issuer change. A deployment whose issuer already changed holds two tenants
  of the same name: the upgrade keeps the name on the one its users reach
  today and appends the id to the other's name, merging and deleting nothing.
  `GET /v0/tenants` lists both.

- Owners can rename a tenant, through `PATCH /v0/tenants/{tenant_id}` or the
  web console's admin page. A rename changes only the name, which is what a
  login resolves, so it is how an owner reunites users with a tenant they can
  no longer reach: the `default` tenant after authentication is switched on,
  or a tenant left behind by an identity-provider change. Pass
  `displace_existing` to take a name the first login already created a tenant
  under; that tenant becomes `<name> (<id>)` and keeps everything it had. See
  [Changing your authentication setup](/get-started/enterprise/authentication#changing-your-authentication-setup).

- Breaking change (API keys): the `scopes` array on API-key responses
  (`GET /v0/api_keys`, `GET /v0/api_keys/{api_key_name}`) is replaced by a single
  `role` string, one of `read` or `write` (lower-case). Clients that read the
  `scopes` field must read `role` instead. Existing keys are migrated to `write`,
  so their access is unchanged.

- Breaking change (API keys): a new key now defaults to `read` instead of
  carrying read and write access. `POST /v0/api_keys` without a `role` field
  creates a `read`-only key; pass `{"role": "write"}` to keep the previous
  behavior. `fda apikey create` defaults to `--role read` for the same reason;
  pass `--role write` where a key needs to make changes.

## v0.325.0

- The SQL compiler was incorrectly garbage-collecting input
  tables with a primary key and a column with LATENESS (#6690).  Such
  tables can only be GC-ed if the column with LATENESS is part of
  the primary key.  As a result some programs that used to run
  with finite state will now have unbounded state.

## v0.322.0

- Pipeline API field `deployment_runtime_status_details` is now strongly typed,
  whereas before it was just a generic JSON value type. While `AwaitingApproval`,
  the diff is now located at `deployment_runtime_status_details.approval_diff`
  instead of being the whole details itself.

- Pipelines from v0.322.0 onward will have their GET selector
  `status_with_connectors` connector stats cached, which are now updated along
  with the runtime status details within roughly 1-15s.

## v0.319.0

- Cluster monitor events with information on the backing (Kubernetes) resources is
  no longer gated behind unstable feature `cluster_monitor_resources` (deprecated).
  It is now enabled by default. This change adds RBAC permissions to get the
  deployments of the API server and the runner. The status of the backing Kubernetes
  resources is shown in the Feldera Health page to every (authenticated) user.
  The cluster monitoring of resources can still be disabled by setting in the Helm
  chart `disableClusterMonitorResources` to `true`.

## v0.316.0

- A bug fix introduced a backward incompatible change to the replay journal format.
  This only affects pipelines configured with exactly-once fault tolerance. Such
  pipelines should not be upgraded to the new Feldera runtime if they are in a failed
  state with non-empty replay journal.  Upgrade is possible once the pipeline has been
  cleanly stopped without a failure.

## v0.313.0

- New DynamoDB output connector. It writes a SQL view to an Amazon
  DynamoDB table, mapping inserts and updates to upserts and deletes to
  deletes keyed by the table's primary key. See the
  [connector documentation](/connectors/sinks/dynamodb) for configuration
  details.

- Pipelines now have a `tags` field: free-form labels for organizing and
  filtering pipelines, exposed across the API, `fda` CLI, web console, and
  Python SDK (`PipelineBuilder(tags=...)`, `pipeline.modify(tags=...)`,
  `pipeline.tags()`).

- Editing only a pipeline's `description` or `tags` no longer bumps its
  `version` or `refresh_version`, nor triggers recompilation. These fields can
  therefore be edited at any state of a pipeline (e.g. while running).

## v0.311.0

- The default value of `max_output_buffer_size_records` is now 10,000,000
  instead of unbounded.

## v0.309.0

- Rust compiler will clean up the `target` directory automatically
  when its usage reaches the disk limit. This is currently behind
  the unstable feature flag `rust_compiler_full_cleanup`.

- Pipeline name is now limited to 63 characters and must follow the Kubernetes
  label pattern (and be non-empty and contain no dots as before). The check is only enforced
  when the pipeline is being newly created, its `name` field is being PATCHed
  or it is getting fully updated via PUT even if the name does not change.
  Otherwise, existing pipelines with a now invalid name will continue to function.
  This change is not backward compatible for scripts that create pipelines with names that are
  no longer valid, in which case they will now receive an error instead of succeeding.
  However, especially in the Kubernetes runner these pipelines would already not work.

## v0.307.0

- Casts of strings to Boolean and floating point values will
produce runtime errors instead of legal values for illegal string
values.  The set of strings that can be legally converted to
Booleans has been changed.

## v0.306.0

- No longer allowed to edit `runtime_config.resources.storage_class` if the pipeline storage is not cleared.

- Calling `/start` on a pipeline that already failed to compile will directly return an error instead of
  the runner later on setting the `deployment_error` during its check whether to proceed to provisioning.

- New `max_queued_bytes` setting for input connectors.  The default is 1,000 times
  `max_queued_records`, whether that is explicitly set or the default of 1,000,000.
  This is a change in behavior, since previously there was no byte limit.  We
  believe that the new behavior is generally an improvement that will prevent using
  excessive memory or even running out of memory but, to restore the previous
  behavior, specify a large number for `max_queued_bytes`.

- Delta Lake output connector:

`log_retention_duration` and
`enable_expired_log_cleanup` config options to control transaction-log retention on newly created
tables.

Both are only applied at table creation ( i.e. new table or truncate mode ); against an existing table they
are ignored. Defaults are unchanged (Delta Lake's own: 30 days, cleanup enabled).

The connector now logs a warning at startup when `checkpoint_interval`,
`log_retention_duration`, or `enable_expired_log_cleanup` in the connector config
differs from the existing table's metadata.

- Large Delta Lake, Iceberg scans (e.g. Delta CDC `ORDER BY`) and ad-hoc queries now share a bounded memory pool
and spill to disk under `<storage>/datafusion-tmp/`.

A new `runtime_config.datafusion_memory_mb` setting controls the pool size
(defaults to 5% of the pipeline's memory budget, capped at 2 GB).

## v0.294.0

The HTTP egress API endpoint now accepts a connector configuration as the JSON body.
This allows more control over connector configuration.  For example:

```
curl -s -N -X POST 'http://127.0.0.1:8080/v0/pipelines/PIPELINE_NAME/egress/VIEW_NAME' --json '{"format": {"name": "json", "config": {"array": true}}}'
```

## v0.292.0

Pipeline monitoring: Feldera now monitors and persists a pipeline's health.
Events are queryable via `/v0/pipelines/[pipeline]/events?selector=[all|status]`
and a specific event via `/v0/pipelines/[pipeline]/events/[<event-id>|latest]?selector=[all|status]`.
All API clients support these endpoints. The Web Console will soon expose these
events via a tab too.

## v0.289.0

API changes:
- (New) Details about the storage status is a new pipeline field: `storage_status_details`.
  It does not get get cleared when the pipeline stops, only when the storage is cleared.
- (Fix) Dedicated error `BootstrapPolicyImmutableUnlessStopped` for repeated `/start` of a
  pipeline but with a different bootstrap policy.
- (New) Recent per-endpoint connector error messages are now persisted in the pipeline
  checkpoint and restored on resume, so debugging information survives a restart. The
  `/stats` endpoint gains an opt-in `?include_connector_errors=true` selector that inlines
  these messages alongside the counters; the default response is unchanged so hot pollers
  stay lightweight. The support bundle collector uses the selector automatically.
- (Checkpoint format) Backwards-compatible extension: `CheckpointInputEndpointMetrics` and
  `CheckpointOutputEndpointMetrics` gain optional `parse_errors` / `transport_errors` /
  `encode_errors` fields. Old checkpoints load as empty lists; checkpoints with no errors
  still serialize without the new keys, so unaffected files stay byte-identical.

`CAST(variant AS VARCHAR)` will return a meaningful value for all
scalar variant values, and not just for `VARIANT` objects with a
string value.  In the past this cast used to return `NULL`.

`(CAST(string AS VARIANT) AS type)` will now behave like
`CAST(string AS type)`.  Previously the result was `NULL`.

Conversion of short intervals including seconds to strings will
now include the fractional seconds as well.  Previously the
fractional seconds were ignored.

## v0.288.0

Delta Lake input connector error handling behavior change:

In the past if the connector wasn't able to read a table version, it
signaled an error and moved to the next version. This could cause data loss.
With this change the connector will either retry forever or fail and stop
producing input after exhausting retry attempts.

The second behavioral change is that the connector can now produce
duplicate inputs even without a pipeline restart as the connector retries
processing delta log entries.

Functions `RLIKE` and `REPLACE_REGEXP` will crash for invalid
regular expressions.  Previously they treated such as expressions
as expressions which never match.  The new behavior more closely
aligns with other databases.

## v0.281.0

### New dbt adapter for Feldera (`dbt-feldera`)

A new [dbt](https://www.getdbt.com/) adapter that lets you build streaming data
pipelines using standard dbt workflows. Install from PyPI:

```bash
pip install dbt-feldera
```

Feldera's DBSP engine automatically incrementalizes every query, so `incremental` models
get true IVM without watermarks or manual merge logic.

Supported materializations: `table`, `view`, `incremental`, `seed`, and
`streaming_pipeline`.

See the [README](https://github.com/feldera/feldera/tree/main/python/dbt-feldera) for
configuration and usage details.

Starting a pipeline while storage is still clearing (`storage_status=Clearing`) now returns
`CannotStartWhileClearingStorage` instead of succeeding. Clearing storage while a start
is in progress but hasn't yet transitioned to `Provisioning` now returns
`StorageStatusImmutableUnlessStopped` instead of succeeding.

Backward-incompatible Delta Lake output connector change. The new `max_retries` setting configures
the number of times the connector retries failed Delta Lake operations like writing Parquet files
and committing transactions. The setting is unset by default, causing the connector to retry
indefinitely.  This behavior prevents data loss due to transient or permanent write errors.

### Checkpoint sync: `read_bucket` and checkpoint loading priority

The checkpoint sync configuration now supports a `read_bucket` field — a read-only
fallback bucket used to seed a pipeline's initial state. The pipeline **never writes**
to `read_bucket`.

Checkpoint sources are now resolved in priority order:
1. **Local checkpoint** — if the pipeline already has a local checkpoint, it resumes
   from that without contacting any remote bucket.
2. **`bucket`** — the pipeline's own S3-compatible bucket. If a checkpoint is found
   here, it is used and `read_bucket` is ignored.
3. **`read_bucket`** — consulted only when both local storage and `bucket` are empty.
   This allows a new pipeline to seed from another pipeline's checkpoint, avoiding
   a full backfill. `read_bucket` must point to a different location than `bucket`.

Refer to the [checkpoint sync documentation](/pipelines/checkpoint-sync#checkpoint-resolution-priority) for details.

### NATS input connector retry and health check support

The NATS input connector now supports automatic reconnection with
configurable retry behavior. Two new configuration fields have been added:
- `inactivity_timeout_secs`: Maximum time in seconds to wait for the
  next message before running a stream/server health check.
- `retry_interval_secs`: Delay between automatic reconnect attempts
  while in retry mode.

The connector now supports pause and resume (start) lifecycle
operations, validates replay and resume sequence bounds, and
provides improved error messages during retries and health checks.

### NATS input connector timeout and probe updates

- The default value for `inactivity_timeout_secs` has been increased
  from `10` to `60` seconds.
- Health probes now avoid duplicate JetStream stream-info requests,
  reducing API pressure during retry and recovery loops.

NATS retry classification during resume and replay validation has also been refined:
transient failures while fetching JetStream stream metadata are now treated as retryable,
while logical sequence-range validation failures remain fatal.

## v0.278.0

### Checkpoint sync: remote checkpoints older than v0.225.0 are no longer supported

Checkpoints pushed to object storage by a Feldera pipeline older than v0.225.0 can no
longer be used with Feldera v0.278.0 or later. Remote checkpoints must be stored as zip
archives; the legacy unzipped format is no longer accepted.

## v0.263.0

Added connector error list to input/output connector stats.
[Input](https://docs.feldera.com/api/#operation/get_pipeline_input_connector_status) and
[output](https://docs.feldera.com/api/#operation/get_pipeline_output_connector_status)
status endpoints now list up to 100 most recent transport, parser, and
encoder errors of each type.

In addition, the openapi spec for both endpoints now specifies strongly typed return values
of type `InputConnectorStatus` and `OutputConnectorStatus` respectively.

## v0.252.0

### Python API removed `ignore_deployment_error`

The `ignore_deployment_error` parameter has been removed from the Python
`pipeline.start()` method. Instead, make use of the newly added `dismiss_error` parameter.
If you do not want the pipeline to start if there is a pre-existing deployment error,
you should call `pipeline.start(dismiss_error=False)`. Otherwise call `pipeline.start()`
which is by default equivalent to `pipeline.start(dismiss_error=True)` (preserving
existing behavior). If the start results in an error occurring, the method will still
throw an error as before. A pipeline deployment error can now also be separately dismissed
using a dedicated endpoint and the corresponding client functions (e.g.,
`pipeline.dismiss_error()` for the Python client).

### Kafka input connector `synchronize_partitions` option

The Kafka input connector has a new setting `synchronize_partitions`.  When it is
set to `true`, the connector will read messages in order of their Kafka timestamps
across partitions.  Refer to the documentation for more information.

## 0.227.0

Loading data from checkpoints made in earlier versions of feldera (0.226.0 and below)
are not compatible with versions 0.227.0 and above.
When upgrading to a version >=0.227, existing pipelines should be backfilled
rather than starting from a previous checkpoint.

## 0.226.0

The Delta Lake connector's `skip_unused_columns` property has been deprecated. Use
table-level [`skip_unused_colums`](https://docs.feldera.com/sql/grammar#ignoring-unused-columns)
instead.

## 0.201.0

Cluster monitoring: Feldera now monitors the control plane components (api-server,
kubernetes-runner and compiler-server) health and stores these as events in the
database. They are exposed via `/v0/cluster/events` and further details of a specific
event can be retrieved via `/v0/cluster/events/[<id>|latest]`.
The `/v0/cluster_healthz` endpoint now returns the latest recorded event.
All API clients support these endpoints. The Web Console will soon expose these
events via a panel too.

It monitors both what the services report themselves, as well as the status of the
resources backing them. The resources monitoring feature is not yet stabilized,
but can already be activated by adding `cluster_monitor_resources` to the
Helm chart `unstableFeatures` array value. The kubernetes-runner, being responsible
for the monitoring, is configured with an additional RBAC permission needed for this
feature (see `kubernetes-runner-rbac.yaml` for changes).

## 0.188.0

Prometheus metrics output now also contains pipeline names with a
"pipeline_name" label, in addition to the exist "pipeline" label,
which still contains the pipeline UUID.

## 0.186.0

The Kafka input connector will now start reading partitions added
to a topic upon resuming from a checkpoint.  Previously, the
pipeline would not start in this case.  Please refer to the Kafka
input connector documentation for details.

## 0.156.0

BACKWARD-INCOMPATIBLE PYTHON SDK CHANGES

- The `Pipeline.listen` method can now only be called when the pipeline is running or paused. Previously
  it was possible to call `Pipeline.listen` before starting the pipeline in order to guarantee that all
  outputs produced by the pipeline are captured by the listener. With the new API, you can achieve the
  same by starting the pipeline in a paused state using `Pipeline.start_paused` and calling `Pipeline.listen`
  before unpausing the pipeline using `Pipeline.resume`.

## 0.148.0

API CHANGES: BACKWARD INCOMPATIBLE

**API pipeline endpoints**
- `/v0/pipelines/<name>/start`: no longer resumes a pipeline (instead use `/resume`)
- `/v0/pipelines/<name>/start`: new parameter `?initial=running/paused/standby` (default: `running`)
- `/v0/pipelines/<name>/pause`: no longer starts a pipeline as paused (instead use `/start?initial=paused`)
- `/v0/pipelines/<name>/resume`: newly added

**API pipeline field changes:**
- `deployment_status`:
  - 1 removed variant: `Suspending`
  - 4 new variants: `Suspended`, `Replaying`, `Standby`, `Bootstrapping`
- `deployment_desired_status`:
  - 2 new variants: `Standby`, `Unavailable`

**API pipeline runtime configuration:**
- Deprecated: `storage.backend.config.sync.standby`.
  It no longer has an effect, and is replaced by starting with `initial`.

**Python**
- Important: update your Python clients to the latest version, prior versions will not work properly
  (in particular, pipelines won't start because it used `/pause` to start them)
- `Pipeline.start()`: no longer resumes a pipeline (instead use `Pipeline.resume()`)
- `Pipeline.pause()`: no longer starts a pipeline as paused (instead use `Pipeline.start_paused()`)
- `Pipeline.resume()`: no longer starts a pipeline as running (instead use `Pipeline.start()`)
- `Pipeline.start_paused()`: newly added
- `Pipeline.start_standby()`: newly added

**fda**
- `fda start`: no longer resumes a pipeline (instead use `fda resume`)
- `fda pause`: no longer starts a pipeline as paused (instead use `fda start -i paused`)
- `fda resume`: newly added

API CHANGES: BACKWARD COMPATIBLE

**API pipeline field additions:**
- `deployment_id`
- `deployment_initial`
- `deployment_desired_status_since`
- `deployment_resources_status`
- `deployment_resources_status_since`
- `deployment_resources_desired_status`
- `deployment_resources_desired_status_since`
- `deployment_runtime_status`
- `deployment_runtime_status_since`
- `deployment_runtime_desired_status`
- `deployment_runtime_desired_status_since`

Simplified the way user-defined aggregates are defined -- the
compiler now automates the handling of NULL values.

The Bloom filter implementation in Feldera storage has been replaced
with a faster version that is incompatible with the previous version.
This means that a checkpoint written by an older version may not
perform as well when resumed with this or a later version, and
checkpoints made with this or a later version cannot be resumed with
earlier versions.

## 0.138.0

[Transaction (also known as huge-step) support](/pipelines/transactions).

TIMESTAMP is now the same as TIMESTAMP(3); TIME is now the same as
TIME(9) (the default precision has been changed from 0 to 3; the
documentation always claimed that the precision is 3).  Precisions
that differ from the default ones are ignored (and the compiler
gives a warning).

## 0.136.0

In the Feldera Python SDK, `Pipeline.sync_checkpoint` will now raise a
runtime error if `wait` is set to `True` and pushing this checkpoint
fails.

## 0.135.0

In the pipeline API available from a sidecar container only (not the
external Feldera API), the `/status` endpoint no longer returns HTTP
status 503 (SERVICE_UNAVAILABLE) while the pipeline is initializing.
Instead, it returns status OK with message body containing the
"Initializing" string.

## 0.129.0

Values that are late in the NOW stream are no longer logged to the
error stream.

## 0.126.0

Until now, when fault tolerance was not enabled, resuming from a
checkpoint would delete the checkpoint, so that it could only be resumed
once.  This was intended to avoid the surprise of resuming from a very
old checkpoint.  However, some users expect to be able to resume from a
given checkpoint more than once.  This release changes the semantics, so
that resume does not delete the checkpoint, and thus now it may be
resumed more than once.  (This does not change behavior when fault
tolerance is enabled, because multiple resumes from a given checkpoint
were always allowed in that case.)

## 0.125.0

Changed the default character set from ISO-8859-1 to UTF-8.
Removed from the documentation the ability to specify a different
character set for strings.  Removed mentions of trailing space
trimming from strings.

## 0.124.0

We have changed the documentation for the SUBSTR and SUBSTRING
function to specify correctly their behaviors when arguments are
negative.  Their behavior has not changed, but the documentation
was incorrect.

## 0.105.0

Changed the semantics of functions `ARRAY_CONTAINS`,
`ARRAY_REMOVE`, `ARRAY_POSITION` so that the right argument being
`NULL` does not cause the result being `NULL`.

## 0.105.0

We switched the implementation of DECIMAL numbers to a new DECIMAL
library that we have developed in house.  The library uses 3 times
less space and is up to 100 times faster than our prior
implementation.  This is a breaking change for user-defined
functions.  The class exposed for DECIMALS has the same name as
the previous implementation (`SqlDecimal`), but its API is
completely different.

## 0.103.0

This version changes the default values of various worker threads in our HTTP and IO runtime
to be equal to the `worker` field in the runtime config.
This is a change from the previous default where it was configured to use the number of
CPU cores available on the node that a pod is running on.

This change was made to ensure that the number of threads is sized more appropriately
for the resources available to the pod. It also adds two new fields to the runtime config,
`http_workers` and `io_workers` which can be used to set the number of threads for both
runtimes explicitly.

We also changed the amount of HTTP worker threads for control plane services (kubernetes-runner,
api-server, pipeline-manager) to be equal to the number of cores
allocated for them.

## 0.97.0

This release modifies the state machine of a pipeline. The biggest user-facing change is that stopping a pipeline
now acts similar to `Suspend` where a checkpoint is taken before stopping the pipeline. With this change, the
`Suspend` state is redundant and removed from APIs and SDKs.

Stopping a pipeline now takes a checkpoint before shutting down. Alternatively, "Force Stop" stops
a pipeline without taking one, which means any progress since the last checkpoint was taken is lost.

Pipeline state now persists between the runs; clearing it requires an explicit action.

### Changes to Web Console

- Pipeline actions `Suspend` and `Shutdown` are now replaced with `Stop` and `Force Stop` respectively.
- The new storage indicator shows whether storage is `In Use` (and allows to clear the storage) or `Cleared`.
- Pipeline code and some configuration options cannot be edited while a pipeline's storage is in use.
- The reason for the latest pipeline crash is now displayed as a banner above the code editor.

### Changes to REST API

- Pipeline statuses `SuspendingCompute`, `Suspended`, `Failed`, `ShuttingDown`,
  `Shutdown` are removed and replaced with two new ones: `Stopping` and `Stopped`
- Renamed pipeline status `SuspendingCircuit` to `Suspending`
- New: storage status, which is either `Cleared`, `InUse` or `Clearing`
- New: `/stop?force=false/true`, which deprovisions the compute resources of a
  pipeline. If `force=false` (default), a checkpoint is attempted before the
  deprovisioning.
- New: `/clear`, which clears the storage of a pipeline
- Removed: `/shutdown`, it should be replaced with `/stop?force=true` followed by
 `/clear` once stopped
- Removed: `/suspend`, instead use `/stop?force=false`
- `/logs` is now always available and does not get cleared when a pipeline is stopped
- Changed: `/delete` now requires the storage to be cleared (`/clear`) to succeed.
- Deprecated: `runtime_config.checkpoint_during_suspend`, instead call
  `/stop?force=false` if want to have a checkpoint taken before
  the deprovisioning, (`/stop?force=true` if not).

### Changes to Python SDK `feldera`:
- Pipeline `shutdown` method replaced with new `stop`
- Pipeline `suspend` method removed, use the `force = False` argument in `stop`
- Added `clear_storage` argument to `delete`.

### Changes to CLI `fda`:
- Added a `--force` option to `fda delete` to clear the storage of a pipeline.
- Removed the `fda suspend` command, use `fda stop` instead (which can be set to take a checkpoint using `--checkpoint`).

### Changes to Rust SDK `feldera-rest-api`:

- `PipelineStatus::Shutdown`, `PipelineStatus::Suspend`, `PipelineStatus::Stopped` all map to `PipelineStatus::Stopped` now
- API calls to start/pause pipeline functions are replaced with individual functions, e.g.,

  ```rust
  let response = client
      .post_pipeline_action()
      .pipeline_name("my-pipeline")
      .action("start")
      .send()
      .await?;
  ```

  becomes

  ```rust
  let response = client
      .post_pipeline_start()
      .pipeline_name("my-pipeline")
      .send()
      .await?;
  ```

### Pipeline Manager

- Changed the pipeline manager CLI argument `sql-compiler-home` to `sql-compiler-path`: Now a path to the sql-to-dbsp JAR file has to be provided rather than a path to the sql-to-dbsp directory.
      If the provided docker images are used (and the entrypoint is not modified), no change/migration is necessary.

## 0.90.0 (2025-06-20)
    - **Aligned Open Source and Enterprise version:** The enterprise edition of Feldera is now aligned with the Open Source edition. Versions will share the same codebase for a given release but the enterprise edition will include additional features and support.
