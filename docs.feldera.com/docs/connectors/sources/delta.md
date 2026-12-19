import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Delta Lake input connector

:::note
This page describes configuration options specific to the Delta Lake connector.
See [top-level connector documentation](/connectors/) for general information
about configuring input and output connectors.
:::

[Delta Lake](https://delta.io/) is a popular open table format based on Parquet files.
It is typically used with the [Apache Spark](https://spark.apache.org/) runtime.
Data in a Delta Lake is organized in tables, stored in
a file system or an object stores like [AWS S3](https://aws.amazon.com/s3/),
[Google GCS](https://cloud.google.com/storage), or
[Azure Blob Storage](https://azure.microsoft.com/en-us/products/storage/blobs).

The Delta Lake input connector supports checkpoint and resume and
at-least-once [fault tolerance](/pipelines/fault-tolerance), but not
exactly once fault tolerance.

## Delta Lake input connector configuration

| Property                    | Type   | Default    | Description   |
|-----------------------------|--------|------------|---------------|
| `uri`*                      | string |            | Table URI, e.g., `s3://feldera-fraud-detection-data/demographics_train`. Supported URI schemes include: <ul><li>AWS S3: `s3://`, `s3a://`</li><li>Azure Blob Storage: `az://`, `adl://`, `azure://`, `abfs://`, `abfss://`</li><li>Google Cloud Storage: `gs://`</li><li>`uc://` - Unity catalog</li><li>`delta-sharing://` - a table on a [Delta Sharing](#delta-sharing) server</li></ul> |
| `mode`*                     | enum   |            | Table read mode. Four options are available: <ul> <li>`snapshot` - read a snapshot of the table and stop.</li> <li>`follow` - follow the changelog of the table, only ingesting changes (new and deleted rows)</li> <li>`snapshot_and_follow` - Read a snapshot of the table before switching to the `follow` mode.  This mode implements the backfill pattern where we load historical data for the table before ingesting the stream of real-time updates.</li><li>`cdc` - Change-Data-Capture (CDC) mode. The connector treats the table as an append-only log where every row represents an insert or delete action. The order of actions is determined by the `cdc_order_by` property, and the type of each action is determined by the `cdc_delete_filter` property. Removed rows are ignored, so users can clean up old log entries without affecting the contents of the ingested stream. In this mode, the connector does not read the initial snapshot of the table and follows the transaction log starting from the version of the table specified by the `version` or `datetime` property. This mode reads a change log that the writer encoded as table rows; to read the Delta Lake change data feed (CDF), see [`change_feed`](#reading-the-change-data-feed).</li> </ul>|
| `transaction_mode`          | enum   | `always`   | Determines how the connector breaks up its input into transactions. Supported values are `none`, `snapshot`, `catchup`, `always`, and `manual`. See [below](#transactions) for details. |
| `change_feed`               | enum   | `off`      | <p>How the connector reads changes: from the table's [Change Data Feed](#reading-the-change-data-feed), or from the data files each commit added and removed. The result is the same either way; the option chooses how a change is read.</p><ul><li>`auto` - read change data when a commit records it, otherwise read the commit's file actions.</li><li>`require` - like `auto`, but fail at startup unless the table has `delta.enableChangeDataFeed` set.</li><li>`off` - never read change data feed.</li></ul><p>Valid only in the `follow` and `snapshot_and_follow` modes.</p>|
| `timestamp_column`          | string |            | Table column that serves as an event timestamp. When this option is specified, and `mode` takes an initial snapshot (`snapshot` or `snapshot_and_follow`), table rows are ingested in the timestamp order, respecting the [`LATENESS`](/sql/streaming#lateness-expressions) property of the column: each ingested row has a timestamp no more than `LATENESS` time units earlier than the most recent timestamp of any previously ingested row.  For efficient ingest, the Delta log must keep statistics for this column. See details [below](#ingesting-time-series-data-from-a-delta-lake). |
| <a name="filter">`filter`</a> | string |            | <p>Optional row filter.</p> <p>When specified, only rows that satisfy the filter condition are read from the delta table. The condition must be a valid SQL Boolean expression that can be used in the `where` clause of the `select * from my_table where ...` query.</p> |
| `snapshot_filter`           | string |            | <p>Optional snapshot filter.</p><p>This option is only valid in a mode that takes an initial snapshot: `snapshot` or `snapshot_and_follow`. When specified, only rows that satisfy the filter condition are included in the snapshot.</p> <p>The condition must be a valid SQL Boolean expression that can be used in  the `where` clause of the `select * from snapshot where ...` query.</p><p>Unlike the `filter` option, which applies to all records retrieved from the table, this filter only applies to rows in the initial snapshot of the table. For instance, it can be used to specify the range of event times to include in the snapshot, e.g.: `ts BETWEEN TIMESTAMP '2005-01-01 00:00:00' AND TIMESTAMP '2010-12-31 23:59:59'`. This option can be used together with the `filter` option. During the initial snapshot, only rows that satisfy both `filter` and `snapshot_filter` are retrieved from the Delta table. When subsequently following changes in the the transaction log (`mode = snapshot_and_follow`), all rows that meet the `filter` condition are ingested, regardless of `snapshot_filter`. </p><p>The filter skips a data file only when its columns are partition columns or have statistics in the Delta log. Otherwise the connector reads every data file. See [statistics](#ingesting-time-series-data-from-a-delta-lake). A condition on a `REAL` or `DOUBLE` column skips no data files, because the statistics do not include NaN values. In a filter such as `ts > TIMESTAMP '2024-01-01 00:00:00' and price > 100`, the condition on `ts` still skips files.</p> |
| `version`, `start_version`  | integer|            | <p>Optional table version.  When this option is set, the connector finds and opens the specified version of the table. In the snapshot-taking modes it retrieves the snapshot of this version of the table.  In the log-following modes (`follow`, `snapshot_and_follow`, `cdc`) it follows transaction log records **after** this version.</p><p>Note: at most one of `version` and `datetime` options can be specified.  When neither of the two options is specified, the latest committed version of the table is used.</p> |
| `datetime`                  | string |            | <p>Optional timestamp for the snapshot in the ISO-8601/RFC-3339 format, e.g., "2024-12-09T16:09:53+00:00". When this option is set, the connector finds and opens the version of the table as of the specified point in time (based on the server time recorded in the transaction log, not the event time encoded in the data).  In the snapshot-taking modes it retrieves the snapshot of this version of the table.  In the log-following modes (`follow`, `snapshot_and_follow`, `cdc`) it follows transaction log records **after** this version.</p><p> Note: at most one of `version` and `datetime` options can be specified.  When neither of the two options is specified, the latest committed version of the table is used.</p>|
| `end_version`               | integer|            | <p>Optional final table version.</p><p>Valid only when the connector follows the transaction log: `follow`, `snapshot_and_follow`, or `cdc` mode.</p><p>When set, the connector will stop scanning the table’s transaction log after reaching this version or any greater version.</p><p>This bound is inclusive: if the specified version appears in the log, it will be processed before signaling end-of-input.</p>|
| `cdc_delete_filter`          | string |            | <p>A predicate that determines whether the record represents a deletion.</p><p>This setting is only valid in the `cdc` mode. It specifies a predicate applied to each row in the Delta table to determine whether the row represents a deletion event. Its value must be a valid Boolean SQL expression that can be used in a query of the form `SELECT * from <table> WHERE <cdc_delete_filter>`.</p>|
| `cdc_order_by`              | string |            | <p>An expression that determines the ordering of updates in the Delta table.</p><p>This setting is only valid in the `cdc` mode. It specifies a predicate applied to each row in the Delta table to determine the order in which updates in the table should be applied. Its value must be a valid SQL expression that can be used in a query of the form `SELECT * from <table> ORDER BY <cdc_order_by>`.</p>|
| `num_parsers`               | integer| CPU cores, at most 16 | The number of record batches the connector parses at the same time. Parsing runs on a pool with one thread per CPU core that all connectors share, so a larger value only helps while the pool has idle threads. Each batch in flight holds memory. All connectors together keep at most two batches per CPU core in flight.|
| `max_retries`               | integer| unlimited retries| <p>Maximum number of retries for failed object store operations.</p><p>Controls how many times the connector retries high-level storage operations, such as reading a Delta log entry or a Parquet file.</p><p>This is in addition to lower-level retries (e.g., individual S3 operation retries governed by storage options like `retry_timeout`). If those retries are exhausted or the failure is otherwise unrecoverable at the storage layer, the connector retries the entire operation.</p><p>Defaults to unlimited retries. Set to 0 to disable retries.</p><p>See [retries and at-least-once delivery](#retries-and-at-least-once-delivery)</p>|
| `skip_unused_columns` (<b>DEPRECATED</b>) | bool   | false | <p>This property is deprecated. Use the [table-level `skip_unused_columns` property](/sql/grammar#ignoring-unused-columns) instead.</p><p>Don't read unused columns from the Delta table.  When set to `true`, this option instructs the connector to avoid reading columns from the Delta table that are not used in any view definitions. To be skipped, the columns must be either nullable or have default values. This can improve ingestion performance, especially for wide tables.</p><p>Note: The simplest way to exclude unused columns is to omit them from the Feldera SQL table declaration. The connector reads an undeclared column only when its own configuration names it in `filter`, `snapshot_filter`, `cdc_order_by`, or `cdc_delete_filter`. Additionally, the SQL compiler emits warnings for declared but unused columns—use these as a guide to optimize your schema.</p>|
| `max_concurrent_readers`    | integer| 6          | <p>Maximum number of concurrent object store reads performed by all Delta Lake connectors.</p><p>This setting is used to limit the number of concurrent reads of the object store in a pipeline with a large number of Delta Lake connectors. When multiple connectors are simultaneously reading from the object store, this can lead to transport timeouts.</p><p>When enabled, this setting limits the number of concurrent reads across all connectors. This is a global setting that affects all Delta Lake connectors, and not just the connector where it is specified. It should therefore be used at most once in a pipeline.  If multiple connectors specify this setting, they must all use the same value.</p><p>The default value is 6.</p>|
| `verbose`                   | integer| 0          | <p>Verbosity of the connector's logging.</p><ul><li>`0` - no verbose logging.</li><li>`1` - log every Delta log entry read in the log-following modes (`follow`, `snapshot_and_follow`, `cdc`): the table version and the number of actions at INFO level, and the start of each action at DEBUG level. An action names a data file and holds its statistics, which are data of the table.</li></ul><p>Values above 1 are reserved for future use.</p>|

[*]: Required fields

### Storage parameters

Along with the parameters listed above, there are additional configuration options for
specific storage backends. These can be configured either as connector properties
or as environment variables set inside the pipeline pod. If the same option is specified
in both places, the connector property takes precedence.

<Tabs>
    <TabItem value="s3" label="Amazon S3">
The following configuration options are supported for Amazon S3 object store. See [`object_store` documentation](https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html) for additional details.

| Configuration Option                                                      | Environment Variable                     | Description                                                                       |
| ------------------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------------------------------- |
| `aws_access_key_id`, `access_key_id`                                      | `AWS_ACCESS_KEY_ID`                      | AWS access key ID for authentication.                                             |
| `aws_secret_access_key`, `secret_access_key`                              | `AWS_SECRET_ACCESS_KEY`                  | AWS secret access key for authentication.                                         |
| `aws_region`, `region`                                                    | `AWS_REGION`                             | AWS default region for operations.                                                |
| `aws_endpoint_url`, `aws_endpoint`, `endpoint_url`, `endpoint`            | `AWS_ENDPOINT`                           | Custom S3 endpoint (e.g., for local or alternative services).                     |
| `aws_session_token`, `aws_token`, `session_token`, `token`                | `AWS_SESSION_TOKEN`                      | Session token for temporary credentials.                                          |
| `aws_skip_signature`, `skip_signature`                                    | `AWS_SKIP_SIGNATURE`                     | If enabled, AmazonS3 will not fetch credentials and will not sign requests. This can be useful when interacting with public S3 buckets that deny authorized requests |
| `aws_imdsv1_fallback`, `imdsv1_fallback`                                  | `AWS_IMDSV1_FALLBACK`                    | Enable automatic fallback to using IMDSv1 if the token endpoint returns a 403 error indicating that IMDSv2 is not supported. |
| `aws_virtual_hosted_style_request`, `virtual_hosted_style_request`        | `AWS_VIRTUAL_HOSTED_STYLE_REQUEST`       | Configured whether virtual hosted style request has to be used. If `"false"` (default), path style request is used, if `"true"`, virtual hosted style request is used. If the endpoint is provided then it should be consistent with virtual_hosted_style_request. i.e. if virtual_hosted_style_request is set to true then endpoint should have bucket name included.|
| `aws_unsigned_payload`, `unsigned_payload`                                | `AWS_UNSIGNED_PAYLOAD`                   | Avoid computing payload checksum when calculating signature.                      |
| `aws_metadata_endpoint`, `metadata_endpoint`                              | `AWS_METADATA_ENDPOINT`                  | Instance metadata endpoint                                                        |
| `aws_container_credentials_relative_uri`, `container_credentials_relative_uri` | `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` | Container credentials relative URI when used in ECS                          |
| `aws_container_credentials_full_uri`, `container_credentials_full_uri`    | `AWS_CONTAINER_CREDENTIALS_FULL_URI`     | Container credentials full URI when used in EKS. |
| `aws_container_authorization_token_file`, `container_authorization_token_file` | `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` | Authorization token in plain text when used in EKS to authenticate with `aws_container_credentials_full_uri`|
| `aws_s3_express`, `s3_express`                                            | `AWS_S3_EXPRESS`                         | Enable support for S3 Express One Zone. |
| `aws_request_payer`, `request_payer`                                      | `AWS_REQUEST_PAYER`                      | Enable support for S3 Requester Pays. |
| `aws_allow_http`, `allow_http`                                            | `AWS_ALLOW_HTTP`                         | Set to `"true"` to permit HTTP (insecure) connections to S3.      |
| `aws_server_side_encryption`                                              | `AWS_SERVER_SIDE_ENCRYPTION`             | Type of encryption to use. If set, must be one of `"AES256"` (SSE-S3), `"aws:kms"` (SSE-KMS), `"aws:kms:dsse"` (DSSE-KMS) or `"sse-c"`. |
| `aws_sse_kms_key_id`                                                      | `AWS_SSE_KMS_KEY_ID`                     | The KMS key ID to use for server-side encryption. If set, `aws_server_side_encryption` must be "aws:kms" or "aws:kms:dsse".|
| `aws_sse_bucket_key_enabled`                                              | `AWS_SSE_BUCKET_KEY_ENABLED`             | If set to `"true"`, will use the bucket's default KMS key for server-side encryption. If set to `"false"`, will disable the use of the bucket's default KMS key for server-side encryption.|
| `aws_sse_customer_key_base64`                                             | `AWS_SSE_CUSTOMER_KEY_BASE64`            | The base64 encoded, 256-bit customer encryption key to use for server-side encryption. If set, ServerSideEncryption must be "sse-c".|
    </TabItem>

    <TabItem value="abs" label="Azure Blob Storage">
The following configuration options are supported for Azure Blob Storage object store. See [`object_store` documentation](https://docs.rs/object_store/latest/object_store/azure/enum.AzureConfigKey.html) for additional details.

| Configuration Option                                                      | Environment Variable                     | Description                                                                       |
| ------------------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------------------------------- |
| `azure_storage_account_name`, `account_name`                              | `AZURE_STORAGE_ACCOUNT_NAME`             | The name of the azure storage account.                                            |
| `azure_storage_account_key`, `azure_storage_access_key`, `azure_storage_master_key`, `access_key`, `account_key`, `master_key` | `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_ACCESS_KEY` | Master key for accessing storage account.|
| `azure_storage_client_id`, `azure_client_id`, `client_id`                 | `AZURE_STORAGE_CLIENT_ID`                | Service principal client id for authorizing requests.                             |
| `azure_storage_client_secret`, `azure_client_secret`, `client_secret`     | `AZURE_STORAGE_CLIENT_SECRET`            | Service principal client secret for authorizing requests.                         |
| `azure_storage_tenant_id`, `azure_storage_authority_id`, `azure_tenant_id`, `azure_authority_id`, `tenant_id`, `authority_id`| `AZURE_STORAGE_TENANT_ID`| Tenant id used in oauth flows.                 |
| `azure_storage_authority_host`, `azure_authority_host`, `authority_host`  | `AZURE_STORAGE_AUTHORITY_HOST`, `AZURE_AUTHORITY_HOST`| Authority host used in oauth flows.                                  |
| `azure_storage_sas_key`, `azure_storage_sas_token`, `sas_key`, `sas_token`| `AZURE_STORAGE_SAS_KEY`, `AZURE_STORAGE_SAS_TOKEN`| Shared access signature. The signature is expected to be percent-encoded, much like it is provided in the Azure storage explorer or Azure portal.|
| `azure_storage_token`, `bearer_token`, `token`                            | `AZURE_STORAGE_TOKEN`                    | Bearer token.                                                                     |
| `azure_storage_use_emulator`, `object_store_use_emulator`, `use_emulator` | `AZURE_STORAGE_USE_EMULATOR`             | Use object store with azurite storage emulator.                                   |
| `azure_storage_endpoint`, `azure_endpoint`, `endpoint`                    | `AZURE_STORAGE_ENDPOINT`, `AZURE_ENDPOINT` | Override the endpoint used to communicate with blob storage.                    |
| `azure_use_fabric_endpoint`, `use_fabric_endpoint`                        | `AZURE_USE_FABRIC_ENDPOINT`              | Use object store with url scheme `account.dfs.fabric.microsoft.com`               |
| `azure_msi_endpoint`, `azure_identity_endpoint`, `identity_endpoint`, `msi_endpoint`| `AZURE_MSI_ENDPOINT`, `AZURE_IDENTITY_ENDPOINT`| Endpoint to request a IMDS managed identity token.                |
| `azure_object_id`, `object_id`                                            | `AZURE_OBJECT_ID`                        | Object id for use with managed identity authentication.                           |
| `azure_msi_resource_id`, `msi_resource_id`                                | `AZURE_MSI_RESOURCE_ID`                  | Msi resource id for use with managed identity authentication.                     |
| `azure_federated_token_file`, `federated_token_file`                      | `AZURE_FEDERATED_TOKEN_FILE`             | File containing token for Azure AD workload identity federation.                  |
| `azure_skip_signature`, `skip_signature`                                  | `AZURE_SKIP_SIGNATURE`                   | Skip signing requests.                                                            |
| `azure_fabric_token_service_url`, `fabric_token_service_url`              | `AZURE_FABRIC_TOKEN_SERVICE_URL`         | Fabric token service url.                                                         |
| `azure_fabric_workload_host`, `fabric_workload_host`                      | `AZURE_FABRIC_WORKLOAD_HOST`             | Fabric workload host.                                                             |
| `azure_fabric_session_token`, `fabric_session_token`                      | `AZURE_FABRIC_SESSION_TOKEN`             | Fabric session token.                                                             |
| `azure_fabric_cluster_identifier`, `fabric_cluster_identifier`            | `AZURE_FABRIC_CLUSTER_IDENTIFIER`        | Fabric cluster identifier.                                                        |
    </TabItem>

    <TabItem value="gcs" label="Google Cloud Storage">
The following configuration options are supported for Google Cloud Storage object store. See [`object_store` documentation](https://docs.rs/object_store/latest/object_store/gcp/enum.GoogleConfigKey.html) for additional details.

| Configuration Option                                                      | Environment Variable                     | Description                                                                       |
| ------------------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------------------------------- |
| `google_service_account`, `service_account`, `google_service_account_path`, `service_account_path`| `GOOGLE_SERVICE_ACCOUNT`, `GOOGLE_SERVICE_ACCOUNT_PATH`| Path to the service account file.           |
| `google_service_account_key`, `service_account_key`                       | `GOOGLE_SERVICE_ACCOUNT_KEY`             | The serialized service account key.                                               |
| `google_application_credentials`                                          | `GOOGLE_APPLICATION_CREDENTIALS`         | Application credentials path.                                                     |
| `google_skip_signature`, `skip_signature`                                 | `GOOGLE_SKIP_SIGNATURE`                  | Skip signing request.                                                             |
    </TabItem>

    <TabItem value="uc" label="Unity Catalog">
Follow Databricks documentation to create and configure a service principal with external access to the target Delta table via the Unity catalog. This usually involves the following steps:
* Enable external data access for the Metastore the Delta table belongs to.
* Create a Databricks service principal.
* Add the service principal to the relevant Databricks workspace.
* [Grant the principal Unity catalog privileges](https://docs.databricks.com/aws/en/external-access/admin#grant-a-principal-unity-catalog-privileges).

To configure Delta Lake connector to use Unity catalog, specify table URI in the following format: `uc://<workspace>.<schema>.<table>`,
along with the following configuration options
(see [`delta-rs` documentation](https://docs.rs/deltalake-catalog-unity/0.12.0/deltalake_catalog_unity/enum.UnityCatalogConfigKey.html) for additional details):

| Configuration Option                                                      | Environment Variable                     | Description                                                                       |
| ------------------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------------------------------- |
| `databricks_host`                                                         | `DATABRICKS_HOST`                        | Host of the Databricks workspace (e.g., `https://dbc-XXX-XXX.cloud.databricks.com`).|
| `unity_access_token`, `databricks_token`                                         | `UNITY_ACCESS_TOKEN`, `DATABRICKS_TOKEN`        | Access token to authorize API requests.                                           |
| `unity_client_id`, `databricks_client_id`                                 | `UNITY_CLIENT_ID`, `DATABRICKS_CLIENT_ID`| Service principal client id for authorizing requests.                             |
| `unity_client_secret`, `databricks_client_secret`                         | `UNITY_CLIENT_SECRET`, `DATABRICKS_CLIENT_SECRET`| Service principal client secret for authorizing requests.                 |
| `unity_tenant_id`, `databricks_tenant_id`                                 | `UNITY_TENANT_ID`, `DATABRICKS_TENANT_ID`| Authority (tenant) id used in oauth flows.                                        |
| `unity_authority_host`, `databricks_authority_host`                       | `UNITY_AUTHORITY_HOST`, `DATABRICKS_AUTHORITY_HOST`| Authority host used in oauth flows.                                     |
| `unity_msi_endpoint`, `databricks_msi_endpoint`                           | `UNITY_MSI_ENDPOINT`, `DATABRICKS_MSI_ENDPOINT` | Endpoint to request a IMDS managed identity token.                         |
| `unity_object_id`, `databricks_object_id`                                 | `UNITY_OBJECT_ID`, `DATABRICKS_OBJECT_ID`| Object id for use with managed identity authentication.                           |
| `unity_msi_resource_id`, `databricks_msi_resource_id`                     | `UNITY_MSI_RESOURCE_ID`, `DATABRICKS_MSI_RESOURCE_ID`| MSI resource id for use with managed identity authentication.         |
| `unity_federated_token_file`, `databricks_federated_token_file`           | `UNITY_FEDERATED_TOKEN_FILE`, `DATABRICKS_FEDERATED_TOKEN_FILE`| File containing an OIDC token (for example a Kubernetes service account token) for Databricks workload identity federation. Use it with `unity_client_id` and `databricks_host` and no client secret. The file is read again on each token refresh.|
| `unity_allow_http_url`, `databricks_allow_http_url`                       | `UNITY_ALLOW_HTTP_URL`, `DATABRICKS_ALLOW_HTTP_URL`| Allow http url (e.g. http://localhost:8080/api/2.1/...)                 |
    </TabItem>
</Tabs>

A typical connector config includes `unity_client_id`, `unity_client_secret`,  and `databricks_host` options.
To authenticate without a long-lived secret, replace `unity_client_secret` with
`unity_federated_token_file` ([workload identity federation](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-federation)).
If several credentials are set, the connector uses the first of: `unity_access_token`,
`unity_client_id` + `unity_client_secret`, `unity_client_id` + `unity_federated_token_file`.
Unity Catalog options are shared by all Delta Lake connectors in a pipeline, so use one
type of credential for all of them.
You may need to configure additional object store-specific properties,
e.g., you may need to configure `aws_region` when opening a Delta table in S3.

### HTTP client configuration

Additional configuration options to configure HTTP client for remote object stores:

| Configuration Option          | Description                                                                                                                                                    |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `allow_http`                  | Allow non-TLS, i.e. non-HTTPS connections.                                                                                                                     |
| `allow_invalid_certificates`  | Skip certificate validation on https connections. <b>This introduces significant vulnerabilities, and should only be used as a last resort or for testing.</b> |
| `connect_timeout`             | Timeout for only the connect phase of a client. Format: `<number><units>`, e.g., `30s`, `1.5m`.                                                                |
| `http1_only`                  | Only use http1 connections.                                                                                                                                    |
| `http2_only`                  | Only use http2 connections.                                                                                                                                    |
| `http2_keep_alive_interval`   | Interval for HTTP2 Ping frames should be sent to keep a connection alive. Format: `<number><units>`, e.g., `30s`, `1.5m`.                                      |
| `http2_keep_alive_timeout`    | Timeout for receiving an acknowledgement of the keep-alive ping  Format: `<number><units>`, e.g., `30s`, `1.5m`.                                               |
| `http2_keep_alive_while_idle` | Enable HTTP2 keep alive pings for idle connections.                                                                                                            |
| `http2_max_frame_size`        | Maximum frame size to use for HTTP2.                                                                                                                  |
| `pool_idle_timeout`           | The pool max idle timeout. This is the length of time an idle connection will be kept alive. Format: `<number><units>`, e.g., `30s`, `1.5m`.                   |
| `pool_max_idle_per_host`      | Maximum number of idle connections per host.                                                                                                                   |
| `proxy_url`                   | HTTP proxy to use for requests.                                                                                                                                |
| `proxy_ca_certificate`        | PEM-formatted CA certificate for proxy connections.                                                                                                            |
| `proxy_excludes`              | List of hosts that bypass proxy.                                                                                                                               |
| `randomize_addresses`         | Randomize order addresses that the DNS resolution yields. This will spread the connections across more servers.                                                |
| `timeout`                     | Request timeout. The timeout is applied from when the request starts connecting until the response body has finished. Format: `<number><units>`, e.g., `30s`, `1.5m`.|
| `retry_timeout`               | The maximum length of time from the initial request after which no further retries will be attempted. This not only bounds the length of time before a server error will be surfaced to the application, but also bounds the length of time a request’s credentials must remain valid. As requests are retried without renewing credentials or regenerating request payloads, this number should be kept below 5 minutes to avoid errors due to expired credentials and/or request payloads|
| `connect_timeout`             | Set a timeout for only the connect phase of a client. This is the time allowed for the client to establish a connection and if the connection is not established within this time, the client returns a timeout error.|
| `user_agent`                  | User-Agent header to be used by this client.                                                                                                                   |

### Advanced configuration

| Property                    | Type   | Default    | Description   |
|-----------------------------|--------|------------|---------------|
| `batch_size`                | integer| 8192       | <p>Maximum number of rows the connector decodes into one Arrow batch.</p><p>A batch is the unit the connector decodes a Parquet file into, and its memory cost is this many rows of every column it reads. Lower values reduce the memory a read holds at the cost of throughput. The connector already sizes its reads from the table's statistics, so this setting is rarely needed; reach for it when a read holds too much memory, or when the Delta log carries no row counts and so cannot be measured.</p>|
| `scan_parallelism`          | integer| `io_workers`| <p>Number of data files the connector decodes concurrently.</p><p>Reading more files at a time is faster and holds more decoded data in memory at once. Unlike `max_concurrent_readers`, which caps concurrent object store reads across every Delta Lake connector in the pipeline, this applies to one connector and governs the parallelism of a single read.</p><p>Defaults to the pipeline's `io_workers`, or to the workers on each host when `io_workers` is not set.</p>|
| `snapshot_chunk_size`       | string | `10Gi`     | <p>Minimum total size of the data files, such as `"1Gi"`, that the connector reads between two resume points of the initial snapshot. The size is that of the files in storage, not of the rows in memory.</p><p>When `timestamp_column` and `distributed` are not set, the connector reads the snapshot in groups of data files, and records the position after each group. With `transaction_mode` `none`, a pipeline that restarts from a checkpoint continues from that position, not from the start. In another transaction mode, the connector uses groups only if the pipeline can resume an open transaction after a restart, and then all the groups read into one transaction. Otherwise, it reads the snapshot in one query. A group holds at least `scan_parallelism` files, so that the files of one group are read in parallel. A snapshot has at most 1,000 groups, so a group of a large table can be larger than this size. When all the files fit in one group, the connector reads the snapshot in one query.</p>|

## Data type mapping

The following table lists supported Delta Lake data types and corresponding Feldera types.

| Delta Lake type             | Feldera SQL type | Comment       |
|-----------------------------|------------------|---------------|
| `BIGINT`                    | `BIGINT`         |               |
| `BINARY`                    | `VARBINARY`      |               |
| `BOOLEAN`                   | `BOOLEAN`        |               |
| `DATE`                      | `DATE`           |               |
| `DOUBLE`                    | `DOUBLE`         |               |
| `FLOAT`                     | `REAL`           |               |
| `INT`                       | `INT`            |               |
| `SMALLINT`                  | `SMALLINT`       |               |
| `STRING`                    | `STRING`         |               |
| `DECIMAL(P,S)`              | `DECIMAL(P,S)`   | The largest supported precision `P` is 38.|
| `TIMESTAMP`                 | `TIMESTAMP WITH TIME ZONE` or `TIMESTAMP` | Timestamp values are truncated to the microsecond.  Read into a `TIMESTAMP` column, the time zone information gets discarded. |
| `TIMESTAMP_NTZ`             | `TIMESTAMP`      | Timestamp values are truncated to the microsecond. |
| `TINYINT`                   | `TINYINT`        |               |
| `MAP<K,V>`                  | `MAP<K,V>`       |               |
| `ARRAY<T>`                  | `T ARRAY`        |               |
| `STRUCT`                    | `ROW` or [user-defined type](/sql/types#user-defined-types)| structs can be encoded as either anonymous `ROW` types or as named user-defined structs |
| `VARIANT`                   | `VARIANT`        | Read from the Parquet variant binary encoding, keeping the types the writer encoded (dates, decimals, timestamps and binary stay typed inside the `VARIANT`). A table that enables variant shredding (the `variantShredding` or `variantShredding-preview` table feature) is refused. Timestamps with nanosecond precision are truncated to microseconds. A `VARIANT` column stored as a JSON string is also accepted. |


## Reading the Change Data Feed

The `follow` and `snapshot_and_follow` modes reconstruct each change from the
transaction log: they retract every file a commit removed and insert every file
it added. The unchanged rows cancel, so the result is correct, but the work is
proportional to the size of the rewritten files rather than to the size of the
change. An `UPDATE` of ten rows in a 1 GiB file reads 2 GiB.

Delta Lake can record the change itself. Set the `delta.enableChangeDataFeed`
property on the source table and every operation that modifies existing rows
writes the affected rows to a `_change_data` directory, tagged with the kind of
change. The connector does not read them unless asked to:

```sql
ALTER TABLE customer SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
```

On the Feldera side, set `change_feed` to `auto`, which reads change data when a
commit records it and falls back to the commit's file actions when it does not.
The default is `off`, so enabling the table property alone changes nothing.
Only changes committed after the property is set are recorded.

The three settings are:

| `change_feed` | Behavior |
|---------------|----------|
| `auto` | Read change data when a commit records it. |
| `require` | The same, but fail at startup unless the table has the property set. Use it when the connector is provisioned for the cost of reading changed rows rather than rewritten files: without the property it still works, but reads as much as `off`. |
| `off` (default) | Never read change data. |

### What it costs and what it saves

The saving depends on how the table is written:

| Commit | `change_feed = off` reads | `change_feed = auto` reads |
|--------|---------------------------|----------------------------|
| Append (`INSERT`) | the added files | the added files, identically |
| `DELETE` with deletion vectors | the rows the vector newly masks | the same: Delta records no change data for it |
| `DELETE` rewriting files | the removed file and the rewritten file | the deleted rows |
| `UPDATE` or `MERGE` rewriting files | every removed file and every new file | the changed rows, before and after |
| `OPTIMIZE`, compaction | nothing | nothing |

So the change feed is worth enabling for a table maintained by `MERGE` or
`UPDATE` that rewrites whole files, and makes no difference to an append-only
table.

Delta Lake does not record change data for a commit that only adds or only
removes rows. An append is the common case, and so is a `DELETE` on a table with
deletion vectors: the vector already says which rows left, so Delta writes no
change data and the connector reads the commit's file actions instead, applying
the vectors. Two metrics report the split:

| Metric | Meaning |
|--------|---------|
| `input_connector_delta_commits_from_change_data` | commits read from change data |
| `input_connector_delta_commits_from_file_actions` | commits read from added and removed files |

If the second counter rises while the first stays at zero on a table that is
being updated, the writer is not recording change data even though the property
is set: check that `changeDataFeed` is among the table's `writerFeatures`.

### Limits

- Change data files are cleaned up by `VACUUM` along with everything else, so a
  connector that falls further behind than the table's retention window fails
  whichever way it reads.
- Some maintenance operations, `RESTORE` among them, record no change data. The
  connector reads them from their file actions.
- An `UPDATE` reaches the pipeline as a retraction of the old row and an
  insertion of the new one. With [`transaction_mode`](#transactions) set to
  `none` or `snapshot`, those can land in different Feldera steps, leaving
  the row briefly absent from downstream views. The default mode, `always`,
  makes each Delta commit a single Feldera transaction. The `catchup` mode
  batches several commits into one transaction.
- `filter` applies to both images of an update, so a row that moves across the
  filter boundary is retracted or inserted accordingly.
- The `cdc` mode never reads change data. It interprets each row as an event
  whose polarity comes from `cdc_delete_filter`, and Delta's `_change_type` is a
  second, incompatible answer to the same question.

## Column mapping

[Column mapping](https://docs.delta.io/latest/delta-column-mapping.html) lets a
Delta table rename or reorder columns without rewriting its data files. Feldera
reads both mapping modes, `name` and `id`.

## Delta Sharing

The connector can read a table from a server that implements the
[Delta Sharing protocol](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md).
It uses the directory-based access mode of the protocol:

1. The connector authenticates to the server and asks for the storage location
   of the table.
2. The server returns temporary credentials for that location.
3. The connector reads the Delta table directly from the object store. It asks
   for new credentials before the current credentials expire. If the server
   does not state when the credentials expire, the connector assumes that they
   are valid for 15 minutes.

Because the connector reads the table directly, all read modes and all other
connector options work as they do for a table that you open by its storage URI.

### Requirements

| Item        | Requirement |
|-------------|-------------|
| Access mode | The server must offer directory-based access (`dir`) for the table. The connector does not read tables through pre-signed URLs. |
| Storage     | The table must be in Amazon S3, Azure Blob Storage, or Google Cloud Storage. The server selects the storage and supplies the credentials for it. |
| Table files | All files of the table must be in the directory of the table. The connector does not read a table for which the server reports auxiliary locations. |
| Network     | The pipeline must be able to connect to the server, to the object store, and to the token endpoint if you configure one. |

### Configuration

Set `uri` to `delta-sharing://<share>.<schema>.<table>` and add the properties below.

| Property                       | Type   | Description |
|--------------------------------|--------|-------------|
| `delta_sharing_endpoint`*      | string | URL of the Delta Sharing server. This is the `endpoint` field of a sharing profile file. The URL must start with `https://`. |
| `delta_sharing_bearer_token`   | string | Bearer token for the server. See [Bearer token](#bearer-token). |
| `delta_sharing_token_file`     | string | Path of a file in the pipeline container that contains an OIDC token. See [Token file](#token-file). |
| `delta_sharing_token_endpoint` | string | URL of the OAuth token endpoint. The URL must start with `https://`. See [Client certificate](#client-certificate). |
| `delta_sharing_client_id`      | string | OAuth client ID. |
| `delta_sharing_client_pem`     | string | Client certificate in PEM format, followed by its intermediate certificates, if any. |
| `delta_sharing_client_key`     | string | Private key of the client certificate in PEM format, not encrypted. |
| `aws_region`                   | string | AWS region of the bucket that contains the table. Required when the table is in Amazon S3. |

[*]: Required fields

- Select exactly one authentication method. The connector refuses a
  configuration that has none or more than one.
- The server supplies the storage credentials. The connector refuses storage
  credentials, such as `aws_access_key_id`, together with a `delta-sharing://`
  URI.
- These properties apply to one connector. Two connectors in one pipeline can
  read from different servers with different credentials.
- The connector verifies the certificate of the server and of the token
  endpoint against the system trust store of the pipeline container.
- If the share name contains periods, the connector uses the last two parts of
  the name as the schema and the table.

### Authentication

| Method | Properties | Use this method when | Renewal |
|--------|------------|----------------------|---------|
| [Bearer token](#bearer-token) | `delta_sharing_bearer_token` | The data provider gives you a token | None |
| [Token file](#token-file) | `delta_sharing_token_file` | The server trusts an OIDC identity provider, for example your Kubernetes cluster | The connector reads the file before each request to the server |
| [Client certificate](#client-certificate) | `delta_sharing_token_endpoint`, `delta_sharing_client_id`, `delta_sharing_client_pem`, `delta_sharing_client_key` | The server uses OAuth with mutual TLS client authentication ([RFC 8705](https://www.rfc-editor.org/rfc/rfc8705)) | The connector requests a new access token before the current token expires |

If the server answers HTTP 401, the connector gets the token again and repeats
the request one time. This does not apply to `delta_sharing_bearer_token`,
because the connector cannot renew that token.

#### Bearer token

The connector sends the token with each request. It cannot renew the token.
When the token expires, the connector reports an error, and you must put a new
token in the configuration.

A sharing profile file contains both values:

| Profile field | Connector property           |
|---------------|------------------------------|
| `endpoint`    | `delta_sharing_endpoint`     |
| `bearerToken` | `delta_sharing_bearer_token` |

The example reads the token from a
[secret reference](/connectors/secret-references), which you can use for the
value of each connector property.

```json
{
  "uri": "delta-sharing://sales_share.default.orders",
  "mode": "snapshot_and_follow",
  "delta_sharing_endpoint": "https://sharing.example.com/delta-sharing",
  "delta_sharing_bearer_token": "${secret:kubernetes:delta-sharing/token}",
  "aws_region": "us-west-1"
}
```

#### Token file

The file contains a JSON Web Token (JWT) from an OIDC identity provider. The
connector sends this token to the server as the bearer token and does not
change it. The server must trust the issuer of the token, and the token must
have the audience that the server expects.

The connector reads the file again before each request to the server. Thus,
when the identity provider replaces the token in the file, the connector uses
the new token. A [secret reference](/connectors/secret-references) cannot do
this, because Feldera resolves a reference only when the pipeline starts or
resumes.

To use a Kubernetes service account token, mount a projected token with the
necessary audience into the pipeline pods. See
[Extra volumes](/get-started/enterprise/helm-chart-reference#extra-volumes).
Pipeline pods do not contain the default Kubernetes API token, so this property
has no default value.

The token file is a file of the pipeline pod. Thus, a deployment that does not
allow local paths in connectors (`pipeline.allowLocalFileUris: false` in the
[Helm chart values](/get-started/enterprise/helm-chart-reference)) refuses this
property. In such a deployment, use a bearer token or a client certificate.

```json
{
  "uri": "delta-sharing://sales_share.default.orders",
  "mode": "snapshot_and_follow",
  "delta_sharing_endpoint": "https://sharing.example.com/delta-sharing",
  "delta_sharing_token_file": "/var/run/secrets/delta-sharing/token",
  "aws_region": "us-west-1"
}
```

#### Client certificate

The client certificate is the credential. There is no client secret.

1. The connector connects to the token endpoint with mutual TLS and sends an
   OAuth client credentials request that contains the client ID.
2. The token endpoint returns an access token.
3. The connector sends the access token to the Delta Sharing server as the
   bearer token.

The connector also presents the client certificate to the Delta Sharing server
when that server asks for one. This is necessary when the access token is bound
to the certificate.

The connector reads the certificate and the key when the pipeline starts. To
use a new certificate, change the secret and start the pipeline again.

```json
{
  "uri": "delta-sharing://sales_share.default.orders",
  "mode": "snapshot_and_follow",
  "delta_sharing_endpoint": "https://sharing.example.com/shares/v1",
  "delta_sharing_token_endpoint": "https://auth.example.com/oauth/token",
  "delta_sharing_client_id": "<CLIENT_ID>",
  "delta_sharing_client_pem": "${secret:kubernetes:delta-sharing-client/tls.crt}",
  "delta_sharing_client_key": "${secret:kubernetes:delta-sharing-client/tls.key}",
  "aws_region": "eu-central-1"
}
```

### Databricks

| Recipient type  | `delta_sharing_endpoint` | Authentication |
|-----------------|--------------------------|----------------|
| Token           | The `endpoint` field of the credential file | `delta_sharing_bearer_token` |
| OIDC federation | `https://<workspace host>/api/2.0/delta-sharing/metastores/<metastore ID>/recipients/<recipient ID>` | `delta_sharing_token_file` |

Databricks offers directory-based access only for tables that obey its
[cloud token eligibility](https://docs.databricks.com/aws/en/opensharing/create-share#cloud-token-eligibility)
rules. For example, the provider must share the table `WITH HISTORY`.

### Troubleshooting

| Symptom | Cause | Action |
|---------|-------|--------|
| The connector reports that the server does not offer directory-based access to the table | The server offers only pre-signed URLs for this table | Ask the provider to enable directory-based access |
| The connector reports a storage location that is not supported | The table is not in one of the three supported object stores | The connector cannot read this table. [Let us know](https://github.com/feldera/feldera/issues) which object store you need |
| The connector reports that the table has files outside its root directory | The server reports auxiliary locations for the table | The connector cannot read this table. [Let us know](https://github.com/feldera/feldera/issues) if you need this |
| The connector asks you to set `aws_region` | The table is in Amazon S3, and the configuration does not give the region of the bucket | Set `aws_region` |
| HTTP 401 or 403 from the server | The server does not accept the token | Compare the `iss`, `sub`, and `aud` claims in the error message with the trust settings of the server. The message never contains the token |
| TLS error at the token endpoint | The endpoint does not accept the client certificate, or the key does not match the certificate | Check the certificate chain, the key, and the client ID |
| The log shows warnings that a Delta Sharing request failed and that the connector tries again | The server or the token endpoint is not reachable, or answers HTTP 429 or 5xx | None, if the requests succeed later. The connector sends a request again for about one minute before it reports an error. If the pipeline does not start, check the URL and the network |

## Transactions

By default, the Delta Lake connector initiates [transactions](/pipelines/transactions)
when ingesting the table snapshot and following the transaction log.
The `transaction_mode` property configures this feature:

* `none` - the connector does not group inputs into transactions.
* `snapshot` - ingest the initial snapshot of the table in one or several transactions.
* `catchup` - all updates generated by the connector are grouped into transactions, both when reading the initial snapshot
  and when following the transaction log (in `follow`, `snapshot_and_follow`, or `cdc` mode). The connector
  batches multiple Delta table versions into a single Feldera transaction. See
  [below](#ingesting-the-delta-transaction-log-using-transactions).
* `always` (default) - all updates generated by the connector are grouped into transactions, both when reading the initial snapshot
  and when following the transaction log, with one Feldera transaction per Delta log entry.
  See [below](#ingesting-the-delta-transaction-log-using-transactions).
* `manual` - the connector reads the table only when a client tells it which table version to read up to,
  and ingests everything up to that version in one transaction.
  See [below](#setting-the-table-version-from-a-client).

:::note

While a transaction is open, the pipeline produces no output and takes no
checkpoints, and all inputs that the pipeline ingests become part of the
transaction (see [transaction limitations](/pipelines/transactions#limitations)).
With the default `always` mode and no `timestamp_column`, the connector
ingests the initial snapshot in one transaction. Thus, views first update
after the pipeline has ingested the full snapshot, and a pipeline that fails
during the snapshot ingests the snapshot again from the start.
Set `transaction_mode` to `none` to ingest the table without transactions.
Then a pipeline that restarts from a checkpoint continues the snapshot after
the last group of data files that it read (see `snapshot_chunk_size`).

:::

### Ingesting table snapshot using transactions

If the connector is configured in the `snapshot` or `snapshot_and_follow` mode, and its
`transaction_mode` is set to `snapshot`, `catchup`, or `always`, it will ingest the snapshot of the
table in one or several transactions. The exact behavior depends on the value of the `timestamp_column` option.
If `timestamp_column` is not set, the connector will ingest the snapshot of the table in one big transaction.

If `timestamp_column` is set, the connector will ingest the snapshot of the table in a series of batches, one for
each timestamp range of width equal to the `LATENESS` attribute of the `timestamp_column`. Each range will be
ingested in a separate transaction.

See `timestamp_column` documentation for more details.

A [distributed connector](#distributed-connectors) ingests the snapshot
in one transaction across all of the hosts: the transaction commits
only after every host has ingested its part of the snapshot.

### Ingesting the Delta transaction log using transactions

If the connector is configured in the `follow`, `snapshot_and_follow`, or `cdc` mode, and its
`transaction_mode` is set to `catchup`, it ingests the transaction log in batches. When it starts a
Feldera transaction, it reads the latest available version of the Delta table (capped by `end_version` if set) and
ingests all log entries up to and including that version in a single Feldera transaction before committing. It then
repeats for subsequent versions as they appear in the log.

The `catchup` mode offers the most efficient way for the connector to process the entire contents
of the table during backfill and keep up with table changes in steady state.

If `transaction_mode` is set to `always`, the connector ingests the transaction log in a series of transactions,
generating exactly one Feldera transaction for each entry in the table's transaction log. Feldera transaction
boundaries then match the transaction boundaries of the Delta Lake table: as long as the table keeps changing, each log
entry initiates a new Feldera transaction. Use `always` when that one-to-one alignment is required.

### Setting the table version from a client

With `transaction_mode` set to `manual`, the connector reads nothing until a
client sends it the `set_target_version` connector command.  The command names
a version of the table, and the connector ingests the table up to and
including that version in one transaction:

```bash
curl -X POST \
  "http://127.0.0.1:8080/v0/pipelines/{pipeline_name}/tables/{table_name}/connectors/{connector_name}/command" \
  -H "Content-Type: application/json" \
  -d '{"set_target_version": 42}'
```

Use this mode when a client decides which versions of the tables the views of
the pipeline show, for example when a job writes several Delta tables and the
pipeline must process the versions that belong together as one change.

What the connector reads depends on `mode`:

| `mode`                | First target version | Each later target version |
|-----------------------|----------------------|---------------------------|
| `snapshot`            | The snapshot of the table at the target version.  The connector then reaches the end of its input. | Not accepted. |
| `snapshot_and_follow` | The snapshot of the table at the target version. | The changes in the versions after the previous target version, up to and including the new one. |
| `follow`, `cdc`       | The changes in the versions after the start version, up to and including the target version.  The start version is the one that `version` or `datetime` selects, or else the latest version of the table when the connector starts. | The changes in the versions after the previous target version, up to and including the new one. |

The command returns when the connector is in a transaction: the connector
starts a transaction, or joins the one that is open.  The response says what
the command did:

```json
{"target_version": 42, "status": "accepted"}
```

| `status`    | Meaning |
|-------------|---------|
| `accepted`  | The connector is in a transaction and reads the table up to the target version. |
| `unchanged` | The command had no effect, because the connector is at the target version already. |

In the Python SDK, `Pipeline.set_delta_target_version` sends the command.  It
returns `True` for `accepted` and `False` for `unchanged`:

```python
pipeline.set_delta_target_version("orders", "orders_delta", 42)
```

#### Ingesting several tables in one transaction

To ingest versions of several tables as one change, start a transaction with
the [transaction API](/pipelines/transactions#transaction-api), set the target
version of each connector, and commit:

```python
transaction_id = pipeline.start_transaction()
pipeline.set_delta_target_version("orders", "orders_delta", 42)
pipeline.set_delta_target_version("customers", "customers_delta", 17)
pipeline.commit_transaction(transaction_id)
```

Each connector joins the transaction before its command returns, so the client
can commit at once.  The transaction then commits when every connector has
ingested its table up to its target version.

`Pipeline.advance_delta_tables` does these steps in one call, and returns when
the transaction has committed:

```python
pipeline.advance_delta_tables({
    ("orders", "orders_delta"): 42,
    ("customers", "customers_delta"): 17,
})
```

A transaction cannot be rolled back.  If a connector refuses its target
version, the function sets no other target version, commits the transaction
with the target versions that the connectors before it accepted, and raises the
error.  It also raises an error if a connector stopped with a
[fatal error](#failures-and-restarts), because a part of the input of that
connector can then be missing from the transaction.  In a multihost pipeline,
a refused target version can also keep the transaction from committing (see
[Failures and restarts](#failures-and-restarts)); pass `timeout_s` to limit
the wait for the commit.

Without a transaction from the API, the command starts a transaction for the
connector, which commits when the connector reaches the target version.  If
another connector has a transaction open at that time, the two share it.

#### When the connector accepts a target version

The connector accepts a target version only when all of these conditions are
true:

- The connector is not
  [paused](/connectors/orchestration#input-connectors).  A connector in a
  paused pipeline does accept a target version: it ingests the table when
  the pipeline runs again, and the transaction stays open until then.
- The connector has reached its previous target version, and the transaction
  that holds it has committed.  Thus a client sets at most one target version
  for each connector in a transaction.
- The table has the target version, and the target version is not lower than
  the version that the connector has reached.

Otherwise, the command fails and changes nothing, except in the multihost case
in [Failures and restarts](#failures-and-restarts):

| HTTP status               | Cause | What to do |
|---------------------------|-------|------------|
| `400 Bad Request`         | The table has no such version, the target version is lower than the version that the connector has reached, or the connector is not in the `manual` mode. | Correct the command. |
| `409 Conflict`            | The connector is paused, it reads up to another target version, or the transaction with its previous target version has not committed. | Send the command again after you start the connector or after the transaction commits. |
| `503 Service Unavailable` | The connector could not read the latest version of the table, the pipeline did not put the connector in a transaction in time, or, in a multihost pipeline, the coordinator is still sending another command to the hosts of the connector. | Send the command again. |

A command with the target version that the connector reads up to at that time
is not an error: it waits until the connector is in the transaction, as the
first command did.  Thus a client that gets no response to a command can send
the same command again.

The `manual` mode is not valid with `timestamp_column` or `end_version`.  In
`snapshot` and `snapshot_and_follow` modes it is also not valid with `version`
or `datetime`, because the first target version selects the snapshot.

#### Failures and restarts

- If the connector fails to read a version, it [reads it
  again](#retries-and-at-least-once-delivery), and the transaction stays open
  meanwhile.  The pipeline has one transaction at a time, so until the read
  succeeds, the views do not change and the pipeline makes no checkpoint.  By
  default the connector reads again without a limit; set `max_retries` to
  limit the attempts.
- If the connector stops with a fatal error before it reaches the target
  version, for example after `max_retries` attempts, its part of the
  transaction commits with the input that it had already ingested.  To find
  out, read the status of the connector after the commit: `fatal_error` is
  set, and the `version` in its
  [completed frontier](/pipelines/latency#measuring-end-to-end-latency-with-input-frontiers)
  is lower than the target version.
- The connector does not keep a target version when the pipeline stops.  After
  the pipeline restarts from a checkpoint, the connector is at the last
  version in the checkpoint and waits for a target version.  The client can
  send the last target version again: the command has no effect if the
  connector is at that version already.
- In a multihost pipeline, the command goes to every host of a
  [distributed connector](#distributed-connectors).  If a host fails the first
  target version after another host has accepted it, the client gets the
  error, but the hosts that accepted the target version read their shares of
  the snapshot in a transaction that needs every host.  Until the command
  reaches every host, the transaction stays open: the views do not change, the
  pipeline makes no checkpoint, and a suspend waits.  Send the same command
  again until it succeeds; it has no other effect on the hosts that accepted
  it already.

## Ingesting time series data from a Delta Lake

Feldera is optimized to efficiently process time series data by taking advantage
of the fact that such data often arrives ordered by timestamp, i.e., every event
has the same or larger timestamp than the previous event. In some cases, events
can get reordered and delayed, but this delay is bounded, e.g., it may not
exceed 1 hour. We refer to this bound as **lateness** and specify it by
attaching the [`LATENESS`](/sql/streaming#lateness-expressions) attribute to the
timestamp column of the table declaration.  See our [Time Series Analysis
Guide](/tutorials/time-series) for more details.

When reading from a Delta Table that contains time series data, the user must
ensure that the initial snapshot of the table is ingested respecting the
`LATENESS` annotation, e.g., if the table contains one year worth of data, and
its lateness is equal to 1 month, then the connector must ingest all data for the
first month before moving to the second month, and so on.  If this requirement
is violated, the pipeline will drop records that arrive more that `LATENESS` out
of order.

This can be achieved using the `timestamp_column` property, which specifies the table column
that serves as an event timestamp. When this property is set, and `mode` is
one of `snapshot` or `snapshot_and_follow`, table rows are ingested in the timestamp
order, respecting the `LATENESS` annotation on the column: each ingested row has a
timestamp no more than `LATENESS` time units earlier than the most recent timestamp
of any previously ingested row.  The ingestion is performed by partitioning the table
into timestamp ranges of width `LATENESS` and ingesting ranges one by one in increasing timestamp order.

Requirements:
* The timestamp column must be of a supported type: integer, `DATE`, or `TIMESTAMP`.
* The timestamp column must be declared with non-zero `LATENESS`.
* `LATENESS` must be a valid constant expression in the [DataFusion
  SQL dialect](https://datafusion.apache.org/). The reason for this is that Feldera
  uses the Apache Datafusion engine to query Delta Lake.  In practice, most
  valid Feldera SQL expressions are accepted by DataFusion.
* For efficient ingest, the Delta table must be optimized for timestamp-based queries
  using partitioning, Z-ordering, or liquid clustering.
* For efficient ingest, the Delta table must keep statistics (min and max values) for the
  timestamp column. Without them, the connector logs a warning and must read every data file,
  which can take hours on a large table. By default, Delta keeps statistics only for the first
  32 columns, and each field of a nested column counts as one column. See
  [data skipping](https://docs.databricks.com/aws/en/tables/data-skipping) to choose the
  columns that get statistics.
* When `filter` or `snapshot_filter` is set, the connector does not read the timestamp range
  from the statistics. It runs a query that reads every data file that the filter cannot skip.

Note that the `timestamp_column` property only controls the initial table snapshot.
When `mode` is set to `follow` or `snapshot_and_follow` and the connector is following
the transaction log of the table, it ingests changes in the order they appear in the
log.  It is the responsibility of the application that writes to the table
to ensure that changes it applies to the table respect the `LATENESS` annotations.

### Example

The following table contains a timestamp column of type `TIMESTAMP` with `LATENESS` equal
to `INTERVAL 30 days`. Assuming that the oldest timestamp in the table is `2024-01-01T00:00:00`,
the connector will fetch all records with timestamps from `2024-01-01`, then all records for
`2024-01-02`, `2024-01-03`, etc., until all records in the table have been ingested.

```sql
CREATE TABLE transaction(
    trans_date_trans_time TIMESTAMP NOT NULL LATENESS INTERVAL 1 DAY,
    cc_num BIGINT,
    merchant STRING,
    category STRING,
    amt DECIMAL(38, 2),
    trans_num STRING,
    unix_time BIGINT,
    merch_lat DOUBLE,
    merch_long DOUBLE,
    is_fraud BIGINT
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "delta_table_input",
      "config": {
        "uri": "s3://feldera-fraud-detection-data/transaction_train",
        "mode": "snapshot",
        "aws_skip_signature": "true",
        "timestamp_column": "trans_date_trans_time"
      }
    }
  }
]');
```

## Retries and at-least-once delivery

When interacting with an object store such as Amazon S3, the Delta Lake connector must handle
transient failures, including timeouts and expired authentication tokens.

These errors are first handled at the level of individual object store operations, which are
automatically retried when possible. This behavior is controlled by the
[HTTP client configuration](#http-client-configuration) settings: `connect_timeout`,
`timeout`, and `retry_timeout`.

If these lower-level retries are exhausted—or if the error cannot be recovered at the storage
layer—the connector retries the entire operation (for example, re-reading a Delta log entry).
This behavior is controlled by the `max_retries` setting:

* By default, the connector performs unbounded retries.
* Set `max_retries = N` to limit the number of attempts.
* Set `max_retries = 0` to disable retries entirely.

If the connector cannot recover after `N` attempts, it fails with a fatal error and stops
ingesting inputs.

Because retries may occur after partial progress (e.g., after partially processing a Delta log entry),
the same data may be ingested more than once. This is consistent with the connector’s **at-least-once delivery**
guarantee.

To ensure idempotent ingestion, we recommend defining [primary keys](/connectors/unique_keys).

Retry activity is reflected in the connector’s [health status](https://docs.feldera.com/api/#operation/get_pipeline_input_connector_status):
it is marked **UNHEALTHY** while retrying failed operations.

If the pipeline is stopped and restarted during a retry, the connector resumes from the last successfully
ingested table version. This guarantees that no data loss occurs due to object store read errors.

## Distributed connectors

In a multihost pipeline, Feldera assigns each input connector to one
host by default.  That host does all of the work to read the
connector's data.  When one input connector reads most of the
pipeline's data, one host does most of the work.

To spread the work of reading a Delta Lake table's snapshot across the
hosts, set the generic [`distributed`](/connectors#distributed)
attribute to `true`.  Then the connector runs on every host, and each
host reads a different subset of the snapshot's data files.  Together,
the hosts read each file exactly once.

```json
{
  "transport": {
    "name": "delta_table_input",
    "config": {
      "uri": "s3://my-bucket/big_table",
      "mode": "snapshot_and_follow",
      "transaction_mode": "snapshot"
    }
  },
  "distributed": true
}
```

A distributed connector works as follows:

- Host 0 opens the table at the version that the connector's
  configuration selects (the latest version, or the one that `version`
  or `datetime` selects).  The other hosts open the same version, so
  that all of the hosts read one snapshot.
- The hosts divide the snapshot's data files, not its partitions, so an
  unpartitioned table divides as well as a partitioned one.  With a
  `filter` or `snapshot_filter`, the hosts divide only the files that
  the filter can match, according to the per-file statistics and
  partition values in the table's transaction log.  They skip the same
  files as a connector that is not distributed, except with a filter
  that calls a function whose result can change, such as `now()`.  Such
  a filter skips no files, because the hosts could evaluate it
  differently.
- In `follow` and `snapshot_and_follow` modes, only one host follows the
  table's transaction log after the snapshot, because the log is a
  single sequence of commits.  The other hosts end their input after
  their part of the snapshot.
- In `snapshot_and_follow` mode, a distributed connector requires a
  [`transaction_mode`](#transactions) other than `none`.  The default
  mode, `always`, satisfies this requirement.  The hosts
  then read the snapshot in one transaction, which commits after every
  host has read its part, and the host that follows the table reads
  changes only after that.  Otherwise, it could read changes to rows
  before the other hosts read those rows from the snapshot.
- With `transaction_mode` set to `manual`, the hosts read the snapshot at
  the first [target version](#setting-the-table-version-from-a-client)
  in one transaction, and the host that follows the table reads up to each
  later target version.  The `set_target_version` command returns when the
  connector is in the transaction on every host that reads.  If the
  command fails on some of the hosts, send it again: a host that has
  accepted the target version waits for the transaction again and does
  nothing else.
- When the pipeline resumes from a checkpoint, each host continues from
  its own checkpointed state.  A host that had opened the table but not
  yet read its part of the snapshot reads it at the version that it
  opened, so all of the hosts still read one snapshot.  If the
  snapshot's transaction committed before a host read its part, for
  example because the host failed, then that host reads its part in a
  transaction of its own.
  As for any multihost pipeline, the pipeline must have the same number
  of hosts as when it took the checkpoint (see [checkpoint
  sync](/pipelines/checkpoint-sync#how-sync-works)).

Limits:

- A distributed connector that feeds a [table with LATENESS] must set
  [`timestamp_column`](#ingesting-time-series-data-from-a-delta-lake).
  Otherwise, a host that reads ahead of the others could make their
  records late, so the pipeline refuses to start.  With
  `timestamp_column`, the hosts read their parts of the snapshot in
  timestamp order together, through the multihost coordinator.  A host
  ingests a range of timestamps only when no host still has an earlier
  range to ingest, so the slowest host sets the pace.  A host that reads
  ahead of the others holds its ranges back, up to the connector's queue
  limits (`max_queued_records`).  Each range is as wide as the
  `LATENESS` of `timestamp_column`, and moving to the next range waits
  for the multihost coordinator, so a `LATENESS` that is short compared
  with the time that the snapshot covers makes reading it slow.  For now,
  such a connector requires `transaction_mode` to be set to `none`, which
  is not the default.
- A distributed connector does not support `cdc` mode.
- The pipeline and its multihost coordinator must both support
  distributed Delta Lake connectors.  Otherwise, the pipeline fails to
  start.

[table with LATENESS]: /sql/streaming/#lateness-expressions

## Additional examples

### Example: Setting `timestamp_column`

Create a Delta Lake input connector to read a snapshot of a table from a public S3 bucket, using
`unix_time` as the timestamp column.  The column stores event time in seconds since UNIX epoch
and has lateness equal to 30 days (3600 seconds/hour * 24 hours/day * 30 days).
Note the `aws_skip_signature` flag, required to read from the bucket without authentication,

```sql
CREATE TABLE transaction(
    trans_date_trans_time TIMESTAMP,
    cc_num BIGINT,
    merchant STRING,
    category STRING,
    amt DECIMAL(38, 2),
    trans_num STRING,
    unix_time BIGINT LATENESS 3600 * 24 * 30,
    merch_lat DOUBLE,
    merch_long DOUBLE,
    is_fraud BIGINT
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "delta_table_input",
      "config": {
        "uri": "s3://feldera-fraud-detection-data/transaction_train",
        "mode": "snapshot",
        "aws_skip_signature": "true",
        "timestamp_column": "unix_time"
      }
    }
  }
]');
```

### Example: Using `snapshot_and_follow` mode

Read a full snapshot of version 10 of the table before ingesting the stream of
changes for versions 11 onward.  The initial snapshot will be sorted by the
`unix_time` column.  Here and below we only show the contents of the
`transport.config` field of the connector.

```json
{
  "uri": "s3://feldera-fraud-detection-data/transaction_infer",
  "mode": "snapshot_and_follow",
  "version": 10,
  "timestamp_column": "unix_time",
  "aws_skip_signature": "true"
}
```

### Example: Setting AWS credentials

Read a full snapshot of a Delta table using the specified AWS access key. Note that
the `aws_region` parameter is required in this case, because the Delta Lake Rust
library we use does not currently auto-detect the AWS region.

```json
{
  "uri": "s3://feldera-fraud-detection-demo/transaction_train",
  "mode": "snapshot",
  "aws_access_key_id": "<AWS_ACCESS_KEY_ID>",
  "aws_secret_access_key": "<AWS_SECRET_ACCESS_KEY>",
  "aws_region": "us-east-1"
}
```

### Example: Unity catalog

Read table snapshot via Unity catalog.

```json
{
  "uri": "uc://feldera_experimental.default.people_2m",
  "mode": "snapshot",
  "unity_client_id": "<CLIENT_ID>",
  "unity_client_secret": "<CLIENT_SECRET>",
  "databricks_host": "https://dbc-XXX-XXX.cloud.databricks.com",
  "aws_region": "us-west-1"
}
```

Read the same table with workload identity federation instead of a client secret.

```json
{
  "uri": "uc://feldera_experimental.default.people_2m",
  "mode": "snapshot",
  "unity_client_id": "<CLIENT_ID>",
  "unity_federated_token_file": "/var/run/secrets/databricks/token",
  "databricks_host": "https://dbc-XXX-XXX.cloud.databricks.com",
  "aws_region": "us-west-1"
}
```
