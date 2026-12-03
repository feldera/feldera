# Iceberg connector test harness

Iceberg connector tests are the cases in `connectors/src/test/iceberg.rs`, which
run in the connector suites of `static-connectors`.  Since Iceberg's Rust ecosystem
is not yet self-contained, tests rely on several external components and are
feature gated using:

* `iceberg-tests-fs` - enables tests using local file system
* `iceberg-tests-glue` - enables tests using S3 and AWS Glue catalog
* `iceberg-tests-rest` - enables tests using S3 and Rest catalog.
* `iceberg-tests-s3tables` - enables tests using an Amazon S3 Tables catalog.

The tests of the source connector create their tables with `pyiceberg`, which can
also overwrite and delete rows.  The
`create_test_tables_s3.py` script in this directory can be used to create an
Iceberg table.  By default it creates the table in the local FS.  It can also be
used with the `--catalog glue` flag to create a table in S3 using AWS Glue catalog.
We used the latter feature to create a test table in
`s3://feldera-ci-iceberg/test_table_v3`.  This table is used to run tests with
Glue and REST catalogs (see below).

## FS-based tests

These tests create an Iceberg table in the local file syste using the
`create_test_tables_s3.py` script and read this table using different configurations.
Before running the tests, make sure that you have Python dependencies listed
in `./requirements.txt` installed:

* `pip install -r crates/iceberg/src/test/requirements.txt`
* Run the following command in the `static-connectors` crate: `cargo test --features="iceberg-tests-fs" --test connector_suites -- test::iceberg::localfs`

## Glue catalog test

* Provide AWS credentials for an identity with `glue:GetTable` on
  `iceberg_test.test_table_v3` and read on `s3://feldera-ci-iceberg/` in
  `us-west-1`. CI assumes the role in the `ICEBERG_TEST_ROLE`
  repository variable over GitHub OIDC. `ICEBERG_TEST_REGION` overrides the
  region, which defaults to `us-west-1`.
* Run the following command in the `static-connectors` crate: `cargo test --features="iceberg-tests-glue" --test connector_suites -- test::iceberg::glue_s3_input_test`

## Rest catalog test

In order to run this test, we need an Iceberg REST catalog implementation. The AWS Glue catalog
provides one, but unfortunately it is not currently usable with the `iceberg-rust` crate, which
does not yet implement the AWS SigV4 protocol (see SigV4-related config options here:
https://py.iceberg.apache.org/configuration/#rest-catalog). Therefore we instead use a standalone
implementation of the REST catalog from Databricks and bind it to the Glue catalog as the backend:

* Create catalog: `docker run -e AWS_REGION=us-west-1 -e AWS_ACCESS_KEY_ID=<aws access key> -e AWS_SECRET_ACCESS_KEY=<aws secret> -e CATALOG_CATALOG__IMPL=org.apache.iceberg.aws.glue.GlueCatalog -p 8181:8181 tabulario/iceberg-rest:0.1.0`

* `cargo test --features="iceberg-tests-rest" --test connector_suites -- test::iceberg::rest_s3_input_test`

## S3 Tables catalog test

This test reads the table `dev.test_table` (schema `id BIGINT NOT NULL, name STRING,
created_at TIMESTAMP`, 100 rows) from an
[Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-buckets.html)
table bucket (`arn:aws:s3tables:us-west-1:737834633458:bucket/iceberg-test`).

Credentials and region resolve from the ambient AWS provider chain, so the test embeds no
keys. Provide credentials for an identity authorized for `s3tables:GetTable` (to locate the
table metadata) and `s3tables:GetTableData` (to read the metadata and data files) on the
table (talk to leonid@feldera.com), for example via an SSO profile or exported access keys:

* `export AWS_PROFILE=<profile>` (after `aws sso login`), or
  `export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_SESSION_TOKEN=...`
* Run the following command in the `static-connectors` crate: `cargo test --features="iceberg-tests-s3tables" --test connector_suites -- test::iceberg::s3tables_input_test`

## Follow-mode tests

Follow mode needs a catalog both the writer (`pyiceberg`) and the connector
(`iceberg-rust`) can reach, so these tests use a REST catalog over an S3 store.
Unlike the snapshot tests, the writer commits several snapshots (the `create`
and `append` operations of `follow_table.py`) that the connector must tail.

The default connection targets a local setup; override any of the
`FELDERA_ICEBERG_*` variables to point elsewhere.

* Start an S3 store. The repo's `deploy/docker-compose.yml` already runs MinIO on
  `localhost:9000` (`minio` / `miniopasswd`), with a `test` bucket.
* Start a REST catalog backed by that store:

  ```
  docker run -d --name iceberg-rest-follow --network deploy_default -p 8181:8181 \
    -e AWS_ACCESS_KEY_ID=minio -e AWS_SECRET_ACCESS_KEY=miniopasswd -e AWS_REGION=us-east-1 \
    -e CATALOG_WAREHOUSE=s3://test/iceberg-follow \
    -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO \
    -e CATALOG_S3_ENDPOINT=http://deploy-minio-1:9000 \
    -e CATALOG_S3_PATH__STYLE__ACCESS=true -e CATALOG_CLIENTS=1 \
    apache/iceberg-rest-fixture:1.9.1
  ```

* Run the tests in the `static-connectors` crate:
  `cargo test --features="iceberg-tests-follow" --test connector_suites -- test::iceberg::rest_follow`

The deletion-vector tests write their tables with Spark
(`create_v3_tables.py`), because pyiceberg cannot write V3 tables or delete
files. They need `uv` and JDK 17 or 21 on `PATH`. One test writes with
Iceberg 1.9, so it downloads Spark 3.5 and Iceberg 1.9 jars as well.

Overridable settings (defaults in parentheses): `FELDERA_ICEBERG_REST_URI`
(`http://localhost:8181`), `FELDERA_ICEBERG_WAREHOUSE` (`s3://test/iceberg-follow`),
`FELDERA_ICEBERG_S3_ENDPOINT` (`http://localhost:9000`), `FELDERA_ICEBERG_S3_KEY`
(`minio`), `FELDERA_ICEBERG_S3_SECRET` (`miniopasswd`), `FELDERA_ICEBERG_S3_REGION`
(`us-east-1`), `FELDERA_ICEBERG_S3_PATH_STYLE` (`true`).

## Output connector tests

Most cases of the output connector need no service: they use a catalog in memory over a
temporary directory.

* Sink core: `cargo test -p feldera-iceberg --lib output::`
* Endpoint, in the `static-connectors` crate:
  `cargo test --test connector_suites -- integrated::iceberg::tests`

The `rest_output_*` cases write a table with the output connector and read it back with the
input connector. They use the REST catalog and the S3 store of the follow-mode tests, and
create the namespace `FELDERA_ICEBERG_NAMESPACE` (default `follow_ns`) if it does not exist:

* `cargo test --features="iceberg-tests-follow" --test connector_suites -- test::iceberg::rest_output`

`unity_output_round_trip` does the same against the Iceberg REST catalog of Databricks Unity
Catalog, with credentials that the catalog vends. It writes a new table in
`feldera_experimental.iceberg_sink_test` and drops it at the end. It skips unless
`DELTA_TABLE_TEST_UNITY_ACCESS_TOKEN` and `DELTA_TABLE_TEST_UNITY_HOST` are set:

* `cargo test --features="iceberg-tests-unity" --test connector_suites -- test::iceberg::unity_output`

Do not check these tables with PyIceberg: up to version 0.12 it cannot read the manifest
files that `iceberg-rust` writes. Spark and DuckDB can.

# Running tests in CI

Currently only Glue and FS-based tests run in CI.
