# HTTP input connector

Feldera supports directly pushing data to a SQL table over HTTP.

* Unlike other input connectors that must be created by the user as part of the SQL table
  declaration, the HTTP input connector is created automatically for each table in the pipeline.

* Usage is through a special
  endpoint: [/v0/pipelines/:pipeline_name/ingress/:table_name?format=...](/api/#operation/http_input)

* Specify data input format using URL query parameters
  (e.g., `format=...`, and more depending on format).

The HTTP input connector supports [fault
tolerance](/pipelines/fault-tolerance).

## Example usage

We will insert rows into table `product` for pipeline `supply-chain-pipeline`.

### curl

#### One row

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json' \
  -d '{"insert": {"pid": 0, "name": "hammer", "price": 5.0}}'
```

#### One row while providing authorization header

```bash
curl -i -H "Authorization: Bearer <API-KEY>" -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json' \
  -d '{"insert": {"pid": 0, "name": "hammer", "price": 5.0}}'
```

#### Multiple rows as newline-delimited JSON (NDJSON)

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json' \
  -d '{"insert": {"pid": 0, "name": "hammer", "price": 5}}
{"insert": {"pid": 1, "name": "nail", "price": 0.02}}'
```

#### Multiple rows as a JSON array (note: URL parameter `array=true`)

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json&array=true' \
  -d '[{"insert": {"pid": 0, "name": "hammer", "price": 5}}, {"insert": {"pid": 1, "name": "nail", "price": 0.02}}]'
```

#### Delete a row

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json' \
  -d '{"delete": {"pid": 1}}'
```

### Python (direct API calls)

#### Insert 1000 rows in batches of 50

Insert 1000 products named "hammer" with unique product identifiers
and a random price between 1 and 100. Batching can improve throughput.

```python
import random
import requests

api_url = "http://127.0.0.1:8080"
headers = {"authorization": f"Bearer <API-KEY>"}

batch = []
for product_id in range(0, 1000):
    batch.append({"insert": {
        "pid": product_id, "name": "hammer", "price": random.uniform(1.0, 100.0)
    }})
    if len(batch) >= 50 or product_id == 999:
        requests.post(
            f"{api_url}/v0/pipelines/supply-chain-pipeline/ingress/product?format=json&array=true",
            json=batch, headers=headers
        ).raise_for_status()
        batch.clear()
```

### Python (using Python API)

#### Insert 1000 rows in batches of 50

Insert 1000 products named "hammer" with unique product identifiers
and a random price between 1 and 100. Batching can improve throughput.

```python
import random
import requests
from feldera import FelderaClient

api_key = "<API-KEY>"
CLIENT = FelderaClient("http://127.0.0.1:8080", api_key)

batch = []
for product_id in range(0, 1000):
    batch.append({"insert": {
        "pid": product_id, "name": "hammer", "price": random.uniform(1.0, 100.0)
    }})
    if len(batch) >= 50 or product_id == 999:
        CLIENT.push_to_pipeline(
            pipeline_name="supply-chain-pipeline",
            table_name="product",
            format="json",
            array=true,
            data=batch)
        batch.clear()
```

## Input on hold

Input to a table can be on hold for one of these reasons:

* The pipeline is paused.
* The HTTP input connector of the table is paused.
* The pipeline is bootstrapping.
* The input buffer of the connector is full, because the pipeline cannot keep
  up with its input.

While input is on hold, the pipeline takes no data of a request.  If input
is still on hold after about 20 seconds without data and the pipeline
accepted no data from the request, the pipeline answers
`429 Too Many Requests` with the error code `IngressPaused` and a
`Retry-After` header.  No part of the request was applied, so it is safe to
send the request again.  The Python API sends the request again
automatically, as many times as its retry configuration permits.

To push data to a pipeline that you paused on purpose, set the query
parameter `force=true`.  Do not use `force=true` when the input buffer is
full: the pipeline then keeps the data in memory with no limit.

The pipeline cannot refuse a request after it accepted part of the data.  If
input goes on hold at that time, the pipeline still accepts up to 1 MiB of
the request, so that a small request ends normally.  A larger request waits
until input resumes.

The API server has no limit on the time of an upload.  It gives up on a
request only when, for 30 seconds, the pipeline takes no data of the request
and does not answer.  It then answers `503 Service Unavailable` with the
error code `PipelineInteractionUnreachable`.  After this answer the outcome
is unknown: the pipeline can have applied part or all of the request.  This
can occur in these cases:

| Case | What occurs |
|---|---|
| Input goes on hold after the pipeline accepted part of the request, and more than 1 MiB remains | The request waits until input resumes.  If that takes more than 30 seconds, the client gets the 503.  Small requests prevent this |
| The client stops sending data for more than 30 seconds | The client gets the 503 |
| The pipeline refuses a request whose upload continues for more than 60 seconds | The pipeline reads and discards the rest of the body for 60 seconds at most.  A client that sends for longer gets a connection error or a 503 in place of the 429 |

The formats Parquet, Avro, Arrow IPC and raw `blob` have one more rule: the
pipeline accepts data in these formats only at the end of the body.  So the
pipeline can refuse such a request at any time during the upload, and the
client must then send all of the file again.

These rules apply to a pipeline whose runtime version has them.  A pipeline
that runs an older runtime version holds a request with no limit.

## Connector metadata

A request can attach "connector metadata" to the records it carries.  Pass the metadata as a JSON object in the `connector_metadata` query parameter.  The
[`CONNECTOR_METADATA()`](/sql/grammar#connector_metadata) function returns
the object for every record of the request, so a column declared with
`DEFAULT CAST(CONNECTOR_METADATA()['name'] AS type)` receives a value from the
`name` attribute of the object.  The parameter works with every input format.

For example, a test can feed a table declared for a Kafka connector through
the HTTP connector:

```sql
CREATE TABLE events (
  id BIGINT,
  kafka_topic VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['kafka_topic'] AS VARCHAR),
  kafka_offset BIGINT DEFAULT CAST(CONNECTOR_METADATA()['kafka_offset'] AS BIGINT)
);
```

The following request inserts the row `(1, 'orders', 42)`.  The
`connector_metadata` value is the URL encoding of
`{"kafka_topic": "orders", "kafka_offset": 42}`:

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/events?format=json&update_format=raw&connector_metadata=%7B%22kafka_topic%22%3A%22orders%22%2C%22kafka_offset%22%3A42%7D' \
  -d '{"id": 1}'
```

The Python API takes the metadata as a dictionary:

```python
pipeline.input_json(
    "events",
    [{"id": 1}],
    connector_metadata={"kafka_topic": "orders", "kafka_offset": 42},
)
```

A request without the parameter inserts records for which
`CONNECTOR_METADATA()` returns `NULL`, so the metadata columns take the
`NULL` default.  A `connector_metadata` value that is not a JSON object is
rejected with status 400 before the record is ingested.

## Sending a request again

A request can fail with no clear outcome: a timeout, a lost connection, or a
`503` answer from the API server after the pipeline did not answer in time
(see [Input on hold](#input-on-hold)).
The pipeline can still have applied the data of such a request.  A client
that sends the request again can then insert the rows twice.

To send a request again safely, give it an `Idempotency-Key` header with a
key that is unique for its data, for example a UUID.  The key is 1 to 255
visible ASCII characters, with or without double quotes.  The pipeline
applies the data of a key at most once for each table and format:

| Earlier request with the same key | Answer |
|---|---|
| None, or one that failed | The pipeline applies the data. |
| One that is still running | `409`, error code `IdempotencyKeyInProgress`, with `Retry-After: 5`.  The pipeline does not apply the data.  Send the request again later. |
| One that the pipeline applied | `200` with a new completion token, or the same parse errors as the earlier request.  The pipeline does not apply the data again. |
| One with other data or other connector metadata | `422`, error code `IdempotencyKeyMismatch`. |

The pipeline applies all of the data of a request with a key, or none of
it.  To do this, it reads the whole body before it applies any of the data.
This has three costs: the pipeline keeps the data of the request in memory,
it does not apply data while the body arrives, and it applies all of the data
in one step, whatever the value of `max_batch_size`.  A request without a key
does not have these costs.

While input is on hold, the pipeline treats a request with a key as it treats
a Parquet file: it can refuse the request with `429` at any time during the
upload.  The pipeline then applied none of the data, and the key is free for
the next request.

```bash
curl -i -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/supply-chain-pipeline/ingress/product?format=json' \
  -H 'Idempotency-Key: 6f1c2a1e-9d0b-4c55-8a3e-0c4b8f2d7e11' \
  -d '{"insert": {"pid": 0, "name": "hammer", "price": 5}}'
```

These status codes follow the IETF draft [The Idempotency-Key HTTP Header
Field](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/).

The Python API sends the header when you give it a key.  It then sends the
request again after a timeout, a lost connection, or a `409` for a key in
progress:

```python
import uuid

pipeline.input_json("product", rows, idempotency_key=str(uuid.uuid4()))
```

The pipeline keeps the outcome of a key for 24 hours, and the outcomes of at
most 100,000 keys for each table and format.  A checkpoint records the
outcomes of the keys whose data it holds, and with
[fault tolerance](/pipelines/fault-tolerance) the journal records the others,
so the pipeline keeps the outcomes when it restarts.  After a restart, a
request with a key waits until the pipeline has replayed its journal.

## Additional resources

For more information, see:

* [Tutorial section](/tutorials/basics/part2) on HTTP-based input and output.

* [REST API documentation](/api/#operation/http_input) for the `/ingress` endpoint.

* Data formats such as [JSON](/formats/json) and
  [CSV](/formats/csv)

* [Python API documentation](pathname:///python/)
