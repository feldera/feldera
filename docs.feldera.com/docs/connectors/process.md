# Connectors in a process of their own

By default, a connector runs in the pipeline. The `process` attribute of a
connector runs it in a process of its own, apart from the pipeline. That
process reads the connector's data from its source, or writes it to its sink,
in the connector's format.

The process also resolves the connector's
[secret references](/connectors/secret-references). The pipeline never resolves
them, so the pipeline never holds the connector's secrets.

:::note

Open-source Feldera pipelines do not support `process`. They refuse a
connector that sets it, as
[Pipelines that do not support `process`](#pipelines-that-do-not-support-process)
shows.

:::

## Example

The following Kafka input connector runs in a process of its own. The password
is a secret reference, which the process resolves:

```sql
CREATE TABLE orders (
    id BIGINT,
    amount DECIMAL(10, 2)
) WITH (
  'connectors' = '[{
    "name": "orders-kafka",
    "transport": {
      "name": "kafka_input",
      "config": {
        "topic": "orders",
        "bootstrap.servers": "example.com:9092",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "feldera",
        "sasl.password": "${secret:kubernetes:kafka/password}"
      }
    },
    "format": { "name": "json" },
    "process": {}
  }]'
)
```

## Attributes

All attributes of `process` are optional, so `"process": {}` is valid.

| Attribute | Description |
|---|---|
| `address` | The address of the process's HTTP server, such as `https://orders-kafka-0:8443`. When unset, the pipeline starts the process on its own host, and restarts it when it exits. |
| `commit_interval` | Input connectors only. The time between two commits of the process, such as `"1s"`. When unset, the process chooses. |

## Settings that a connector in a process cannot have

These settings need the pipeline to work on the connector's raw data or on its
transport, which the process does instead. Thus the pipeline refuses them on a
connector that sets `process`:

| Connector | Refused settings |
|---|---|
| Input | `preprocessor`, `distributed`, `soft_delete` |
| Output | `postprocessor`, `distributed`, `index`, `send_snapshot`, `enable_output_buffer`, `commit_interval` in `process` |

The error names the connector's endpoint and the setting, for example:

```text
invalid transport configuration for endpoint 'orders.orders-kafka': an input
connector that sets 'process' cannot set 'preprocessor'
```

## Pipelines that do not support `process`

Not every pipeline supports this attribute. A pipeline that does not support
it refuses the connector, and the pipeline does not start. The error names the
connector's endpoint, `<table or view>.<connector name>`, for example:

```text
invalid transport configuration for endpoint 'orders.orders-kafka': 'process'
is set, but this pipeline runs no input connector in a process of its own;
remove 'process' from the connector's configuration to run the connector in
the pipeline
```

To run the connector in the pipeline, remove `process` from its configuration.

Versions of Feldera that predate this attribute do not refuse the connector.
They ignore `process` and run the connector in the pipeline, which then resolves
the connector's secret references. Before you put secrets that the pipeline
must not hold in such a connector's configuration, make sure that the pipeline
runs a version that knows this attribute.
