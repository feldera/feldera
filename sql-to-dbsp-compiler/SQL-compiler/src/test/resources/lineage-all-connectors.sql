-- A test program for the data lineage, with one connector for each transport
-- that a SQL WITH clause accepts. All endpoints and credentials are fake.
-- Do not start this pipeline, because the endpoints do not exist.
--
-- Transports that are not in this program:
--   http_input, http_output: the runtime makes them for each HTTP ingress or egress request.
--   ad_hoc_input: the runtime makes it for each ad hoc INSERT query.
--   clock_input: the runtime makes it when the program uses NOW().

-- ---------------------------------------------------------------- sources

CREATE TABLE kafka_orders (
    order_id BIGINT NOT NULL PRIMARY KEY,
    customer_id BIGINT,
    amount DECIMAL(12, 2),
    ts TIMESTAMP
) WITH ('connectors' = '[
  {
    "name": "kafka_orders_json",
    "transport": {
      "name": "kafka_input",
      "config": {
        "bootstrap.servers": "kafka-1.example.com:9092,kafka-2.example.com:9092",
        "topic": "orders",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "orders-reader",
        "sasl.password": "fake-kafka-password",
        "start_from": "earliest"
      }
    },
    "format": {"name": "json", "config": {"update_format": "raw", "array": false}}
  },
  {
    "name": "kafka_orders_avro",
    "transport": {
      "name": "kafka_input",
      "config": {
        "bootstrap.servers": "${secret:kubernetes:kafka-creds/bootstrap}",
        "topic": "orders-avro"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "update_format": "raw",
        "registry_urls": ["https://registry-user:fake-registry-pass@schema-registry.example.com:8081"]
      }
    }
  }
]');

CREATE TABLE s3_events (
    event_id BIGINT,
    kind VARCHAR,
    ts TIMESTAMP
) WITH ('connectors' = '[{
    "name": "s3_events_csv",
    "transport": {
      "name": "s3_input",
      "config": {
        "bucket_name": "example-events-bucket",
        "prefix": "events/2026/",
        "region": "us-west-2",
        "aws_access_key_id": "AKIAEXAMPLEFAKEKEY00",
        "aws_secret_access_key": "fakeSecretAccessKey/ExampleOnly1234567890"
      }
    },
    "format": {"name": "csv", "config": {"headers": true}}
}]');

CREATE TABLE delta_customers (
    customer_id BIGINT,
    name VARCHAR,
    country VARCHAR
) WITH ('connectors' = '[
  {
    "name": "delta_customers_s3",
    "transport": {
      "name": "delta_table_input",
      "config": {
        "uri": "s3://example-lakehouse/customers",
        "mode": "snapshot_and_follow",
        "aws_access_key_id": "AKIAEXAMPLEFAKEKEY01",
        "aws_secret_access_key": "fakeSecretAccessKey/ExampleOnly0000000001",
        "aws_region": "us-east-1"
      }
    }
  },
  {
    "name": "delta_customers_azure",
    "transport": {
      "name": "delta_table_input",
      "config": {
        "uri": "abfss://lakehouse@exampleaccount.dfs.core.windows.net/customers?sv=2024-01-01&sig=fakeSasToken",
        "mode": "snapshot",
        "azure_storage_account_name": "exampleaccount",
        "azure_storage_account_key": "ZmFrZS1henVyZS1rZXk="
      }
    }
  }
]');

CREATE TABLE iceberg_products (
    product_id BIGINT,
    title VARCHAR,
    price DECIMAL(10, 2)
) WITH ('connectors' = '[
  {
    "name": "iceberg_products_rest",
    "transport": {
      "name": "iceberg_input",
      "config": {
        "mode": "snapshot",
        "catalog_type": "rest",
        "table_name": "shop.products",
        "rest.uri": "https://catalog-user:fake-catalog-pass@iceberg-catalog.example.com:8181/api/catalog?token=fake",
        "rest.warehouse": "s3://example-warehouse/",
        "s3.access-key-id": "AKIAEXAMPLEFAKEKEY02",
        "s3.secret-access-key": "fakeSecretAccessKey/ExampleOnly0000000002",
        "s3.region": "us-east-1"
      }
    }
  },
  {
    "name": "iceberg_products_glue",
    "transport": {
      "name": "iceberg_input",
      "config": {
        "mode": "snapshot",
        "catalog_type": "glue",
        "table_name": "shop.products",
        "glue.warehouse": "s3://example-warehouse/glue/",
        "glue.region": "us-east-1",
        "glue.access-key-id": "AKIAEXAMPLEFAKEKEY03",
        "glue.secret-access-key": "fakeSecretAccessKey/ExampleOnly0000000003"
      }
    }
  },
  {
    "name": "iceberg_products_metadata",
    "transport": {
      "name": "iceberg_input",
      "config": {
        "mode": "snapshot",
        "metadata_location": "s3://example-warehouse/shop/products/metadata/00001-abc.metadata.json"
      }
    }
  }
]');

CREATE TABLE pg_accounts (
    account_id BIGINT,
    owner VARCHAR,
    balance DECIMAL(14, 2)
) WITH ('connectors' = '[
  {
    "name": "pg_accounts_query",
    "transport": {
      "name": "postgres_input",
      "config": {
        "uri": "postgres://reader:fake-pg-pass@pg.example.com:5432/bank?sslmode=require",
        "query": "SELECT account_id, owner, balance FROM accounts"
      }
    }
  },
  {
    "name": "pg_accounts_libpq",
    "transport": {
      "name": "postgres_input",
      "config": {
        "uri": "host=pg-replica.example.com port=5433 dbname=bank user=reader password=fake-libpq-pass",
        "query": "SELECT account_id, owner, balance FROM accounts"
      }
    }
  }
]');

CREATE TABLE pg_cdc_transfers (
    transfer_id BIGINT NOT NULL PRIMARY KEY,
    from_account BIGINT,
    to_account BIGINT,
    amount DECIMAL(14, 2)
) WITH ('connectors' = '[{
    "name": "pg_cdc_transfers",
    "transport": {
      "name": "postgres_cdc_input",
      "config": {
        "uri": "postgresql://replicator:fake-cdc-pass@pg-primary.example.com:5432/bank",
        "publication": "feldera_pub",
        "source_table": "public.transfers"
      }
    }
}]');

CREATE TABLE nats_sensor_readings (
    sensor_id INT,
    reading DOUBLE,
    ts TIMESTAMP
) WITH ('connectors' = '[{
    "name": "nats_sensors",
    "transport": {
      "name": "nats_input",
      "config": {
        "connection_config": {
          "server_url": "nats://nats-user:fake-nats-pass@nats.example.com:4222",
          "auth": {"user_and_password": {"user": "nats-user", "password": "fake-nats-pass"}}
        },
        "stream_name": "sensors",
        "consumer_config": {"deliver_policy": "All", "filter_subjects": ["sensors.>"]}
      }
    },
    "format": {"name": "json", "config": {"update_format": "raw"}}
}]');

CREATE TABLE pubsub_clicks (
    user_id BIGINT,
    page VARCHAR,
    ts TIMESTAMP
) WITH ('connectors' = '[{
    "name": "pubsub_clicks",
    "transport": {
      "name": "pub_sub_input",
      "config": {
        "project_id": "example-project-123",
        "subscription": "clicks-sub",
        "credentials": "{\"type\": \"service_account\", \"private_key\": \"fake-key\"}"
      }
    },
    "format": {"name": "json", "config": {"update_format": "raw"}}
}]');

CREATE TABLE s2_logs (
    line VARCHAR
) WITH ('connectors' = '[{
    "name": "s2_logs",
    "transport": {
      "name": "s2_input",
      "config": {
        "basin": "example-basin",
        "stream": "app-logs",
        "auth_token": "${secret:kubernetes:s2-creds/token}"
      }
    },
    "format": {"name": "raw", "config": {"mode": "lines"}}
}]');

CREATE TABLE file_seed (
    id INT,
    label VARCHAR
) WITH ('connectors' = '[
  {
    "name": "file_seed_abs",
    "transport": {"name": "file_input", "config": {"path": "/var/data/seed.csv", "follow": false}},
    "format": {"name": "csv"}
  },
  {
    "name": "file_seed_rel",
    "transport": {"name": "file_input", "config": {"path": "data/seed.parquet"}},
    "format": {"name": "parquet"}
  }
]');

CREATE TABLE url_prices (
    symbol VARCHAR,
    price DOUBLE
) WITH ('connectors' = '[{
    "name": "url_prices",
    "transport": {
      "name": "url_input",
      "config": {"path": "https://api-user:fake-api-pass@prices.example.com:8443/v1/prices.json?api_key=fake-api-key#latest"}
    },
    "format": {"name": "json", "config": {"update_format": "raw", "array": true}}
}]');

CREATE TABLE datagen_users (
    user_id BIGINT,
    email VARCHAR
) WITH ('connectors' = '[{
    "name": "datagen_users",
    "transport": {
      "name": "datagen",
      "config": {
        "plan": [{"limit": 1000, "rate": 100, "fields": {"email": {"strategy": "email"}}}],
        "seed": 1
      }
    }
}]');

CREATE TABLE nexmark_bid (
    auction BIGINT,
    bidder BIGINT,
    price BIGINT,
    channel VARCHAR,
    url VARCHAR,
    date_time TIMESTAMP,
    extra VARCHAR
) WITH ('connectors' = '[{
    "name": "nexmark_bids",
    "transport": {"name": "nexmark", "config": {"table": "bid", "options": {"events": 100000}}}
}]');

CREATE TABLE empty_placeholder (
    id INT
) WITH ('connectors' = '[{
    "name": "empty_placeholder",
    "transport": {"name": "empty_input"}
}]');

-- ---------------------------------------------------------------- sinks

CREATE MATERIALIZED VIEW order_totals
WITH ('connectors' = '[
  {
    "name": "kafka_order_totals",
    "transport": {
      "name": "kafka_output",
      "config": {
        "bootstrap.servers": "SASL_SSL://kafka-1.example.com:9093",
        "topic": "order-totals",
        "sasl.username": "writer",
        "sasl.password": "fake-kafka-writer-pass"
      }
    },
    "format": {"name": "json", "config": {"update_format": "insert_delete", "array": false}}
  },
  {
    "name": "kafka_order_totals_avro",
    "transport": {
      "name": "kafka_output",
      "config": {"bootstrap.servers": "kafka-avro.example.com:9092", "topic": "order-totals-avro"}
    },
    "format": {
      "name": "avro",
      "config": {"update_format": "raw", "registry_urls": ["http://schema-registry.example.com:8081"]}
    }
  }
]')
AS SELECT customer_id, SUM(amount) AS total FROM kafka_orders GROUP BY customer_id;

CREATE MATERIALIZED VIEW customer_countries
WITH ('connectors' = '[{
    "name": "delta_customer_countries",
    "transport": {
      "name": "delta_table_output",
      "config": {
        "uri": "gs://example-gcs-lake/customer_countries",
        "mode": "truncate",
        "google_service_account_key": "{\"private_key\": \"fake-gcs-key\"}"
      }
    }
}]')
AS SELECT country, COUNT(*) AS customers FROM delta_customers GROUP BY country;

CREATE MATERIALIZED VIEW product_prices
WITH ('connectors' = '[{
    "name": "iceberg_product_prices",
    "transport": {
      "name": "iceberg_output",
      "config": {
        "table_name": "analytics.product_prices",
        "catalog_type": "rest",
        "rest.uri": "https://iceberg-catalog.example.com:8181/api/catalog",
        "rest.credential": "client-id:fake-client-secret",
        "s3.access-key-id": "AKIAEXAMPLEFAKEKEY04",
        "s3.secret-access-key": "fakeSecretAccessKey/ExampleOnly0000000004"
      }
    }
}]')
AS SELECT product_id, title, price FROM iceberg_products;

CREATE MATERIALIZED VIEW account_balances
WITH ('connectors' = '[{
    "name": "pg_account_balances",
    "transport": {
      "name": "postgres_output",
      "config": {
        "uri": "postgres://writer:fake-pg-writer-pass@pg-warehouse.example.com:5432/analytics",
        "table": "account_balances"
      }
    },
    "index": "account_balances_idx"
}]')
AS SELECT account_id, owner, balance FROM pg_accounts;

CREATE INDEX account_balances_idx ON account_balances(account_id);

CREATE MATERIALIZED VIEW transfer_totals
WITH ('connectors' = '[{
    "name": "redis_transfer_totals",
    "transport": {
      "name": "redis_output",
      "config": {"connection_string": "redis://:fake-redis-pass@redis.example.com:6379/0"}
    },
    "format": {"name": "json"},
    "index": "transfer_totals_idx"
}]')
AS SELECT from_account, SUM(amount) AS total FROM pg_cdc_transfers GROUP BY from_account;

CREATE INDEX transfer_totals_idx ON transfer_totals(from_account);

CREATE MATERIALIZED VIEW sensor_averages
WITH ('connectors' = '[
  {
    "name": "dynamodb_sensor_averages",
    "transport": {
      "name": "dynamodb_output",
      "config": {
        "table": "sensor_averages",
        "region": "eu-west-1",
        "aws_access_key_id": "AKIAEXAMPLEFAKEKEY05",
        "aws_secret_access_key": "fakeSecretAccessKey/ExampleOnly0000000005"
      }
    },
    "index": "sensor_averages_idx"
  },
  {
    "name": "dynamodb_sensor_averages_local",
    "transport": {
      "name": "dynamodb_output",
      "config": {
        "table": "sensor_averages",
        "region": "us-east-1",
        "endpoint_url": "http://dynamo-user:fake-dynamo-pass@localstack.example.com:4566"
      }
    },
    "index": "sensor_averages_idx"
  }
]')
AS SELECT sensor_id, AVG(reading) AS avg_reading FROM nats_sensor_readings GROUP BY sensor_id;

CREATE INDEX sensor_averages_idx ON sensor_averages(sensor_id);

CREATE MATERIALIZED VIEW click_counts
WITH ('connectors' = '[{
    "name": "nats_click_counts",
    "transport": {
      "name": "nats_output",
      "config": {
        "connection_config": {
          "server_url": "nats://nats.example.com:4222",
          "auth": {"token": "fake-nats-token"}
        },
        "subject": "clicks.counts"
      }
    },
    "format": {"name": "json", "config": {"update_format": "insert_delete"}}
}]')
AS SELECT page, COUNT(*) AS clicks FROM pubsub_clicks GROUP BY page;

CREATE MATERIALIZED VIEW log_lines
WITH ('connectors' = '[{
    "name": "s2_log_lines",
    "transport": {
      "name": "s2_output",
      "config": {"basin": "example-basin", "stream": "filtered-logs", "auth_token": "fake-s2-token"}
    },
    "format": {"name": "json", "config": {"update_format": "insert_delete"}}
}]')
AS SELECT line FROM s2_logs WHERE line LIKE '%ERROR%';

CREATE MATERIALIZED VIEW seed_export
WITH ('connectors' = '[
  {
    "name": "file_seed_export_csv",
    "transport": {"name": "file_output", "config": {"path": "/var/data/out/seed_export.csv"}},
    "format": {"name": "csv"}
  },
  {
    "name": "file_seed_export_parquet",
    "transport": {"name": "file_output", "config": {"path": "out/seed_export.parquet"}},
    "format": {"name": "parquet"}
  }
]')
AS SELECT id, label FROM file_seed;

CREATE MATERIALIZED VIEW everything_else
WITH ('connectors' = '[{
    "name": "null_sink",
    "transport": {"name": "null_output"}
}]')
AS SELECT
    (SELECT COUNT(*) FROM s3_events) AS s3_events,
    (SELECT COUNT(*) FROM url_prices) AS url_prices,
    (SELECT COUNT(*) FROM datagen_users) AS datagen_users,
    (SELECT COUNT(*) FROM nexmark_bid) AS nexmark_bids,
    (SELECT COUNT(*) FROM empty_placeholder) AS empty_rows;
