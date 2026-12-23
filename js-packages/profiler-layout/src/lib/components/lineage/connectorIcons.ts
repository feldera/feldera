import type { Component } from 'svelte'
import IconS3 from '../../assets/icons/amazon-s3.svg?component'
import IconKafka from '../../assets/icons/apache-kafka.svg?component'
import IconDynamoDb from '../../assets/icons/aws-dynamodb.svg?component'
import IconDeltaLake from '../../assets/icons/databricks-delta-lake-icon.svg?component'
import IconNats from '../../assets/icons/nats.svg?component'
import IconPostgres from '../../assets/icons/postgresql.svg?component'
import IconRedis from '../../assets/icons/redis.svg?component'

/** A vendor logo, or the class of an `fd` icon. */
export type ConnectorIcon = { logo: Component } | { fdClass: string }

// Logos from the CC0 `logos` set (npm `@iconify-json/logos`), except S3, Kafka, Delta Lake and DynamoDB.
const kafka = { logo: IconKafka }
const deltaLake = { logo: IconDeltaLake }
const postgres = { logo: IconPostgres }
const nats = { logo: IconNats }
const file = { fdClass: 'fd-file-search' }
const web = { fdClass: 'fd-server' }
const none = { fdClass: 'fd-circle-slash' }

/** Icon by transport name. A transport that is not in the table gets `genericIcon`. */
const transportIcons: Record<string, ConnectorIcon> = {
  kafka_input: kafka,
  kafka_output: kafka,
  s3_input: { logo: IconS3 },
  delta_table_input: deltaLake,
  delta_table_output: deltaLake,
  postgres_input: postgres,
  postgres_cdc_input: postgres,
  postgres_output: postgres,
  dynamodb_output: { logo: IconDynamoDb },
  redis_output: { logo: IconRedis },
  nats_input: nats,
  nats_output: nats,
  file_input: file,
  file_output: file,
  url_input: web,
  http_input: web,
  http_output: web,
  ad_hoc_input: { fdClass: 'fd-code-xml' },
  empty_input: none,
  null_output: none
}

/** For a connector with no logo, such as Iceberg, Pub/Sub, S2 and the data generators. */
const genericIcon: ConnectorIcon = { fdClass: 'fd-plug-2' }

// `hasOwn` prevents a name such as `constructor` from matching a member of `Object.prototype`.
export const connectorIcon = (transport: string): ConnectorIcon =>
  Object.hasOwn(transportIcons, transport) ? transportIcons[transport] : genericIcon
