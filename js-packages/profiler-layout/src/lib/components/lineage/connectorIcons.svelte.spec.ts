import { describe, expect, it } from 'vitest'
import { render } from 'vitest-browser-svelte'
import IconS3 from '../../assets/icons/amazon-s3.svg?component'
import IconKafka from '../../assets/icons/apache-kafka.svg?component'
import IconDynamoDb from '../../assets/icons/aws-dynamodb.svg?component'
import IconDeltaLake from '../../assets/icons/databricks-delta-lake-icon.svg?component'
import IconNats from '../../assets/icons/nats.svg?component'
import IconPostgres from '../../assets/icons/postgresql.svg?component'
import IconRedis from '../../assets/icons/redis.svg?component'
import ConnectorIcon from './ConnectorIcon.svelte'
import { connectorIcon } from './connectorIcons'

// Every variant of `TransportConfig` in crates/feldera-types/src/config.rs, by its serde name.
const transports = {
  file_input: { fdClass: 'fd-file-search' },
  file_output: { fdClass: 'fd-file-search' },
  nats_input: { logo: IconNats },
  nats_output: { logo: IconNats },
  kafka_input: { logo: IconKafka },
  kafka_output: { logo: IconKafka },
  pub_sub_input: { fdClass: 'fd-plug-2' },
  url_input: { fdClass: 'fd-server' },
  s3_input: { logo: IconS3 },
  delta_table_input: { logo: IconDeltaLake },
  delta_table_output: { logo: IconDeltaLake },
  dynamodb_output: { logo: IconDynamoDb },
  redis_output: { logo: IconRedis },
  iceberg_input: { fdClass: 'fd-plug-2' },
  iceberg_output: { fdClass: 'fd-plug-2' },
  postgres_input: { logo: IconPostgres },
  postgres_cdc_input: { logo: IconPostgres },
  postgres_output: { logo: IconPostgres },
  datagen: { fdClass: 'fd-plug-2' },
  nexmark: { fdClass: 'fd-plug-2' },
  http_input: { fdClass: 'fd-server' },
  http_output: { fdClass: 'fd-server' },
  ad_hoc_input: { fdClass: 'fd-code-xml' },
  clock_input: { fdClass: 'fd-plug-2' },
  s2_input: { fdClass: 'fd-plug-2' },
  s2_output: { fdClass: 'fd-plug-2' },
  null_output: { fdClass: 'fd-circle-slash' },
  empty_input: { fdClass: 'fd-circle-slash' }
}

describe('connectorIcon', () => {
  it.each(Object.entries(transports))('gives %s its icon', (transport, icon) => {
    expect(connectorIcon(transport)).toEqual(icon)
  })

  it.each([
    '',
    'adhoc_input',
    'KAFKA_INPUT',
    'kafka',
    'toString',
    '__proto__',
    'constructor'
  ])('gives the generic icon to the unknown transport %j', (transport) => {
    expect(connectorIcon(transport)).toEqual({ fdClass: 'fd-plug-2' })
  })
})

describe('ConnectorIcon', () => {
  it('draws a logo as an SVG element with the given class', async () => {
    const { container } = render(ConnectorIcon, { transport: 'kafka_input', class: 'size-4' })
    const svg = container.querySelector('svg')
    expect(svg?.getAttribute('class')).toContain('size-4')
    expect(svg?.getAttribute('aria-hidden')).toBe('true')
  })

  it('draws an fd icon as a span with the given class', async () => {
    const { container } = render(ConnectorIcon, { transport: 'no_such_transport', class: 'size-4' })
    expect(container.querySelector('svg')).toBeNull()
    expect(container.querySelector('span.fd.fd-plug-2.size-4')).not.toBeNull()
  })
})
