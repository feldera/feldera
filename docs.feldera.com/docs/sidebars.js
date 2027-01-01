/**
 * Creating a sidebar enables you to:
 - create an ordered group of docs
 - render a sidebar for each doc of that group
 - provide next/previous navigation

 The sidebars can be generated from the filesystem, or explicitly defined here.

 Create as many sidebars as you want.
 */

// @ts-check

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */

// Installation section
const installation = {
    type: 'category',
    label: 'Install Feldera',
    link: {
        type: 'doc',
        id: 'get-started/index'
    },
    items: [
        'get-started/docker',
        'get-started/sandbox',
        {
            type: 'category',
            label: 'Feldera Enterprise',
            link: {
                type: 'doc',
                id: 'get-started/enterprise/index'
            },
            items: [
                'get-started/enterprise/quickstart',
                'get-started/enterprise/helm-guide',
                'get-started/enterprise/helm-chart-reference',
                {
                    type: 'category',
                    label: 'Kubernetes guides',
                    link: {
                        type: 'doc',
                        id: 'get-started/enterprise/kubernetes-guides/index',
                    },
                    items: [
                        'get-started/enterprise/kubernetes-guides/k3d',
                        {
                            type: 'category',
                            label: 'EKS',
                            link: {
                                type: 'doc',
                                id: 'get-started/enterprise/kubernetes-guides/eks/index',
                            },
                            items: [
                                'get-started/enterprise/kubernetes-guides/eks/cluster',
                                'get-started/enterprise/kubernetes-guides/eks/envoy-gateway'
                            ]
                        },
                    ]
                },
                {
                    type: 'category',
                    label: 'Authentication',
                    link: {
                        type: 'doc',
                        id: 'get-started/enterprise/authentication/index',
                    },
                    items: [
                        'get-started/enterprise/authentication/roles',
                        'get-started/enterprise/authentication/machine-to-machine',
                        'get-started/enterprise/authentication/aws-cognito',
                        'get-started/enterprise/authentication/okta-sso',
                    ]
                },
                'get-started/enterprise/https',
                'get-started/enterprise/fips',
                'get-started/enterprise/network-policies',
                'get-started/enterprise/parallel-compilation',
                'get-started/enterprise/private-cargo-registry',
            ]
        }
    ]
};

// Guides section: Feldera Basics, then one hub per use case.
const guides = {
    type: 'category',
    label: 'Guides',
    collapsed: false,
    link: {
        type: 'doc',
        id: 'tutorials/index',
    },
    items: [
        {
            type: 'category',
            label: 'Feldera Basics',
            link: {
                type: 'doc',
                id: 'tutorials/basics/index',
            },
            items: [
                'tutorials/basics/part1',
                'tutorials/basics/part2',
                'tutorials/basics/part3',
                'tutorials/basics/part4'
            ]
        },
        // Use cases: one hub page per theme, with its guides and demos.
        {
            type: 'category',
            label: 'Use Cases',
            collapsed: false,
            items: [
                'use_cases/how-to-build',
                {
                    type: 'category',
                    label: 'Agents',
                    link: {
                        type: 'doc',
                        id: 'use_cases/agents'
                    },
                    items: [
                        {
                            type: 'link',
                            label: 'Instantly fresh context',
                            href: '/use_cases/agents#instantly-fresh-context',
                        },
                        {
                            type: 'category',
                            label: 'Agent security',
                            items: [
                                {
                                    type: 'category',
                                    label: 'Fine-Grained Authorization',
                                    link: {
                                        type: 'doc',
                                        id: 'use_cases/fine_grained_authorization/intro'
                                    },
                                    items: [
                                        'use_cases/fine_grained_authorization/static',
                                        'use_cases/fine_grained_authorization/dynamic'
                                    ]
                                },
                            ]
                        },
                    ]
                },
                {
                    type: 'category',
                    label: 'Real-time pipelines',
                    link: {
                        type: 'doc',
                        id: 'use_cases/real-time-pipelines'
                    },
                    items: [
                        {
                            type: 'category',
                            label: 'From Batch to Real-Time',
                            link: {
                                type: 'doc',
                                id: 'use_cases/batch/intro'
                            },
                            items: [
                                'use_cases/batch/part1',
                                'use_cases/batch/part2',
                                'use_cases/batch/part3',
                                'use_cases/batch/part4'
                            ]
                        },
                        {
                            type: 'category',
                            label: 'Real-Time Medallion Architecture',
                            link: {
                                type: 'doc',
                                id: 'use_cases/medallion_architecture/part1'
                            },
                            items: [
                                'use_cases/medallion_architecture/part2',
                                'use_cases/medallion_architecture/part3',
                                'use_cases/medallion_architecture/part4'
                            ]
                        },
                    ]
                },
                {
                    type: 'category',
                    label: 'Fraud detection',
                    link: {
                        type: 'doc',
                        id: 'use_cases/fraud-detection'
                    },
                    items: [
                        {
                            type: 'doc',
                            id: 'use_cases/fraud_detection/fraud_detection',
                            label: 'Real-Time Fraud Features',
                        },
                        {
                            type: 'doc',
                            id: 'use_cases/model_scoring/model_scoring',
                            label: 'Keeping an ML Model in the Loop',
                        },
                    ]
                },
            ]
        },
        {
            type: 'category',
            label: 'More examples',
            items: [
                {
                    type: 'category',
                    label: 'OpenTelemetry Analysis',
                    link: {
                        type: 'doc',
                        id: 'use_cases/otel/intro'
                    },
                    items: [
                        'use_cases/otel/representing_otel_data',
                        'use_cases/otel/preprocessing',
                        'use_cases/otel/insights',
                        'use_cases/otel/grafana'
                    ]
                },
                {
                    type: 'category',
                    label: 'Live Web Applications',
                    link: {
                        type: 'doc',
                        id: 'use_cases/real_time_apps/part1'
                    },
                    items: [
                        'use_cases/real_time_apps/part2',
                        'use_cases/real_time_apps/part3',
                    ]
                },
            ]
        },
    ]
};

// Pipeline interface section
const interface = {
    type: 'category',
    label: 'Feldera Interface',
    collapsed: false,
    link: {
        type: 'doc',
        id: 'interface/index'
    },
    items: [
        'interface/web-console',
        'interface/cli',
        {
            type: 'category',
            label: 'Using the REST API',
            link: {
                type: 'doc',
                id: 'tutorials/rest_api/index'
            },
            items: [
                'tutorials/rest_api/cluster-monitoring'
            ]
        },
        {
            type: 'link',
            label: "Python SDK",
            href: "pathname:///python/",
        },
        {
            type: 'link',
            label: "REST API",
            href: "pathname:///api",
        }
    ]
};

// SQL section
const sql = {
    type: 'category',
    label: 'Feldera SQL',
    link: {
        type: 'doc',
        id: 'sql/index'
    },
    items: [
        'sql/grammar',
        'sql/identifiers',
        'sql/types',
        {
            type: 'category',
            label: 'Operations',
            items: [
                'sql/aggregates',
                'sql/array',
                'sql/binary',
                'sql/boolean',
                'sql/casts',
                'sql/comparisons',
                'sql/datetime',
                'sql/decimal',
                'sql/float',
                'sql/function-index',
                'sql/integer',
                'sql/json',
                'sql/map',
                'sql/operators',
                'sql/string',
                'sql/table',
                'sql/uuid',
                'sql/unsupported-operations'
            ]
        },
        'sql/materialized',
        'sql/recursion',
        'sql/ad-hoc',
        'sql/streaming',
        'sql/system',
        'sql/udf'
    ]
};

// Connectors section
const connectors = {
    type: 'category',
    label: 'Connectors',
    link: {
        type: 'doc',
        id: 'connectors/index'
    },
    items: [
        'connectors/unique_keys',
        'connectors/orchestration',
        'connectors/completion-tokens',
        'connectors/secret-references',
        'connectors/process',
        {
            type: 'category',
            label: 'Input',
            link: {
                type: 'doc',
                id: 'connectors/sources/index',
            },
            items: [
                {
                    type: 'doc',
                    id: 'connectors/sources/http',
                    label: 'HTTP'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/http-get',
                    label: 'HTTP GET (URL)'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/delta',
                    label: 'Delta Lake'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/iceberg',
                    label: 'Apache Iceberg'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/kafka',
                    label: 'Kafka'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/pubsub',
                    label: 'Google Pub/Sub'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/nats',
                    label: 'NATS'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/s2',
                    label: 'S2'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/debezium',
                    label: 'Debezium'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/clickhouse',
                    label: 'ClickHouse (experimental)'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/postgresql',
                    label: 'PostgreSQL'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/postgresql-cdc',
                    label: 'PostgreSQL CDC'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/s3',
                    label: 'AWS S3'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/datagen',
                    label: 'Data Generator'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/file',
                    label: 'File'
                },
                {
                    type: 'doc',
                    id: 'connectors/sources/empty',
                    label: 'Empty'
                }
            ]
        },
        {
            type: 'category',
            label: 'Output',
            link: {
                type: 'doc',
                id: 'connectors/sinks/index',
            },
            items: [
                {
                    type: 'doc',
                    id: 'connectors/sinks/http',
                    label: 'HTTP'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/delta',
                    label: 'Delta Lake'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/kafka',
                    label: 'Kafka'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/confluent-jdbc',
                    label: 'Confluent JDBC Connector'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/redis',
                    label: 'Redis'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/nats',
                    label: 'NATS'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/s2',
                    label: 'S2'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/postgresql',
                    label: 'PostgreSQL'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/clickhouse',
                    label: 'ClickHouse (experimental)'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/dynamodb',
                    label: 'DynamoDB'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/snowflake',
                    label: 'Snowflake'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/file',
                    label: 'File'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/iceberg',
                    label: 'Iceberg'
                },
                {
                    type: 'doc',
                    id: 'connectors/sinks/null',
                    label: 'Null'
                }
            ]
        }
    ]
};

// Formats section
const formats = {
    type: 'category',
    label: 'Formats',
    link: {
        type: 'doc',
        id: 'formats/index'
    },
    items: [
        'formats/json',
        'formats/avro',
        'formats/parquet',
        'formats/csv',
        'formats/raw'
    ]
};

const fault_tolerance = {
    type: 'category',
    label: 'Fault Tolerance & DR',
    items: [
        "pipelines/fault-tolerance-overview",
        "pipelines/fault-tolerance",
        "pipelines/checkpoint-sync",
    ],
}

// Pipelines section
const pipelines = {
    type: 'category',
    label: 'Pipelines',
    collapsed: false,
    link: {
        type: 'doc',
        id: 'pipelines/index'
    },
    items: [
        sql,
        connectors,
        formats,
        fault_tolerance,
        {
            type: 'doc',
            label: "Settings",
            id: "pipelines/configuration",
        },
        {
            type: 'doc',
            label: "Modifying a Pipeline",
            id: "pipelines/modifying",
        },
        "pipelines/transactions",
        "pipelines/latency",
        'tutorials/time-series',
        {
            type: 'doc',
            label: "Sidecar Containers",
            id: "pipelines/sidecar",
        },
        'tutorials/testing',
        {
            type: 'doc',
            label: "Reference: Pipeline Lifecycle",
            id: "pipelines/lifecycle",
        },
    ]
};

// Architecture section
const architecture = {
    type: 'category',
    label: 'Architecture',
    items: [
        'architecture/enterprise',
    ]
}

// Literature section
const literature = {
    type: 'category',
    label: 'Literature',
    items: [
        'literature/papers',
        'literature/videos',
        'literature/blog'
    ]
};

// Operations section
const operations = {
    type: 'category',
    label: 'Feldera Operations',
    items: [
        'operations/guide',
        'operations/memory',
        'operations/metrics',
        'tutorials/monitoring/index',
        'operations/json-logging',
        'operations/visualizing-profiles',
        'operations/required-domains',
        'operations/best_practices/best_practices',
        'operations/blue-green-deployments',
        'operations/telemetry',
        'feature-maturity'
    ]
};

// Changelog
const changelog = {
    type: "doc",
    label: "Changelog",
    id: "changelog",
};

// Combine all sections
const sidebars = {
    docsSidebar: [
        'what-is-feldera',
        architecture,
        installation,
        guides,
        interface,
        pipelines,
        operations,
        literature,
        changelog
    ]
};

module.exports = sidebars;
