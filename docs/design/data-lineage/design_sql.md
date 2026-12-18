# Compile-time data lineage policies with SQL

Status: design proposal. No production code is changed.
Branch: `data-lineage`. Date: 2026-12-18.

## 1. Goal

A pipeline author declares facts about data with tags. A policy author declares requirements about the dataflow with policies. The SQL compiler checks each policy against the data lineage of the program. A violation with severity `ERROR` stops the SQL compilation, so the Rust compilation does not start. The message shows the path of the data.

| Part | Where | Form |
|---|---|---|
| Tags | Program SQL (`program.sql`) | `TAG (...)` clauses |
| Connector facts | Program SQL (`program.sql`) | The current `'connectors'` property of tables and views. The compiler reads the transport, the format and the destination from it and writes them to the lineage. No new syntax and no annotation |
| Policies | New pipeline file `policy.sql` | SQL queries over a lineage catalog. Each result row is one violation |
| Check | SQL compiler | After the lineage analysis, before circuit generation |

### 1.1 Example scenarios

| # | Domain | Requirement |
|---|---|---|
| S1 | Stewardship | Each view that contains data from a `pii` column has an `owner` tag |
| S2 | Privacy | No column of a view with name `public_%` contains a `pii` value, unless the value is aggregated |
| S3 | Classification | A view cannot contain data with a `sensitivity` above its `clearance` |
| S4 | Certified sources | A view with tag `tier = 'gold'` reads only tables with tag `certified` |
| S5 | Traceability (BCBS 239) | Each view column with tag `cde` (critical data element) traces to a table with tag `authoritative` |
| S6 | Tenant isolation | Each output view that reads a `tenant_scoped` table is constrained by the `tenant_key` column of that table |
| S7 | Residency | A view with tag `region = X` reads only tables with `region = X` |
| S8 | Complexity | No view reads more than 8 relations |
| S9 | Secrets | A column with tag `secret` has no effect on an output view, not even through a filter or a join |
| S10 | Approved destinations | A `pii` value reaches an output connector only if the destination of the connector is on an approved list |
| S11 | Residency of sources and sinks | Data with tag `region = X` comes only from input connectors in region X and goes only to output connectors in region X |
| S12 | Encryption in transit | A `confidential` or `restricted` value reaches only output connectors with an encrypted transport |
| S13 | Stewardship of endpoints | Each view with an output connector has an `owner` tag. Each column of a table with an external input connector has a `sensitivity` tag |
| S14 | Approved sources | A view with an output connector depends only on tables whose external input connectors have an approved origin |

### 1.2 A minimal example

```sql
-- program.sql
CREATE TABLE users (
    id    BIGINT NOT NULL PRIMARY KEY,
    email VARCHAR TAG (pii)
);
CREATE VIEW public_emails AS SELECT LOWER(email) AS contact FROM users;   -- violation
CREATE VIEW public_counts AS SELECT COUNT(email) AS n FROM users;         -- accepted
```

```sql
-- policy.sql
CREATE POLICY no_raw_pii_in_public AS
SELECT f.*
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii'
WHERE f.dst_rel LIKE 'public\_%' ESCAPE '\' AND f.state IN ('RAW', 'DERIVED');
```

View `public_emails` gets `users.email` through `LOWER` (state `DERIVED`), so the policy returns a row. View `public_counts` gets only a count (state `AGGREGATED`), so the policy returns no row. Section 2.2 defines the states.

### 1.3 A minimal example with connectors

```sql
-- program.sql
CREATE TABLE users (
    id    BIGINT NOT NULL PRIMARY KEY,
    email VARCHAR TAG (pii)
) WITH ('connectors' = '[{
    "name": "crm",
    "transport": {"name": "postgres_input",
                  "config": {"uri": "${secret:kubernetes:crm/uri}", "query": "SELECT id, email FROM users"}}
}]');

CREATE VIEW contacts WITH ('connectors' = '[{
    "name": "partner",
    "transport": {"name": "kafka_output",
                  "config": {"bootstrap.servers": "broker.partner.example.com:9092", "topic": "contacts"}},
    "format": {"name": "json"}
}]') AS SELECT id, email FROM users;                                      -- violation

CREATE VIEW contact_counts WITH ('connectors' = '[{
    "name": "partner",
    "transport": {"name": "kafka_output",
                  "config": {"bootstrap.servers": "broker.partner.example.com:9092", "topic": "counts"}},
    "format": {"name": "json"}
}]') AS SELECT COUNT(email) AS n FROM users;                              -- accepted
```

```sql
-- policy.sql
CREATE POLICY pii_only_to_internal_hosts AS
SELECT f.*, k.name AS connector
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii'
JOIN lineage.sinks k       ON k.rel = f.dst_rel
WHERE f.state IN ('RAW', 'DERIVED')
  AND NOT EXISTS (SELECT 1 FROM lineage.connector_properties p
                  WHERE p.rel = k.rel AND p.name = k.name AND p.key = 'host'
                    AND p.value IN ('kafka.internal.example.com'));
```

The policy joins the flow (where the data comes from) with the connector (where the data goes). View `contacts` sends the raw `pii` value to host `broker.partner.example.com`, which is not on the list, so the policy returns a row. The connector needs no annotation, because the policy reads the facts that the `'connectors'` property states. The compiler does not resolve the secret reference of connector `crm`. Section 4.3 gives the connector facts. Section 7.3 gives the rules for values that are not known at compile time.

## 2. Concepts

| Term | Definition |
|---|---|
| Relation | A table or a view of the program |
| Tag | A name with an optional string value, attached to a relation or to a column: `pii`, `region = 'eu'`. Tags carry all governance metadata that policies read (classification, owner, retention, region, tier, clearance, purpose) |
| Lineage edge | One hop from a column of a relation to a column, or to the row set, of a view that reads it. The compiler computes the edges from the optimized query plan of each view |
| Edge kind | How the source column contributes. See section 2.1 |
| Flow | A path of one or more edges, across views. The compiler computes all flows |
| Flow state | The summary of one path: `RAW`, `DERIVED`, `AGGREGATED` or `INFLUENCE`. See section 2.2 |
| Lineage catalog | A read-only schema `lineage` of in-memory relations that the compiler fills with the relations, columns, tags, edges, flows and connectors of the program |
| Policy | A named SQL query over the lineage catalog. Each result row is one violation |
| Violation | One result row of a policy. It has a location in the program and, optionally, a source |
| Connector | One element of the `'connectors'` property of a table or a view. It has a name, a transport, an optional format and a transport configuration. A connector on a table is an input connector (a source). A connector on a view is an output connector (a sink) |
| Connector property | One fact that the compiler extracts from the configuration of a connector, from a fixed list of keys: `scheme`, `host`, `bucket`, `path`, `topic`, `table`, `region`, `encrypted`. See section 4.3 |
| Unknown value | A configuration value that is a secret reference (`${secret:...}`) or an environment reference (`${env:...}`). The pipeline resolves it when it starts. The compiler never resolves it |
| Implicit endpoint | A way into or out of the pipeline that the program does not declare: HTTP ingress into a table, HTTP egress from a table or a view, an ad hoc query. See section 7.3 |

### 2.1 Edge kinds: value flow and row influence

The kind codes are the transformation subtypes of the OpenLineage column lineage facet (section 14, source 22). They exist on this branch (`DataLineage.java:72`, `crates/ir/src/lineage.rs`).

| Class | Kind | Meaning | Example |
|---|---|---|---|
| Value flow: the source value goes into the column value | `D:I` | Copied with no change | `SELECT email` |
| | `D:T` | Computed from the source value | `SELECT UPPER(email)` |
| | `D:A` | Aggregate of source values | `SELECT COUNT(email)` |
| Row influence: the source decides which rows the view has | `I:F` | Filter condition | `WHERE email LIKE '%@x.com'` |
| | `I:J` | Join condition | `ON a.user_id = b.id` |
| | `I:G` | Group key | `GROUP BY country` |
| | `I:S` | Sort key | `ORDER BY ts LIMIT 10` |
| | `I:W` | Window partition or order key | `OVER (PARTITION BY id)` |
| Condition: the source decides which value a column gets | `I:C` | `CASE` condition, aggregate `FILTER` | `CASE WHEN vip THEN a ELSE b END` |

A policy about disclosure of values uses value flow. A policy about any dependency (isolation, secrets) also uses row influence.

### 2.2 Flow states

The state of a path is its most protective step.

| State | Definition | Example | What the destination shows |
|---|---|---|---|
| `RAW` | All edges are `D:I` | `SELECT email` | The full value |
| `DERIVED` | Only `D:I` and `D:T`, at least one `D:T` | `SELECT UPPER(email)` | Possibly the full value |
| `AGGREGATED` | Only value edges, at least one `D:A` of a safe aggregate | `SELECT COUNT(email)` | An aggregate of many rows |
| `INFLUENCE` | At least one row edge or `I:C` edge | `WHERE email LIKE '%@x.com'` | Some bits of the value |

| Rule | Statement |
|---|---|
| Along one path | The most protective step wins: `INFLUENCE` > `AGGREGATED` > `DERIVED` > `RAW` |
| Across paths between the same two columns | All states are kept. `CONCAT(ssn, COUNT(ssn))` gives the states `DERIVED` and `AGGREGATED` for `ssn` |
| Safe aggregates in version 1 | `COUNT`, `SUM`, `AVG`, `STDDEV`, not as window functions. All other aggregates (`MIN`, `MAX`, `ARRAY_AGG`, `ARG_MAX`, user-defined aggregates, window aggregates) return or can return a source value, so their `D:A` edge counts as `D:T` for the state |
| Row influence is transitive | If view `a` filters on `ssn` and view `b` reads `a`, then `b` has `INFLUENCE` from `ssn` |
| Cycles | Recursive views give cycles. The closure is a fixpoint on a finite graph and always terminates |

## 3. Annotation syntax

```sql
CREATE TABLE users (
    id      BIGINT NOT NULL PRIMARY KEY,
    email   VARCHAR TAG (pii),
    ssn     VARCHAR TAG (pii, sensitivity = 'restricted'),
    country VARCHAR
) TAG (region = 'eu', certified)
  WITH ('connectors' = '[...]');

CREATE VIEW exported TAG (owner = 'team-export', tier = 'gold') AS SELECT ...;

-- Standalone form, for a relation or column that is declared in a different place.
-- This is the only form for view columns.
TAG exported (clearance = 'internal');
TAG exported.contact (cde);
```

Grammar:

```
tag_clause   := TAG '(' tag_item (',' tag_item)* ')'
tag_item     := identifier [ '=' string_literal ]

column_def   := name type (column_attribute | tag_clause)*
create_table := CREATE TABLE name '(' ... ')' [tag_clause] [WITH '(' ... ')']
create_view  := CREATE [LOCAL | MATERIALIZED] VIEW name ['(' columns ')']
                [tag_clause] [WITH '(' ... ')'] AS query
tag_stmt     := TAG relation ['.' column] '(' tag_item (',' tag_item)* ')'
```

| Rule | Decision |
|---|---|
| Keyword | `TAG` is a non-reserved keyword, so existing columns with the name `tag` stay legal |
| Names | A tag name is an identifier and follows the identifier rules of the program. A tag value is a string and is compared exactly |
| More than one value | A tag can occur more than one time on a relation or a column, with different values (`purpose = 'billing'`, `purpose = 'support'`) |
| Duplicate | The same tag with the same value two times on one relation or column gives a warning |
| Unknown target | A standalone `TAG` for a relation or column that does not exist is an error |
| Tag on a relation | It is a tag of the relation. The helper view `column_tags` also gives it for each column of the relation, with `inherited = TRUE` (section 4.2) |
| No implicit propagation | A tag stays on the relation or column that declares it. Policies read the flows from tagged nodes. The compiler stores no derived tags |
| Output | `dataflow.json` gets the tags of each relation and column, for the web console and external tools |
| Connectors | A connector cannot get a tag. Policies read the connector facts as the program states them (section 4.3). Tags on an external system as an entity (for example "this bucket is staging") are out of scope |

## 4. The lineage catalog

The compiler supplies the facts as relations in the read-only schema `lineage`. The catalog has one origin, which is the lineage data that the compiler also writes to `dataflow.json` (`DataLineage`). The connector relations come from the connector entries of that lineage (section 4.4). The compiler does not read the program a second time for them. Relation and column names have the form that the compiler resolved them to. The schema is a versioned contract.

### 4.1 Relations

| Relation | Columns | Content |
|---|---|---|
| `relations` | `rel`, `kind`, `materialized`, `connectors` | Each table and view. `kind` is `'table'`, `'view'` or `'local_view'`. `connectors` is the number of connectors |
| `columns` | `rel`, `col`, `position`, `type` | Each column |
| `tags` | `rel`, `col`, `tag`, `value` | Each declared tag. `col` is NULL for a tag on the relation. `value` is NULL for a tag with no value |
| `reads` | `rel`, `source` | One row for each relation that the query of `rel` scans |
| `depends` | `rel`, `source` | Transitive closure of `reads` |
| `edges` | `src_rel`, `src_col`, `dst_rel`, `dst_col`, `kind` | One-hop lineage edges. `dst_col` is NULL for row edges |
| `flows` | `src_rel`, `src_col`, `dst_rel`, `dst_col`, `state` | Closure of `edges`. One row for each distinct state between a source column and a destination |
| `connectors` | `rel`, `name`, `position`, `direction`, `transport`, `format`, `external` | Each declared connector. `direction` is `'input'` (on a table) or `'output'` (on a view). `transport` is the transport name as the program writes it, for example `'kafka_output'`. `format` is the format name, or NULL for a transport with a fixed format. `external` is FALSE for the transports that reach no external system: `datagen`, `nexmark`, `clock_input`, `empty_input`, `null_output` |
| `connector_properties` | `rel`, `name`, `key`, `value`, `known` | The connector properties of section 4.3. One row for each value. `known` is FALSE for an unknown value. Then `value` is the text of the reference |
| `connector_labels` | `rel`, `name`, `label` | Each element of the `labels` of a connector. Labels control the start order of connectors together with `start_after`. A policy can read them |

Rules for `flows`:

| Case | Row |
|---|---|
| Value path from column `s` to column `d` | `dst_col = d`, state `RAW`, `DERIVED` or `AGGREGATED` |
| Path with an `I:C` edge that ends in column `d` | `dst_col = d`, state `INFLUENCE` |
| Path that ends in a row edge into relation `r`, or that passes a relation whose row set the source influences | `dst_rel = r`, `dst_col` is NULL, state `INFLUENCE`. The row applies to all columns of `r` |

Only `tags.col`, `tags.value`, `edges.dst_col`, `flows.dst_col` and `connectors.format` can be NULL. All other columns are NOT NULL, so `NOT IN` is safe on them. `connector_properties.value` is never NULL. For an unknown value it is the reference text, with `known = FALSE` (section 7.3).

A connector joins to the lineage through its relation: `connectors.rel = flows.dst_rel` for an output connector, and `connectors.rel = flows.src_rel` for an input connector. All connectors of a view get all columns of the view, so a flow into a view is a flow into each of its output connectors.

### 4.2 Helper views

| View | Columns | Definition |
|---|---|---|
| `lineage.tables` | As `relations` | `kind = 'table'` |
| `lineage.views` | As `relations` | `kind IN ('view', 'local_view')` |
| `lineage.relation_tags` | `rel`, `tag`, `value` | `tags` with `col IS NULL` |
| `lineage.column_tags` | `rel`, `col`, `tag`, `value`, `inherited` | The tags of each column, plus the tags of its relation with `inherited = TRUE` |
| `lineage.value_flows` | As `flows` | `flows` with `state <> 'INFLUENCE'` |
| `lineage.sources` | As `connectors` | `direction = 'input'` |
| `lineage.sinks` | As `connectors` | `direction = 'output'` |

### 4.3 Connector facts

The compiler reads the `'connectors'` JSON of each table and view after it validates the JSON. It adds one connector entry to the lineage for each element (section 4.4), and it extracts the connector properties from the transport configuration. The extraction uses an allow-list. A configuration field is in the catalog only if the table below names it.

| Key | Meaning | Value form |
|---|---|---|
| `scheme` | Scheme of a URI: `s3`, `gs`, `abfss`, `https`, `postgres`, `file` | Lower case |
| `host` | Host name of a server, a broker or an endpoint | Lower case, no port |
| `bucket` | Bucket or container of an object store | As written |
| `path` | Path in a file system or in a bucket. For a database URI, the database name | As written |
| `topic` | Topic, stream or subscription of a message system | As written |
| `table` | Table in the external system | As written |
| `region` | Cloud region | As written |
| `encrypted` | `'true'` if the configuration proves that the transport encrypts the connection, `'false'` if it proves the opposite | `'true'` or `'false'` |

The first mapping covers the transports with the most use. Each other transport gets a mapping later, from its typed configuration class (phase 2).

| Transport | Configuration field | Keys |
|---|---|---|
| `kafka_input`, `kafka_output` | `bootstrap.servers` | `host`, one row for each server |
| | `topic`, and the legacy form `topics` of the input | `topic` |
| | `region` | `region` |
| | `security.protocol` | `encrypted`: `'true'` for `SSL` and `SASL_SSL`, else `'false'`. The default of the field is `PLAINTEXT` |
| `delta_table_input`, `delta_table_output` | `uri` | `scheme`, `bucket`, `path` |
| | `aws_region` | `region` |
| | `aws_allow_http`, `allow_http` | `encrypted`: `'false'` if one of them is `true`. Else `'true'` for an object store scheme |
| `s3_input` | `bucket_name`, `prefix`, `key`, `region` | `bucket`, `path`, `path`, `region` |
| | `endpoint_url` | `scheme`, `host`, and `encrypted` from the scheme. With no `endpoint_url`: `encrypted = 'true'` |
| `postgres_input`, `postgres_cdc_input`, `postgres_output` | `uri` | `scheme`, `host`, `path` |
| | `table` (output), `source_table` (CDC) | `table` |
| `iceberg_input`, `iceberg_output` | `table_name`, `glue.region`, `rest.uri`, `metadata_location` | `table`, `region`, `scheme` and `host`, `scheme` and `bucket` and `path` |
| `url_input` | `path` | `scheme`, `host`, `path`, and `encrypted` from the scheme |
| `file_input`, `file_output` | `path` | `scheme = 'file'`, `path` |
| `dynamodb_output` | `table`, `region`, `endpoint_url` | `table`, `region`, `scheme` and `host` |

Rules of the extraction:

| Rule | Decision |
|---|---|
| Allow-list, not deny-list | A field that the mapping does not name is not in the catalog. Kafka and Delta Lake accept free option keys, so a list of credential fields cannot be complete. Thus the catalog never contains a new or unknown field, and cannot disclose its value |
| URI | The compiler splits a URI and keeps the scheme, the host and the path. It drops the user name, the password, the port, the query and the fragment. The full URI is never in the catalog, because a URI can hold a credential (`postgres://user:password@host/db`) |
| No raw configuration | The catalog, `dataflow.json` and the messages never contain the JSON of a connector or a value that is not a connector property |
| Unknown value | A field whose value is a secret reference or an environment reference gives one row for each key that the field maps to, with `known = FALSE` and the reference text as `value`: `'${secret:kubernetes:crm/uri}'`. The reference is a name and holds no secret. The pipeline shows the same text in its logs. The compiler does not read the secret store or the environment |
| Reference detection | A string value of `transport.config` or `format.config` that starts with `${secret:` or `${env:` and ends with `}`. This is the rule of the pipeline. A reference as a part of a string is not a reference for the pipeline, so it is a literal here too |
| Absent field | No row, because a default of the external system is not a fact. The mapping states two exceptions (`security.protocol`, `endpoint_url`) |
| `encrypted` | Only where the mapping defines it. For a transport with no definition there is no row. A rule that requires `encrypted = 'true'` then reports a violation (section 7.3) |
| Lists | One row for each element |

### 4.4 Connectors in the lineage output

The `lineage` object of `dataflow.json` has the fields `relations`, `columns` and `rows` today. `columns` and `rows` are parallel to `relations`, and an edge refers to a relation and a column by index. The connectors follow the same style, in a new field `connectors` that is parallel to `relations`. The example shows the lineage of the program of section 1.3, with the label `export` added to connector `partner`.

```json
"lineage": {
  "relations": [
    {"name": "users",    "kind": "table", "columns": ["id", "email"], "span": [2, 14, 2, 18], "column_spans": [...]},
    {"name": "contacts", "kind": "view",  "columns": ["id", "email"], "span": [11, 13, 11, 20], "column_spans": [...]}
  ],
  "columns": [...],
  "rows": [...],
  "connectors": [
    [ {"name": "crm", "transport": "postgres_input", "external": true,
       "properties": [["host",   "${secret:kubernetes:crm/uri}", false],
                      ["path",   "${secret:kubernetes:crm/uri}", false],
                      ["scheme", "${secret:kubernetes:crm/uri}", false]],
       "span": [5, 19, 9, 1], "property_spans": [[8, 30, 8, 59], [8, 30, 8, 59], [8, 30, 8, 59]]} ],
    [ {"name": "partner", "transport": "kafka_output", "format": "json", "external": true,
       "labels": ["export"],
       "properties": [["encrypted", "false", true],
                      ["host", "broker.partner.example.com", true],
                      ["topic", "contacts", true]],
       "span": [11, 42, 16, 1], "property_spans": [null, [14, 30, 14, 62], [14, 74, 14, 83]]} ]
  ]
}
```

| Field | Type | Content |
|---|---|---|
| `connectors` | List of lists, parallel to `relations` | Item `i` has the connectors of relation `i`, in the order of the `'connectors'` property. An empty list for a relation with no connector. An older compiler does not write the field. A reader then uses empty lists |
| `name` | String | The `"name"` of the connector, or `unnamed-<index>` |
| `transport` | String | Transport name |
| `format` | String, optional | Format name |
| `external` | Boolean | FALSE for the transports that reach no external system |
| `labels` | List of strings, optional | The `labels` of the connector |
| `properties` | List of `[key, value, known]` | The connector properties of section 4.3, sorted by key and value. A tuple, in the style of an edge `[relation, column, kind]` |
| `span` | `[start line, start column, end line, end column]`, optional | The connector object inside the `'connectors'` string. The same form as the `span` of a relation |
| `property_spans` | List parallel to `properties`, optional | The configuration field that gives each property, or `null`. The same form as `column_spans` |

| Topic | Decision |
|---|---|
| Direction | Not stored. A connector of a relation with `kind = "table"` is an input connector. A connector of a view is an output connector. The catalog computes the column `direction` from the kind |
| Content limit | Only the fields of this table. The lineage holds no other part of the connector configuration, so `dataflow.json` is as safe to read as the catalog (section 4.3) |
| One model | `DataLineage` holds the connector entries next to its relations. `writeJson` writes them, and the lineage catalog reads the same objects. A fact that is not in the lineage output cannot be in the catalog |
| Rust type | `Lineage` in `crates/ir/src/lineage.rs` gets `connectors: Vec<Vec<LineageConnector>>` with a serde default, and a tuple type `LineageProperty(key, value, known)` |
| Web console | The Data Lineage tab reads the same field and shows the connectors of each table and view (section 11) |
| External tools | A tool that reads `dataflow.json` gets the same connector facts as a policy |

Catalog rows from the lineage:

| Catalog | Lineage |
|---|---|
| `connectors (rel, name, position, direction, transport, format, external)` | `relations[i].name`, `connectors[i][j].name`, `j`, the kind of `relations[i]`, `.transport`, `.format`, `.external` |
| `connector_properties (rel, name, key, value, known)` | One row for each item of `connectors[i][j].properties` |
| `connector_labels (rel, name, label)` | One row for each item of `connectors[i][j].labels` |
| `relations.connectors` | The length of `connectors[i]` |

### 4.5 Why the compiler computes the closure

| Reason | Detail |
|---|---|
| Safety | The closure with flow states is the security-critical part. One implementation serves all policies |
| Termination | Policy queries cannot be recursive. Each policy is a plain query over finite relations and always terminates |
| Simplicity | A policy author writes joins and filters, not graph algorithms |

## 5. The policy file

`policy.sql` is a pipeline file next to `udf.rs` and `udf.toml` (API field `policy_sql`). It has its own owner and review. One file can serve many pipelines, because policies refer to tags, kinds and name patterns, not to fixed relation names.

```
policy_file   := (create_policy | create_view) (';' (create_policy | create_view))* [';']
create_policy := CREATE POLICY name [SEVERITY (ERROR | WARNING)] AS query
create_view   := CREATE VIEW name ['(' columns ')'] AS query
```

| Rule | Decision |
|---|---|
| Statements | Only `CREATE POLICY` and `CREATE VIEW`. No tables, connectors, tags or functions. `CREATE POLICY` in `program.sql` is an error |
| Severity | Default `ERROR`: a violation stops the compilation. `WARNING`: the compiler reports the violation and the compilation continues |
| Queries | `SELECT` with joins, subqueries, `GROUP BY`, `HAVING`, set operations, `VALUES`, `LIKE`, `CASE`, casts, string concatenation and standard aggregates. No recursion, no user-defined functions, no functions that depend on time or on random numbers |
| Policy views | Local to the policy file. They read the catalog and the policy views that come before them in the file. They are not part of the pipeline. Policies share logic through policy views |
| Names | Policies and policy views have their own name space. The program cannot read them. A policy sees the program only as rows of the catalog |
| Empty file | No check. The lineage is still written to `dataflow.json` |
| Exceptions | Version 1: plain SQL, for example `AND f.dst_rel NOT IN ('report_audit')`, with a comment that gives the reason |

### 5.1 Output convention

| Result columns | Meaning |
|---|---|
| `rel`, optional `col` | The location of the violation |
| `dst_rel`, `dst_col` | The location, when `rel` is absent. These are the column names of `flows`, so `SELECT f.*` works |
| `connector` | Optional. The name of a connector of the location relation. The location is then the connector, and the message points into the `'connectors'` property |
| `key` | Optional, with `connector`. A connector property key. The message then points at the configuration field that gives this key |
| `src_rel`, optional `src_col` | The source. The compiler adds the flow path from the source to the location |
| `state` | Selects the path that the message shows. If it is absent, the compiler shows the shortest path of the least protective state |
| `message` | Text for the message. If it is absent, the compiler writes a default text |
| Other columns | Shown in the message as `name = value` |

A policy whose query has no location column is an error in `policy.sql`. A result row whose `connector` is not a connector of the location relation is also an error in `policy.sql`.

### 5.2 The literal check

A spelling error in a string literal gives an empty result, and an empty result means "no violation". Thus the compiler checks each string literal that a policy compares (`=`, `<>`, `IN`) with a column that has a fixed value set.

| Policy text | Result |
|---|---|
| `f.state IN ('RAW', 'DERIVED')` | Accepted |
| `f.state = 'RAWX'` | Error at the literal: `'RAWX'` is not a flow state. The states are RAW, DERIVED, AGGREGATED, INFLUENCE |
| `e.kind = 'D:X'`, `r.kind = 'tables'` | Error at the literal, with the list of legal values |
| `k.direction = 'out'`, `p.key = 'hostname'`, `k.transport = 'kafka'` | Error at the literal, with the list of legal values. The directions, the property keys and the transport names are fixed sets. A `LIKE` pattern (`k.transport LIKE 'kafka%'`) is not checked |
| `p.key = 'encrypted' AND p.value = 'yes'` | Error at the literal: the values of `encrypted` are `'true'` and `'false'` |
| `s.tag = 'pi'`, and no relation or column of the program has tag `pi` | Warning. Tags are an open set, and a shared policy file can name tags that one pipeline does not use |
| `f.stat`, `lineage.flowz` | Error: the SQL validator checks names against the catalog schema |

## 6. Reference rules

Policy views that the rules use:

```sql
-- Value flows that start at a pii column.
CREATE VIEW pii_flows AS
SELECT f.*
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii';

-- An ordered scale, lowest first.
CREATE VIEW levels (name, level) AS
VALUES ('public', 0), ('internal', 1), ('confidential', 2), ('restricted', 3);

-- Views that leave the pipeline. A view that is not LOCAL is an output also when it has
-- no connector: HTTP egress can read it (section 7.3).
CREATE VIEW outputs AS
SELECT rel FROM lineage.relations WHERE kind = 'view';

-- Destinations that are approved for restricted data.
CREATE VIEW approved_destinations (key, value) AS
VALUES ('host', 'kafka.internal.example.com'), ('bucket', 'corp-eu-lake');

-- The properties that identify the destination of an output connector.
CREATE VIEW destination_properties AS
SELECT p.*
FROM lineage.connector_properties p
JOIN lineage.sinks k ON k.rel = p.rel AND k.name = p.name
WHERE p.key IN ('host', 'bucket');

-- Output connectors that are not approved: no destination property,
-- or a destination property that is not on the list. An unknown value is not on the list.
CREATE VIEW unapproved_sinks AS
SELECT k.rel, k.name
FROM lineage.sinks k
WHERE k.external
  AND NOT EXISTS (SELECT 1 FROM destination_properties p WHERE p.rel = k.rel AND p.name = k.name)
UNION
SELECT p.rel, p.name
FROM destination_properties p
WHERE NOT EXISTS (SELECT 1 FROM approved_destinations a WHERE a.key = p.key AND a.value = p.value);

-- Origins that are approved as sources of data that leaves the pipeline.
CREATE VIEW approved_sources (transport, key, value) AS
VALUES ('postgres_cdc_input', 'host', 'crm-db.internal.example.com'),
       ('delta_table_input', 'bucket', 'corp-eu-lake');
```

| Rule | Shape | Scenario |
|---|---|---|
| R1 | Metadata completeness, conditional on lineage | S1 |
| R2 | Forbid a value flow, with aggregation as a barrier | S2 |
| R3 | Ordered labels | S3 |
| R4 | Allow-list of sources | S4 |
| R5 | Must depend on (coverage) | S5 |
| R6 | Required row influence | S6 |
| R7 | Attribute consistency along reads | S7 |
| R8 | Quantitative limit | S8 |
| R9 | Forbid any flow | S9 |
| R10 | Structure and layering | Views with name `mart_%` do not read tables directly |
| R11 | Forbid a value flow to a sink, with an allow-list of destinations | S10 |
| R12 | Attribute consistency between data and endpoints | S11 |
| R13 | Forbid a value flow to a sink that lacks a property | S12 |
| R14 | Metadata completeness, conditional on connectors | S13 |
| R15 | Allow-list of source origins, conditional on connectors | S14 |

```sql
-- R1: each view that contains data from a pii column has an owner tag.
CREATE POLICY pii_views_have_owner AS
SELECT DISTINCT dst_rel AS rel, src_rel, src_col
FROM pii_flows
WHERE dst_rel NOT IN (SELECT rel FROM lineage.relation_tags WHERE tag = 'owner');

-- R2: no public_ view column contains a pii value, unless aggregated.
CREATE POLICY no_raw_pii_in_public AS
SELECT f.*
FROM pii_flows f
WHERE f.dst_rel LIKE 'public\_%' ESCAPE '\' AND f.state IN ('RAW', 'DERIVED');

-- R3: no view column contains data with a sensitivity above the clearance of the view.
CREATE POLICY clearance AS
SELECT f.*, s.value AS sensitivity, c.value AS clearance
FROM lineage.value_flows f
JOIN lineage.column_tags s   ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'sensitivity'
JOIN lineage.relation_tags c ON c.rel = f.dst_rel AND c.tag = 'clearance'
JOIN levels sl ON sl.name = s.value
JOIN levels cl ON cl.name = c.value
WHERE f.state IN ('RAW', 'DERIVED') AND sl.level > cl.level;

-- R4: a gold view reads, directly or indirectly, only certified tables.
CREATE POLICY gold_reads_certified AS
SELECT d.rel, d.source AS src_rel
FROM lineage.depends d
JOIN lineage.relation_tags g ON g.rel = d.rel AND g.tag = 'tier' AND g.value = 'gold'
JOIN lineage.tables t        ON t.rel = d.source
WHERE d.source NOT IN (SELECT rel FROM lineage.relation_tags WHERE tag = 'certified');

-- R5: each cde view column traces by value to an authoritative table.
CREATE POLICY cde_traces_to_authoritative AS
SELECT c.rel, c.col
FROM lineage.column_tags c
JOIN lineage.views v ON v.rel = c.rel
WHERE c.tag = 'cde' AND NOT c.inherited
  AND NOT EXISTS (SELECT 1 FROM lineage.value_flows f
                  JOIN lineage.relation_tags a ON a.rel = f.src_rel AND a.tag = 'authoritative'
                  WHERE f.dst_rel = c.rel AND f.dst_col = c.col);

-- R6: an output view that reads a tenant_scoped table is constrained by its tenant_key.
CREATE POLICY tenant_isolation AS
SELECT d.rel, d.source AS src_rel
FROM lineage.depends d
JOIN outputs o               ON o.rel = d.rel
JOIN lineage.relation_tags t ON t.rel = d.source AND t.tag = 'tenant_scoped'
WHERE NOT EXISTS (SELECT 1 FROM lineage.flows f
                  JOIN lineage.column_tags k ON k.rel = f.src_rel AND k.col = f.src_col AND k.tag = 'tenant_key'
                  WHERE f.src_rel = d.source AND f.dst_rel = d.rel
                    AND f.state IN ('RAW', 'INFLUENCE'));

-- R7: a view with a region reads only tables of the same region.
CREATE POLICY same_region AS
SELECT d.rel, d.source AS src_rel, v.value AS view_region
FROM lineage.depends d
JOIN lineage.relation_tags v ON v.rel = d.rel AND v.tag = 'region'
JOIN lineage.tables t        ON t.rel = d.source
WHERE NOT EXISTS (SELECT 1 FROM lineage.relation_tags s
                  WHERE s.rel = d.source AND s.tag = 'region' AND s.value = v.value);

-- R8: no view reads more than 8 relations.
CREATE POLICY max_fan_in SEVERITY WARNING AS
SELECT rel, 'reads ' || CAST(COUNT(*) AS VARCHAR) || ' relations' AS message
FROM lineage.reads GROUP BY rel HAVING COUNT(*) > 8;

-- R9: a secret column has no effect on an output view.
CREATE POLICY secrets_stay_inside AS
SELECT f.*
FROM lineage.flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'secret'
JOIN outputs o             ON o.rel = f.dst_rel;

-- R10: a mart view does not read a table directly.
CREATE POLICY marts_read_views AS
SELECT r.rel, r.source AS src_rel
FROM lineage.reads r
JOIN lineage.tables t ON t.rel = r.source
WHERE r.rel LIKE 'mart\_%' ESCAPE '\';

-- R11: a pii value reaches only output connectors with an approved destination.
CREATE POLICY pii_only_to_approved_sinks AS
SELECT f.*, u.name AS connector
FROM pii_flows f
JOIN unapproved_sinks u ON u.rel = f.dst_rel
WHERE f.state IN ('RAW', 'DERIVED');

-- R12a: a value from a column with a region reaches only output connectors of that region.
CREATE POLICY sink_region AS
SELECT f.*, k.name AS connector, 'region' AS key, s.value AS data_region
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'region'
JOIN lineage.sinks k       ON k.rel = f.dst_rel
WHERE k.external
  AND NOT EXISTS (SELECT 1 FROM lineage.connector_properties p
                  WHERE p.rel = k.rel AND p.name = k.name
                    AND p.key = 'region' AND p.value = s.value);

-- R12b: each external input connector of a table with a region is in that region.
CREATE POLICY source_region AS
SELECT k.rel, k.name AS connector, 'region' AS key, t.value AS table_region
FROM lineage.sources k
JOIN lineage.relation_tags t ON t.rel = k.rel AND t.tag = 'region'
WHERE k.external
  AND NOT EXISTS (SELECT 1 FROM lineage.connector_properties p
                  WHERE p.rel = k.rel AND p.name = k.name
                    AND p.key = 'region' AND p.value = t.value);

-- R13: a confidential or restricted value reaches only output connectors with an encrypted transport.
CREATE POLICY sensitive_sinks_encrypted AS
SELECT f.*, k.name AS connector, 'encrypted' AS key, s.value AS sensitivity
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'sensitivity'
JOIN lineage.sinks k       ON k.rel = f.dst_rel
WHERE s.value IN ('confidential', 'restricted') AND f.state IN ('RAW', 'DERIVED')
  AND k.external
  AND NOT EXISTS (SELECT 1 FROM lineage.connector_properties p
                  WHERE p.rel = k.rel AND p.name = k.name
                    AND p.key = 'encrypted' AND p.value = 'true');

-- R14a: each view with an output connector has an owner tag.
CREATE POLICY sinks_have_owner AS
SELECT k.rel, k.name AS connector
FROM lineage.sinks k
WHERE k.rel NOT IN (SELECT rel FROM lineage.relation_tags WHERE tag = 'owner');

-- R14b: each column of a table with an external input connector has a sensitivity tag.
CREATE POLICY external_inputs_classified AS
SELECT DISTINCT c.rel, c.col
FROM lineage.columns c
JOIN lineage.sources k ON k.rel = c.rel
WHERE k.external
  AND NOT EXISTS (SELECT 1 FROM lineage.column_tags t
                  WHERE t.rel = c.rel AND t.col = c.col AND t.tag = 'sensitivity');

-- R15: a view with an output connector depends only on tables whose
-- external input connectors have an approved origin.
CREATE POLICY sinks_read_approved_sources AS
SELECT DISTINCT d.rel, d.source AS src_rel, s.name AS source_connector, s.transport AS source_transport
FROM lineage.depends d
JOIN lineage.sources s ON s.rel = d.source
WHERE s.external
  AND d.rel IN (SELECT rel FROM lineage.sinks)
  AND NOT EXISTS (SELECT 1 FROM lineage.connector_properties p
                  JOIN approved_sources a ON a.key = p.key AND a.value = p.value
                  WHERE p.rel = s.rel AND p.name = s.name AND a.transport = s.transport);
```

How the connector rules handle each case of a connector property:

| Case | Example | `unapproved_sinks` (R11) | `NOT EXISTS` with a required value (R12, R13, R15) |
|---|---|---|---|
| Known value that is accepted | `host = 'kafka.internal.example.com'` | No row | No violation |
| Known value that is not accepted | `host = 'broker.partner.example.com'` | Row | Violation |
| Unknown value | `host = '${secret:kubernetes:kafka/brokers}'`, `known = FALSE` | Row: the reference text is not on the list | Violation: the reference text is not the required value |
| No property | `file_output` has no `host` and no `bucket` | Row from the first branch | Violation |

A rule that compares a property with a forbidden value (`p.value = 'us-east-1'` is a violation) misses the cases "unknown" and "no property". Write a connector rule as "the connector has a property with an accepted value, or it is a violation". The accepted values are in the policy, as a `VALUES` list or as a comparison with a tag of the data.

Rule shapes that need a later phase:

| Shape | Example | Needs |
|---|---|---|
| Required transformation by a function | A `pan` column reaches an output only through `SHA256` | A `functions` column on `edges` and `flows` (phase 2) |
| Change rules | A column of a `contract` view is not removed | A schema `prev` with the catalog of the previous program version (phase 3) |
| Minimum group size | An aggregate over at least 10 rows | Run-time data. A static pattern check is possible in phase 3 |
| Credentials only by reference | No connector has a credential as a literal in the program | A column `inline_credentials` on `connectors`. It needs the list of credential fields of each transport in the compiler (phase 2) |
| Match across pipelines | The sink of pipeline A is the source of pipeline B, so the tags of A apply in B | One catalog for many pipelines (phase 4) |

## 7. Semantics and guarantees

### 7.1 Direction of the approximation

The lineage over-approximates: it can report a dependency that does not exist at run time, and after the fixes of section 12 it does not omit one that the optimized plan has.

| Policy form | Example | Effect of the over-approximation | Class |
|---|---|---|---|
| Forbid: a row of `flows`, `depends` or `reads` is a violation | R1, R2, R3, R4, R7, R9, R10 | Possible false violations. No missed violations | Sound |
| Require: the absence of a row (`NOT EXISTS`) is a violation | R5, R6 | A dependency that is only approximate can satisfy the rule | Best-effort |
| Count | R8 | Counts scans of the optimized plan | Exact for the plan |
| Forbid a flow to a connector that lacks an accepted property | R11, R12a, R13 | Possible false violations, also for an unknown value. No missed violations for declared connectors | Sound for declared connectors |
| Facts of declared connectors only | R12b, R14, R15 | None. The rule reads the declared configuration, relation tags and `depends` | Exact for the declaration, with the over-approximation of `depends` for R15 |

### 7.2 Behavior by topic

| Topic | Behavior | Class |
|---|---|---|
| Unknown plan node | Each output column depends on all input columns with `D:T` (`DataLineage.java:409`) | Sound for forbid rules |
| Scalar UDF (SQL or Rust) | `D:T` from all arguments. The body is not analyzed. A Rust UDF is trusted to be a function of its arguments | Sound for flows through arguments |
| User-defined aggregate | Not a safe aggregate: counts as `D:T` | Sound |
| `DISTINCT` | Keys are `D:I` plus `I:G`. Not an aggregation barrier | Sound |
| `UNION`, `INTERSECT`, `EXCEPT` | The inputs that supply the values give value edges. The other inputs give `I:F` edges | Sound |
| Recursive views | The closure handles the cycle | Sound |
| Structs, arrays, maps, `VARIANT` | A tag covers the whole column | Sound, coarse |
| Optimized plan | A dependency that the optimizer removes (`WHERE ssn = ssn`) is not reported | Sound for the program that runs |
| Aggregation as a barrier | Syntactic. `SUM(salary) GROUP BY employee_id` is the raw value. The check cannot know group sizes | Best-effort |
| `INFLUENCE` | Proves that a column is used in a filter, join or key. Does not prove that the predicate is correct | Best-effort for require rules |
| `LATENESS` and `emit_final` | A lateness column decides which rows are dropped. The lineage has no edge for it | Known gap, low risk |
| Ad hoc queries | Queries on materialized relations at run time are not seen. The view `outputs` of section 6 contains each view that is not `LOCAL`, so it covers them. A materialized table is readable too (section 7.3) | Policy decision |
| Flows between pipelines | The lineage stops at the pipeline boundary. Tags do not travel through connectors. A policy sees the declared endpoint of each connector, not the system behind it | Out of scope |
| Side channels, inference, differencing on incremental output | Not analyzed | Out of scope |
| Untagged data | The check is only as complete as the tags | By design |

### 7.3 Connectors: declared facts and run-time facts

All connectors with a transport configuration are in the program. A table or a view gets a Kafka, Delta Lake, Postgres or other connector only through the `'connectors'` property. The deployment configuration takes its inputs and outputs only from the compiled program (`generate_pipeline_config`, `crates/pipeline-manager/src/db/types/program.rs:999`), and the API has no call that adds such a connector. A change of a connector is a change of `program_code`, so the SQL compilation and the policy check run again before the change can run.

| Topic | Behavior | Class |
|---|---|---|
| Declared connector: transport, format, connector properties | In the catalog. The value is the text of the program | Static |
| Secret reference, environment reference | Unknown value: `known = FALSE`, `value` is the reference text. The compiler does not resolve it | Unknown at compile time |
| Rule result on an unknown value | A violation (fail closed), with the reference rules of section 6. See the decision below | Sound |
| Property that the mapping does not have for a transport | No row. A require rule reports a violation | Sound, possible false violations |
| HTTP ingress | A client can push rows into each table of a running pipeline. It is not a declared connector and it is not in `connectors` | Implicit endpoint, not in the catalog |
| HTTP egress | A client can subscribe to the changes of a table or of a view that is not `LOCAL`, also when the relation has no connector. The transport is always HTTP to the API client. The request cannot select a different transport | Implicit endpoint. The view `outputs` of section 6 covers the views |
| Ad hoc queries | A client can query each materialized table and view | Implicit endpoint |
| Access to implicit endpoints | Controlled by the API authorization, not by the program. A policy can only forbid the flow into each view that is not `LOCAL` (rule R9) | Policy decision |
| `paused`, start and pause through the API | The run state of a connector changes at run time. `paused` is not in the catalog. A paused output connector is a sink | By design |
| `labels`, `start_after` | Static start order. In `connector_labels`. No effect on flows | Static |
| A fact that the configuration does not state | For example the region of a Kafka cluster with no `region` field. No row, so a require rule reports a violation. The policy owner can accept the destination by host or bucket in a `VALUES` list of the policy. Tags on a connector or on an external system are out of scope | Out of scope |
| What the external system does | The region where a bucket is, the TLS setting of a server, the access rights of a topic, a redirect of an endpoint: not in the program | Run time (not static) |
| `encrypted` | Derived from the declared configuration. `'true'` means the configuration requests encryption. It does not prove the certificate checks of the server | Best-effort |
| Two readers of the JSON | The compiler extracts the properties. The pipeline reads the same JSON with its own types. A field alias that only one of them knows gives an absent property, and thus a violation in a require rule. A test compares the two (section 10) | Sound for require rules |
| Preprocessor, postprocessor | Rust code of the user that changes records between the connector and the relation. The lineage does not see it. It is trusted as a Rust UDF is | Known gap |

Decision: an unknown value fails closed.

| Reason | Detail |
|---|---|
| Purpose of the policy check | A policy check that accepts a destination it cannot see gives no assurance. The author of a pipeline could hide each destination behind a reference |
| Low cost of the fix | Hosts, regions, buckets and topics are not secrets. The author writes them as literals and keeps only the credential in a reference. The Feldera documentation gives the same advice: keep values such as a broker address out of secrets |
| Explicit acceptance | A policy owner can accept a reference by name: `('host', '${env:KAFKA_BROKERS}')` in `approved_destinations`. The decision is then visible in `policy.sql` |
| Warnings for unknown values | A policy owner can report unknown values as warnings. A separate policy with `SEVERITY WARNING` selects `NOT p.known`, and the error policy adds `AND p.known`. This is not the default |
| No NULL for an unknown value | With a NULL, `value NOT IN (...)` and `value <> x` are not TRUE. The policy would return no row, and the violation would be lost with no message. Thus `value` is NOT NULL and holds the reference text |

## 8. Compiler and pipeline-manager flow

```
 pipeline: program_code                      policy_sql (new field)
              |                                   |
              v                                   v
 pipeline-manager writes  program.sql         policy.sql
              |                                   |
              v                                   v
 +------- SQL compiler (Java):  sql-to-dbsp program.sql --policy policy.sql -------+
 | Parser              program: TAG clauses.  policy: CREATE POLICY, CREATE VIEW   |
 |      v                                                                          |
 | SqlToRelCompiler    tables, views, tags; optimized plan of each view;           |
 |      |              validation of the 'connectors' JSON                         |
 |      v                                                                          |
 | DataLineage         one-hop edges with kind sets, reads;                        |
 |      |              connector entries of each relation: transport, format,      |
 |      |              labels, properties (allow-list), unknown values, spans      |
 |      v                                                                          |
 | LineageCatalog      reads only DataLineage. Closure: depends, flows with        |
 |      |              states and witness paths; in-memory relations lineage.*,    |
 |      |              connector relations, helper views                           |
 |      v                                                                          |
 | PolicyCompiler      validate each query against the lineage schema;             |
 |      |              output convention check; literal check                      |
 |      v                                                                          |
 | PolicyEvaluator     run each query; each row is a violation                     |
 |      v                                                                          |
 | PolicyReporter      row -> source span in program.sql; path from the witness    |
 |      v                                                                          |
 | ======== POLICY CHECK: a violation with severity ERROR stops here ========      |
 |      v                                                                          |
 | Circuit generation, Rust code, dataflow.json (lineage: tags, connectors)       |
 +---------------------------------------------------------------------------------+
        |                                             |
   errors: exit code != 0                        no errors: exit code 0
        v                                             v
 program status sql_error                    program status sql_compiled
 messages in sql_compilation                 warnings in sql_compilation
 Rust compilation does not start                      v
                                             compiling_rust -> success
```

| Topic | Decision |
|---|---|
| Policy check | It runs in `DBSPCompiler.compileInput()`, after all program statements. `CompilerMain.run()` returns on `hasErrors()` before `getFinalCircuit`. The pipeline-manager sees a failed SQL compilation and sets `sql_error`, as for any SQL error. No new program status |
| Gen-2 runtime | It has no Rust compilation. The same policy check stops the program before `sql_compiled` |
| Lineage without `--dataflow` | The compiler computes the lineage when `--policy` is present, so the standalone compiler checks policies too |
| Evaluation | The Feldera front end parses the policy query and validates it against the `lineage` schema. Calcite's built-in executor runs it over in-memory tables. `calcite-core`, `calcite-linq4j` and `janino` are dependencies of the compiler today |
| Functions | Policy queries use the functions of that executor. The documentation lists the supported subset |
| Determinism | Violations are sorted by policy, location and source. The same program and policy give the same messages |
| Program version | A change of `policy_sql` increments the program version and starts a new SQL compilation, as a change of `udf_toml` does |
| Cost | The cost of the closure is linear in the number of edges times the number of states (4). The check adds no Rust compilation |
| Connector change | A change of only a connector changes `program_code`. The SQL compilation and the policy check run again. The compiler removes the connectors from the schema that it writes into the Rust code (`stripConnectors`), so the Rust code does not change |
| Order of connector checks | The compiler validates the JSON and warns about unknown fields. The pipeline-manager then converts the JSON to typed connectors (`generate_program_info`) and reports an error for a transport that does not exist or that has the wrong direction. Thus the policy check runs before this conversion, and the pipeline-manager can still refuse JSON that the policy check accepted. Both failures give `sql_error` |
| Secrets | The compiler has no access to the secret store or to the environment of the pipeline. The policy check needs none |

## 9. Error reporting

A violation gives one message at the location, one continuation message for each step of the path from the source, and one continuation message at the declaration of the policy. Each step uses the source spans that the lineage stores (`span`, `column_spans` in `crates/ir/src/lineage.rs`).

```
program.sql:21:8: error: Lineage policy violation: policy 'no_raw_pii_in_public':
column 'public_orders.contact' contains 'users.email' (state = DERIVED)
   21 |        LOWER(c.email) AS contact
      |        ^^^^^^^^^^^^^^^^^^^^^^^^^
program.sql:4:5: step 1 of 3: 'users.email' has tag 'pii'
    4 |     email VARCHAR TAG (pii),
      |     ^^^^^
program.sql:12:49: step 2 of 3: 'customers_clean.email' copies 'users.email' (D:I)
   12 | CREATE LOCAL VIEW customers_clean AS SELECT id, email FROM users ...
      |                                                 ^^^^^
program.sql:21:8: step 3 of 3: 'public_orders.contact' is computed from 'customers_clean.email' (D:T)
policy.sql:12:1: the policy is declared here
```

| Topic | Decision |
|---|---|
| File | A violation is reported in `program.sql`. An error in a policy query is reported in `policy.sql`. Each JSON message gets a `file` field |
| Error type | `Lineage policy violation` (field `error_type`) |
| One message for each | (policy, location, source). At most 10 messages for each policy, then one line with the number of the other violations |
| Path | The shortest path of the reported state. Other sources of the same location are separate violations |
| Column with no span | `SELECT *` gives no column span. The message uses the span of the relation name |
| Row with no source | No path. The message is at the location, with a continuation at the policy |
| Severity `WARNING` | Uses the `warning` flag. The compilation continues |
| Machine output | The `-je` JSON messages. Later: `violations` in `dataflow.json`, and a SARIF export |
| Connector location | The compiler reports a row with `connector` at the connector object inside the `'connectors'` string. With `key`, it reports the row at the configuration field that gives the key. The compiler computes this position today for its connector warnings. It converts a JSON pointer (`/0/transport/config/topic`) to a source position (`Utilities.jsonPointerLocation`, `SqlToRelCompiler.elementPositionRange`) |
| Connector with no position | If the pointer gives no position, the message uses the span of the `'connectors'` value, then the span of the relation name |
| No configuration text in a message | A message for a connector shows the names (relation, connector, transport, key) and the property value from the catalog. It does not show the source line, because one line of a `'connectors'` string can hold a credential. The message gives the position and no caret line |
| Unknown value | The message says that the value is a reference and is not known at compile time, and it shows the reference text |

```
program.sql:14:19: error: Lineage policy violation: policy 'sink_region':
connector 'contacts.partner' (kafka_output) receives 'users.email' (state = RAW, data_region = eu);
property 'region' is '${env:KAFKA_REGION}', a reference that is not known at compile time
program.sql:4:5: step 1 of 2: 'users.email' has tag 'region' = 'eu'
    4 |     email VARCHAR TAG (pii, region = 'eu'),
      |     ^^^^^
program.sql:18:19: step 2 of 2: 'contacts.email' copies 'users.email' (D:I)
policy.sql:31:1: the policy is declared here
```

## 10. Policy tests

Tests are optional. A test compiles a small SQL program with `TAG` clauses (the fixture) together with the policy file.

| Form | How | Phase |
|---|---|---|
| Golden file | `sql-to-dbsp fixture.sql --policy policy.sql --noRust -je` writes the violations as JSON. The test compares them with an expected file | 1 |
| `EXPECT` statements | The fixture has statements `EXPECT [NO] VIOLATION policy AT rel[.col]`, accepted only with a test option of the compiler. The compiler reports each expectation that does not hold | 2 |

```sql
-- pii.test.sql
CREATE TABLE users (id BIGINT, email VARCHAR TAG (pii));

CREATE VIEW public_emails AS SELECT email FROM users;
CREATE VIEW public_counts AS SELECT COUNT(email) AS n FROM users;
CREATE VIEW public_mixed  AS
    SELECT CONCAT(email, CAST(COUNT(email) AS VARCHAR)) AS x FROM users GROUP BY email;

EXPECT VIOLATION    no_raw_pii_in_public AT public_emails.email;
EXPECT NO VIOLATION no_raw_pii_in_public AT public_counts;
EXPECT VIOLATION    no_raw_pii_in_public AT public_mixed.x;
```

The fixture is real SQL. Thus the test runs the lineage analysis of the compiler and covers the policy and the lineage together. View `public_mixed` is the fixture for gap G1 (section 12).

Tests with connectors:

| Topic | Decision |
|---|---|
| Fixture | The fixture declares connectors with the normal `'connectors'` property. The compiler opens no connection, so a fixture needs no external system |
| `EXPECT` form | `EXPECT [NO] VIOLATION policy AT rel CONNECTOR name` |
| Unknown values | A fixture uses `${secret:...}` and `${env:...}` references as text. The compiler does not resolve them, so the test needs no secret store |
| Cases of a connector rule | The fixture of each connector rule has four connectors: a known accepted value, a known value that is not accepted, a reference, and no property. These are the cases of the table in section 6 |
| Extraction tests (compiler) | A table test for each transport: connector JSON in, connector properties out |
| Redaction test (compiler) | A fixture with a literal credential in each credential field and in the user part of each URI. The test fails if one of these strings is in the catalog, in `dataflow.json` or in a message |
| Agreement test | For each transport, the keys that the compiler reads are fields of the Rust configuration type of the transport (`crates/feldera-types/src/transport/`). The test fails when a change renames a field in only one place |

```sql
-- sinks.test.sql
CREATE TABLE users (id BIGINT, email VARCHAR TAG (pii));

CREATE VIEW to_internal WITH ('connectors' = '[{"name": "k", "transport": {"name": "kafka_output",
    "config": {"bootstrap.servers": "kafka.internal.example.com:9092", "topic": "a"}}, "format": {"name": "json"}}]')
AS SELECT email FROM users;
CREATE VIEW to_reference WITH ('connectors' = '[{"name": "k", "transport": {"name": "kafka_output",
    "config": {"bootstrap.servers": "${secret:kubernetes:kafka/brokers}", "topic": "a"}}, "format": {"name": "json"}}]')
AS SELECT email FROM users;

EXPECT NO VIOLATION pii_only_to_approved_sinks AT to_internal CONNECTOR k;
EXPECT VIOLATION    pii_only_to_approved_sinks AT to_reference CONNECTOR k;
```

## 11. API, clients and web console

| Component | Change |
|---|---|
| Pipeline API | New string field `policy_sql`, default empty, in the create, replace and patch bodies and in the pipeline object |
| Database | New column `policy_sql` for the active program and for the staged program |
| `SqlCompilerMessage` | Optional field `file` (`program.sql` or `policy.sql`) |
| `fda` | Argument `--policy <file>`, as for `udf_toml` |
| Python SDK | Parameter `policy_sql` of `PipelineBuilder` |
| Web console: editor | New tab `policy.sql`. A message opens the file that its `file` field names |
| Web console: Data Lineage tab | Tags on relation and column nodes. The connectors of each table and view, from the field `connectors` of the lineage: name, transport, format and connector properties on the relation node. The node shows an unknown value as its reference text. A click on a connector opens its span in the editor, as for a relation name. A click on a violation highlights its path and its connector |
| `dataflow.json` | `lineage` gets tags, `reads` and the field `connectors` of section 4.4. It gets no other part of the connector configuration. Later: policies and violations |
| OpenAPI | The `Lineage` schema gets `LineageConnector` and `LineageProperty` (`crates/ir/src/lineage.rs`, `openapi.json`) |

## 12. Prerequisites and phases

The lineage on this branch has gaps. A diagram can accept them, but a security check cannot. The last column gives the phase that closes each gap.

| # | Gap on this branch | Evidence | Effect on a policy | Fix | Phase |
|---|---|---|---|---|---|
| G1 | Parallel paths merge to one kind | `Sources.add`, `DataLineage.java:107`. `CONCAT(ssn, COUNT(ssn))` gives only `D:A` | Raw PII passes "unless aggregated" | Keep the set of kinds for each (source, destination) pair | 0 |
| G2 | A view that reads no column of a relation has no edge to it | `aggregate`, line 469: `COUNT(*)` has no arguments | `reads`, `depends` and row influence are incomplete | Record each `TableScan` as a read (`scan`, line 421) | 0 |
| G3 | The aggregate function is not recorded | An edge is `(relation, column, kind)` | `MIN`, `MAX`, `ARRAY_AGG` count as aggregated | Mark the `D:A` edge of a safe aggregate (phase 1). Record function names (phase 2) | 1, 2 |
| G4 | Window aggregates are `D:A` | `windowCallKind`, line 641 | `SUM(x) OVER (PARTITION BY pk)` is the raw value | Window aggregates are not safe aggregates | 1 |
| G5 | Scalar functions are not recorded | All calls compose to `D:T` | "Only through `SHA256`" cannot be checked | Record the functions that are on each expression path | 2 |
| G6 | The lineage runs only with `--dataflow` | `DBSPCompiler.getDataflow`, line 203 | The standalone compiler does not check | Compute the lineage when a policy file is present | 0 |
| G7 | The lineage has no connectors | `Relation`, `DataLineage.java:132`: name, kind, columns, spans | No rule about a source or a sink. The web console cannot show connectors in the lineage | Add the connector entries of section 4.4 to the lineage output. The catalog reads them from there | 1 |
| G8 | The compiler does not know the transport names of the pipeline | `ConnectorValidator.java:255`, `:273`, `:319` accept `clock`, `empty`, `null`. The pipeline names are `clock_input`, `empty_input`, `null_output` (`TransportConfig`, `crates/feldera-types/src/config.rs:4425`). `nats_output` is not in the compiler | The fixed value set of `connectors.transport` and the column `external` are wrong for these transports | Use the pipeline names in the compiler. The agreement test of section 10 keeps them equal | 1 |
| G9 | The compiler does not detect secret and environment references | No occurrence of `${secret:` in the compiler sources. The pipeline has the rule (`MaybeSecretRef::new`, `crates/feldera-types/src/secret_ref.rs:209`) | An unknown value would look like a literal host or region | The same detection rule in the extraction | 1 |
| G10 | The compiler has no list of credential fields | The list is in Rust only (`SensitiveValues`, `crates/feldera-types/src/sensitive.rs:16`) | None for version 1: the allow-list of section 4.3 needs no such list. Needed for `inline_credentials` | A list for each typed configuration class | 2 |

| Phase | Scope |
|---|---|
| 0 Base | G1, G2, G6, each with a test that fails first. A spike: run R1, R2 and R8 through Calcite's executor inside the compiler jar and measure a program with 500 views |
| 1 Version 1 | `TAG` clauses and statement. Connector facts in the lineage output (G7, G8, G9) for the transports of section 4.3, and the catalog relations `connectors`, `connector_properties`, `connector_labels` from them, with the extraction, redaction and agreement tests. Connectors in the Data Lineage tab. Connector locations in messages. Safe aggregate mark (G3, G4). Lineage catalog and helper views. Field `policy_sql`, option `--policy`, messages with a file name. `CREATE POLICY` and `CREATE VIEW`. Output convention. Literal check. Violation report with path. Golden-file tests. Tags in `dataflow.json` and in the Data Lineage tab. Editor tab |
| 2 Functions and governance | Connector properties for the other transports. `inline_credentials` (G10). G5 and function names, with the column `functions` on `edges` and `flows`. `CREATE TAG` with allowed and ordered values, and catalog relation `tag_values`. `EXPECT` statements. Exceptions with a reason. A tenant-level policy set with the same file format. Path highlight in the web console |
| 3 Versions and thresholds | Schema `prev`. Group key restriction and minimum group size pattern. SARIF and OpenLineage export |
| 4 Across pipelines | Match the output connector of one pipeline with the input connector of another by their connector properties, so that the tags of the data travel between pipelines. One lineage catalog for many pipelines |

## 13. Code entry points

Compiler (`sql-to-dbsp-compiler/SQL-compiler/src/main/`, Java paths under `java/org/dbsp/sqlCompiler/`):

| Step | File | Change |
|---|---|---|
| Option | `compiler/CompilerOptions.java:194` (near `--dataflow`) | New `--policy <file>` |
| Read the file | `CompilerMain.java:171` (after `setEntireInput`) | Read the policy file as a second source |
| Two sources | `compiler/errors/SourceFileContents.java:182`, `compiler/errors/CompilerMessages.java:166` | Keep the text of both files. A message knows its file. JSON gets `file` |
| Keywords | `codegen/config.fmpp:402` (`nonReservedKeywordsToAdd`) | `TAG`, `POLICY`, `SEVERITY` |
| Grammar | `codegen/includes/ddl.ftl` | `ColumnAttribute` (77), `SqlCreateExtendedTable` (301), `SqlCreateView` (372): `TAG (...)`. New statements `TAG rel[.col] (...)` and `CREATE POLICY`. `LatenessStatement` (104) is the model |
| Connector validation | `frontend/calciteCompiler/SqlToRelCompiler.java:2290` (`validateConnectorsProperty`), called for views at `:2251` and for tables at `:2479` | No change to the validation. It shows how to parse the JSON of a relation with the source position of the string |
| Connector facts | New `frontend/connectors/ConnectorFacts.java`, next to `ConnectorValidator.java` (`validateTransportConfig`, 188) and the typed classes in `frontend/connectors/config/` | The mapping of section 4.3, one method for each typed class. Reference detection. URI split. Transport names (G8). `DataLineage` calls it for each relation |
| Connector spans | `util/Utilities.java:311` (`jsonPointerLocation`), `SqlToRelCompiler.java:2277` (`elementPositionRange`) | Reuse for the span of a connector and of a configuration field |
| Registration | `compiler/DBSPCompiler.java:836` | Collect tags next to `declaredRelations`. Collect policies from the policy source |
| Lineage | `compiler/frontend/calciteCompiler/DataLineage.java` | G1 (107), G2 (421), safe aggregate mark (469, 492, 641). Split the computation from `writeJson` (244). Connector entries in `Relation` (132), filled in the constructor (141) from the properties of each statement, written by `writeJson` as the field `connectors` |
| Catalog | New `LineageCatalog.java` | Closure with states and witness paths. Tables for the executor (`frontend/statements/CalciteTableDescription.java` shows `ScannableTable` in use) |
| Literal check | New visitor. Model: `WarnFloatingPointEquality`, run at `SqlToRelCompiler.java:2236` | Literals compared with `state` and `kind`. Warning for unknown tags |
| Evaluation, report | New `PolicyEvaluator.java`, `PolicyReporter.java` | Execution, output convention, messages |
| Call site | `DBSPCompiler.compileInput()` (992) | Run the policy pass. `CompilerMain.run()` (182) stops on `hasErrors()` |
| JSON | `DataLineage.writeJson`, `crates/ir/src/lineage.rs:14` (`Lineage`) | Tags, `reads`. Field `connectors` with the types `LineageConnector` and `LineageProperty`. The round-trip test of that file covers them |
| Tests | `src/test/.../compiler/sql/MetadataTests.java`, new `LineagePolicyTests.java`, new `ConnectorFactsTests.java` | Lineage fixes. One fixture test for each reference rule, and the G1 fixture (`public_mixed`, section 10). The extraction, redaction and agreement tests of section 10 |

Pipeline-manager and clients (the new field follows `udf_toml` in each place):

| Step | File | Change |
|---|---|---|
| Pipeline types | `crates/pipeline-manager/src/db/types/pipeline.rs:277`, `:352`, `:466` (`StagedProgram`) | Field `policy_sql`. The version comment at `:357` lists it |
| Database | `crates/pipeline-manager/migrations/` (latest `V38__staged_program.sql`) | New migration |
| API | `crates/pipeline-manager/src/api/endpoints/pipeline_management.rs:114`, `:169`, `:225`, `:355`, `:419`, and `openapi.json` | Field in the bodies and results |
| Compiler call | `crates/pipeline-manager/src/compiler/sql_compiler.rs:743` (writes `program.sql`), `:794` (arguments) | Write `policy.sql`. Add `--policy` when the field is not empty |
| Messages | `crates/pipeline-manager/src/db/types/program.rs:106` | Optional `file` |
| Connector conversion | `crates/pipeline-manager/src/db/types/program.rs:858` (`generate_program_info`), called at `compiler/sql_compiler.rs:1026` | No change. It runs after the compiler, thus after the policy check (section 8) |
| CLI | `crates/fda/src/cli.rs:638` | `--policy` |
| Python SDK | `python/feldera/pipeline_builder.py:35` | `policy_sql` |
| Web console | `js-packages/web-console/src/lib/services/pipelineManager.ts`, `.../components/layout/pipelines/PipelineCodePanel.svelte`, `.../functions/lineage/types.ts`, `.../functions/lineage/graph.ts`, `.../functions/lineage/reach.ts`, `.../functions/lineage/nodeSize.ts`, `.../components/lineage/RelationNode.svelte` | Editor tab, messages by file, tags, violation path. Connectors of a relation node, from the field `connectors` of the lineage |

## 14. Compared with existing policy engines

In summary, this design gives a more expressive policy rule engine than competitor's solutions: a rule can use column lineage, the kind of each flow, tags and connector facts, and the rules are checked at compile time, before the program runs. It does not yet cover run-time properties or row-based properties.

### Benefits of this design

| Benefit | Detail |
|---|---|
| A check before deployment | A program that breaks a rule is never compiled to Rust and never runs. No data moves. The systems in the table below that enforce data policies act at query time or after the data moved |
| A policy over column lineage with flow kinds | The research for this design found no existing product that checks a policy over column lineage before the program runs and that separates a value that is copied or computed from a value that only decides rows. Only research and in-house systems (LEGALEASE, PrivGuard, Meta Policy Zones [21]) check flows in this way. Tag propagation in the products below treats `COUNT(email)`, `WHERE email = ...` and `SELECT email` the same, or does not follow them |
| The whole program | A policy sees all views and all paths between them. The query-time systems see one query |
| Aggregation is not a taint | A tag propagation system can mark `COUNT(email)` as PII. The flow state `AGGREGATED` lets a policy accept it |
| Connector facts | A rule can combine the column lineage with the connectors of the program: transport, host, bucket, region and encryption. Thus it can check where tagged data comes from and goes to before the program runs. The facts are those that the program declares. A value that the program does not state, such as a secret reference, is unknown, and a rule can reject it |
| One mechanism for many rule shapes | Completeness, allow-lists, layering, limits, flow rules and connector rules use one mechanism, not one product feature for each |
| Evidence | Each message shows the flow path with source positions, as static analysis tools do |
| No new language | Policies are SQL, the language of the program. The pattern (rules as SQL over graph tables, each row a violation) is in use in dbt-project-evaluator [14] |
| Open facts | The same facts are in `dataflow.json`, so an external engine such as OPA [17] can read them |

### Existing systems

| System | What it does with tags and lineage | When it acts | Value flow separate from row influence | Scope of one rule | Source |
|---|---|---|---|---|---|
| Snowflake tag propagation and tag-based masking | Copies tags to dependent objects and on data movement. Masks the tagged columns | Propagation when objects are created or data moves. Masking at query time | No. No documented handling of aggregates | One tag | [1] [2] |
| Snowflake aggregation, projection and join policies | A query can filter or join on a column with a projection policy, but cannot put it in the output. A query must aggregate, with a minimum group size | Query time | The projection policy gives the same split, for one column in one query | One table or column, one query | [3] [4] [5] |
| Databricks Unity Catalog governed tags and ABAC | Policies select columns by tag with `has_tag_value(...)` and apply row filters and column masks. Tag propagation is in Beta | Query time | No | Tagged objects | [6] [7] |
| BigQuery policy tags and analysis rules | Policy tags give column-level access control. They do not follow data into derived tables. An aggregation threshold applies to queries on a view | Query time | No | One column, one view | [8] [9] |
| AWS Clean Rooms analysis rules | Each column has a role (aggregate, join, dimension). Output constraints give a minimum group size | When a query is submitted | By column role, for one query. No lineage across views | One configured table | [10] |
| Apache Atlas with Ranger | Atlas propagates classifications through lineage. An edge can block propagation. Ranger applies tag-based access and masking policies | Propagation when the catalog gets the lineage. Enforcement at access time | No | Classified entities | [11] [12] |
| Microsoft Purview sensitivity labels in Power BI | Labels are inherited downstream. The most restrictive label is chosen | When a label is applied or changed | No | Labelled assets | [13] |
| dbt-project-evaluator, dbt-bouncer | Rules on the model graph, as SQL models or checks: layering, fan-out, permitted upstream models, metadata | CI, before deployment | No. The rules are at model level. dbt column lineage has no filter or join edges | The whole project, at model level | [14] [15] [16] |
| OPA with conftest, Kubernetes admission, Trino | A general rule engine (Rego) over a JSON document: a configuration document or an access request. It has no lineage of its own | CI or request time | Only if the input has these facts | One input document or one request | [17] [18] |
| CodeQL, Semgrep taint mode | Source, sink and barrier path queries on program code | CI | Paths in application code, not SQL column lineage | The analyzed code | [19] [20] |
| This design | Tags in the program. Policies are SQL queries over column lineage with edge kinds, flow states and connector facts | Compile time, before the Rust compilation | Yes | The whole program: all views and connectors together | This document |

### What this design does not do

Those systems do the following, and this design does not:

| Not in this design | Where it exists |
|---|---|
| Enforcement at query time: masks, row filters, access decisions for each user or role | Snowflake, Databricks, BigQuery, Ranger, Trino with OPA |
| Guarantees on data values: minimum group size, privacy budgets | Snowflake aggregation policies, BigQuery, AWS Clean Rooms |
| Tags that follow data across systems and pipelines. One tag catalog that many programs share | Snowflake, Unity Catalog, Atlas, Purview |
| Automatic classification of columns | Snowflake, Purview, Unity Catalog |
| Control of ad hoc queries | All query-time systems |
| Governance workflows, stewardship user interface, audit reports | Catalog products |

### Sources

1. Snowflake tag propagation: https://docs.snowflake.com/en/user-guide/object-tagging/propagation , https://docs.snowflake.com/en/sql-reference/sql/create-tag
2. Snowflake tag-based masking: https://docs.snowflake.com/en/user-guide/tag-based-masking-policies
3. Snowflake aggregation policies: https://docs.snowflake.com/en/user-guide/aggregation-policies
4. Snowflake projection policies: https://docs.snowflake.com/en/user-guide/projection-policies
5. Snowflake join policies: https://docs.snowflake.com/en/user-guide/join-policies
6. Databricks tags and ABAC policies: https://docs.databricks.com/aws/en/database-objects/tags , https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies
7. Databricks tag propagation: https://docs.databricks.com/aws/en/admin/governed-tags/tag-propagation
8. BigQuery column-level security: https://docs.cloud.google.com/bigquery/docs/column-level-security-intro
9. BigQuery analysis rules: https://docs.cloud.google.com/bigquery/docs/analysis-rules
10. AWS Clean Rooms analysis rules: https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules-aggregation.html , https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules-custom.html
11. Apache Atlas classification propagation: https://atlas.apache.org/1.1.0/ClassificationPropagation.html
12. Apache Ranger tag policies: https://docs.cloudera.com/runtime/7.2.18/security-ranger-authorization/topics/security-ranger-tags-and-policy-evaluation.html
13. Power BI downstream inheritance of sensitivity labels: https://learn.microsoft.com/power-bi/enterprise/service-security-sensitivity-label-downstream-inheritance
14. dbt-project-evaluator: https://dbt-labs.github.io/dbt-project-evaluator/latest/rules/
15. dbt-bouncer: https://godatadriven.github.io/dbt-bouncer/stable/checks/manifest/check_lineage/
16. dbt column-level lineage: https://docs.getdbt.com/docs/explore/column-level-lineage
17. OPA and conftest: https://www.openpolicyagent.org/docs/policy-language , https://www.conftest.dev/
18. Trino with OPA: https://trino.io/docs/current/security/opa-access-control.html
19. CodeQL path queries: https://codeql.github.com/docs/writing-codeql-queries/creating-path-queries/
20. Semgrep taint mode: https://docs.semgrep.dev/writing-rules/data-flow/taint-mode/overview
21. LEGALEASE, PrivGuard, Meta Policy Zones: https://www.andrew.cmu.edu/user/danupam/sen-guha-datta-oakland14.pdf , https://www.usenix.org/conference/usenixsecurity22/presentation/wang-lun , https://engineering.fb.com/2024/08/27/security/privacy-aware-infrastructure-purpose-limitation-meta/
22. OpenLineage column lineage facet (edge kinds): https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet

## 15. Open questions

| # | Question | Default if no answer |
|---|---|---|
| Q1 | Does Calcite's executor run the policy queries inside the compiler jar with acceptable start-up cost? The spike of phase 0 answers this | If not: a small interpreter for the validated plan (scan, filter, project, join, aggregate, semi and anti join) |
| Q2 | Is a documented function subset acceptable for policy queries? | Yes |
| Q3 | Can `policy.sql` also have standalone `TAG rel.col (...)` statements, so that a governance role can tag relations and not edit the program? | No in version 1 |
| Q4 | Can a tenant setting make a policy file mandatory? | No. An empty file means no check |
| Q5 | Is the catalog schema a public contract from the first release? | Yes, with `flows` marked experimental |
| Q6 | In which letter case does the catalog give relation, column and tag names, and how does a `LIKE` pattern match quoted names? | The form that the compiler resolved. Patterns are case-sensitive |
| Q7 | Is `relation_tags` on a view also inherited by `column_tags` (section 4.2), or only for tables? | For tables and views |
| Q8 | Does the policy check run in the IR-only SQL compilation that the pipeline-manager uses to compute pipeline diffs? | No |
| Q9 | Path steps are continuation messages. The JSON message format has no continuation flag today. A new field, or one flat message for each step? | A new optional field |
| Q10 | Is a Rust UDF trusted as a declassifying function when a policy names it (phase 2)? | Yes. The policy author takes the responsibility |
| Q11 | Where do policy tests run: only in the user's CI with the compiler, or also from `fda`? | CI |
| Q12 | Are the implicit endpoints (HTTP ingress, HTTP egress, ad hoc queries) rows of `connectors`, with a column `declared = FALSE`, so that one rule covers declared and implicit sinks? | No. `connectors` has declared connectors only. The view `outputs` covers the implicit sinks |
| Q13 | Is a connector with no name an error when a policy file is present? Its catalog name `unnamed-<index>` changes when the list order changes, so a message and an exception in a policy cannot name it in a stable way | No. The current warning stays |
| Q14 | How is `encrypted` derived for Postgres, Redis, NATS, Pub/Sub and Iceberg? Each needs a rule from the owner of the transport | No row for these transports in version 1, so a require rule reports a violation |
| Q15 | Is the text of a secret reference (the name and the key of a Kubernetes secret) acceptable in the catalog, in `dataflow.json` and in messages? | Yes. The pipeline shows the same text in its logs and errors |
| Q16 | Can a tenant restrict HTTP egress and ad hoc queries for the views that a policy marks, so that the implicit endpoints are enforced and not only forbidden by rule R9? | Out of scope. It is run-time access control |
| Q17 | Does the catalog expose more Kafka and Delta Lake options (free option keys) on request, for example `sasl.mechanism`? | Only by an addition to the mapping, with a review that the key cannot hold a credential |
