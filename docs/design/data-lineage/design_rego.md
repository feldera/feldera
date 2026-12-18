# Data lineage policies with Rego: design proposal

Status: proposal. No production code is changed. Branch: `data-lineage`. Date: 2026-12-18.

## 1. Goal

A pipeline author marks tables, views and columns with tags. A policy author writes rules about how tagged data can flow through the SQL program, and about the connectors through which the data enters and leaves the pipeline. Feldera checks the rules after the SQL compilation. If a rule with error severity is broken, Feldera stops the pipeline before the Rust compilation. Each message shows the SQL source position and the flow path.

| Part | Decision |
|---|---|
| Annotations | Tags on relations and columns, written in SQL comments of the program (`--@ pii`) |
| Policies | Rego code (OPA 1.0 or later) in a new pipeline file, `policy.rego` |
| Input of a policy | A JSON document that Feldera makes from the compiler lineage and from the declared connectors, with a JSON Schema that Feldera supplies |
| Connectors | The compiler adds each connector of the `'connectors'` property to the lineage output, on its table or view. The input document copies the connectors from the lineage output. Each connector has a set of facts: relation, name, transport, format, labels and a fixed set of destination properties with named fields (`c.props.region`, `c.props.hosts`, `c.props.tls`). Credentials are never in the document. Connectors have no tags. A rule uses the connector facts directly |
| Engine | The `opa` binary, run by the pipeline-manager as a subprocess |
| Effect | A `deny` result stops the pipeline before the Rust compilation. A `warn` result gives a warning |
| Tests | `opa test`, with input documents that the real compiler makes from small SQL programs |

### 1.1 Example scenarios

The reference rules of section 6 implement these scenarios.

| # | Domain | Requirement |
|---|---|---|
| S1 | Stewardship | Each view that contains data from a `pii` column has an `owner` tag |
| S2 | Privacy | No column of a view with name `public_...` contains a `pii` value, unless the value is aggregated |
| S3 | Classification | A view cannot contain data with a `sensitivity` above its `clearance` |
| S4 | Certified sources | A view with tag `tier=gold` reads, directly or indirectly, only tables with tag `certified` |
| S5 | Traceability (BCBS 239) | Each view column with tag `cde` (critical data element) traces to a table with tag `authoritative` |
| S6 | Tenant isolation | Each view with a connector that reads a `tenant_scoped` table is constrained by the `tenant_key` column of that table |
| S7 | Complexity | No view reads more than 8 relations |
| S8 | Contract stability | A column of a view with tag `contract` is not removed in a new version of the program |
| S9 | PCI DSS | A `pan` column reaches a view outside the cardholder zone only through a hash function |
| S10 | Egress control | A `pii` value reaches an output connector only if the transport and the destination host are approved |
| S11 | Data residency | Data from a table with tag `region=X` is written only by connectors in region `X`. An input connector of that table reads from region `X` |
| S12 | Encryption in transit | A connector that carries data with `sensitivity` of `confidential` or above uses TLS |
| S13 | Stewardship of outputs | Each view with an output connector has an `owner` tag |
| S14 | Classified inputs | Each column of a table that an external input connector fills has a `class` tag |

### 1.2 A minimal example

```sql
-- program.sql
CREATE TABLE users (
    id    BIGINT NOT NULL PRIMARY KEY,
    email VARCHAR                    --@ pii
);
CREATE VIEW public_emails AS SELECT LOWER(email) AS contact FROM users;   -- violation
CREATE VIEW public_counts AS SELECT COUNT(email) AS n FROM users;         -- accepted
```

```rego
# policy.rego
package policy

import data.feldera.lineage

deny.no_raw_pii_in_public contains v if {
    some f in input.flows
    f.state in lineage.unaggregated
    lineage.col_has_tag(f.src_rel, f.src_col, "pii")
    startswith(f.dst_rel, "public_")
    v := {"msg": "PII reaches a public view and is not aggregated", "flow": f}
}
```

## 2. Concepts

| Term | Definition |
|---|---|
| Relation | A table or a view of the SQL program |
| Entity | A relation or a column of a relation |
| Tag | A name with an optional string value on an entity: `pii`, `region=eu`. Tags carry all governance metadata (class, owner, region, tier) |
| Connector | One item of the `'connectors'` property in the `WITH` clause of a table (input connector) or of a view (output connector). Its identity is the relation name and the connector name. A connector with no `name` has the name `unnamed-<index>`, as in the pipeline-manager |
| Connector property | A fact about the external system of a connector, which Feldera derives from the declared configuration: `scheme`, `hosts`, `bucket`, `region`, `resource`, `tls`. A field of the object `props` of the connector. Section 4.1 |
| Unknown property | A connector property whose value is not in the SQL program. It is not in `props`. The object `unknown` of the connector gives the reason: the configuration field is a secret reference (`${secret:...}`) or an environment reference (`${env:...}`), or the configuration does not decide the value |
| Exposed relation | A table, or a view that is not `LOCAL`. A client with write permission on the pipeline can read its changes through the HTTP output endpoint with no declared connector (section 8) |
| Annotation | A SQL comment that gives tags to an entity |
| Edge | One step of lineage, computed by the compiler for each view: from a column that the view reads to a column of the view (value edge) or to the row set of the view (row edge) |
| Value flow | A path of value edges from a source column to a destination column. The destination value is made from the source value |
| Row influence | The source column decides which rows a relation contains (filter, join key, group key, sort key, window key, `CASE` condition). The source value is not in the output |
| Flow state | The class of a value flow, see below |
| Input document | The JSON document that a policy reads as `input` |
| Violation | One object in the result of a `deny` or `warn` rule |
| Policy check | The step of the pipeline-manager that runs OPA and decides if the compilation continues |

Edge kinds (the codes follow the OpenLineage column lineage facet and exist on this branch, `DataLineage.java:72`):

| Kind | Class | Meaning | Example for `t.x` |
|---|---|---|---|
| `D:I` | Value | Copied with no change | `SELECT x` |
| `D:T` | Value | Computed from the value | `SELECT UPPER(x)` |
| `D:A` | Value | Aggregate of many values | `SELECT COUNT(x)` |
| `I:C` | Row | Condition that selects a value | `SELECT CASE WHEN x > 0 THEN a ELSE b END` |
| `I:F` | Row | Filter | `WHERE x > 0` |
| `I:J` | Row | Join key | `JOIN u ON t.x = u.y` |
| `I:G` | Row | Group key | `GROUP BY x` |
| `I:S` | Row | Sort key | `ORDER BY x` |
| `I:W` | Row | Window key | `OVER (PARTITION BY x)` |

Flow states. The compiler computes the transitive closure over all views, so a policy needs no recursion.

| State | A path from source to destination exists with | Example | What the destination shows |
|---|---|---|---|
| `RAW` | Only `D:I` edges | `SELECT email` | The full value |
| `DERIVED` | Only `D:I` and `D:T` edges, at least one `D:T` | `SELECT LOWER(email)` | Possibly the full value |
| `AGGREGATED` | Only value edges, at least one `D:A` with a function from the safe list (`COUNT`, `SUM`, `AVG`, `STDDEV`, but no window aggregate) | `SELECT COUNT(email)` | An aggregate of many rows |

| Rule | Statement |
|---|---|
| Along one path | The most protective step wins: `AGGREGATED` > `DERIVED` > `RAW` |
| Across paths | All states are kept. `CONCAT(ssn, COUNT(ssn))` gives two flows from `ssn`: one `DERIVED`, one `AGGREGATED` |
| Other aggregates | `MIN`, `MAX`, `ARRAY_AGG`, `ARG_MAX`, window aggregates and user-defined aggregates can return a source value. They count as `D:T` for the state |
| Row influence | Row influence is transitive. If view `a` filters on `ssn` and view `b` reads `a`, then `ssn` influences `b` |

## 3. Annotations

Annotations are SQL comments in `program.sql`. Reasons:

- The tag stays next to the declaration and moves with it in a rename or a refactoring.
- The program stays valid SQL for all tools.

The cost is a comment scanner with source positions in the compiler, because the Calcite parser discards comments.

### 3.1 Syntax

```sql
CREATE TABLE users (                 --@ region=eu
    id    BIGINT NOT NULL PRIMARY KEY,
    email VARCHAR,                   --@ pii
    ssn   VARCHAR                    --@ pii, sensitivity=restricted
) WITH ('connectors' = '[...]');

--@ owner=team-growth, clearance=internal
CREATE VIEW public_orders
WITH ('connectors' = '[{"name": "to_lake", "transport": {"name": "delta_table_output", "config": {...}}}]')
AS
SELECT o.id,
       LOWER(u.email) AS contact     --@ cde
FROM orders o JOIN users u ON o.user_id = u.id;

--@ public_orders.id: contract
--@ users: tenant_scoped
```

A policy reads these tags from the input document (section 4). `--@ pii` on `users.email` is an item of `input.column_tags`. `--@ owner=team-growth` on `public_orders` is an item of `input.relation_tags`.

```rego
package policy

import data.feldera.lineage

# users.email has tag pii. LOWER(u.email) is a DERIVED flow to public_orders.contact.
deny.no_raw_pii_in_public contains v if {
    some f in input.flows
    f.state in lineage.unaggregated
    lineage.col_has_tag(f.src_rel, f.src_col, "pii")
    startswith(f.dst_rel, "public_")
    v := {"msg": "PII reaches a public view and is not aggregated", "flow": f}
}

# public_orders has the relation tag owner, so this rule gives no violation.
deny.views_have_owner contains v if {
    some r in input.relations
    lineage.is_view(r.rel)
    not lineage.rel_has_tag(r.rel, "owner")
    v := {"msg": "a view must have an owner tag", "rel": r.rel}
}
```

The first rule stops this program: `public_orders.contact` contains `users.email`. Section 5 has the conventions and section 6 has the full set of rules.

Grammar of an annotation:

```
annotation = "--@" [ target ":" ] tag { "," tag } end-of-line
target     = identifier [ "." identifier ]        relation, or relation.column
tag        = name [ "=" value ]
name       = letter { letter | digit | "_" }
value      = word | "'" { character | "''" } "'"
word       = ( letter | digit ) { letter | digit | "_" | "-" | "." }
identifier = SQL identifier, bare or in double quotes
```

| Rule | Statement |
|---|---|
| Marker | A line comment that starts with the three characters `--@`. Block comments are never annotations |
| Tag with no value | The value is the empty string |
| Repeated tag | An entity can have one tag name with different values (`purpose=billing`, `purpose=support`). The same name and value two times is a warning |
| Inheritance | A tag on a relation is not copied to its columns. To apply a relation tag to the columns, a policy reads `relation_tags` |
| Derived tags | The compiler does not store tags that follow the lineage. A policy reads the flows |

### 3.2 Resolution

An annotation has one of two forms. The attached form has no target, and its position gives the entity. The targeted form names the entity.

| Step | Rule |
|---|---|
| 1. Scan | A small scanner reads the program text and finds `--@` comments. It knows string literals, quoted identifiers and block comments, so `'--@ x'` is not an annotation. It keeps line and column |
| 2. Target line (attached form) | If SQL text is before the comment on its line: that line. If the comment is alone on its line: the next line that has SQL text |
| 3. Entity (attached form) | Trailing comment: the entity whose source span ends on the target line. Comment on its own line: the entity whose span starts on the target line. The spans are those of the lineage: the relation name, the column name in a table, the select item or the column-list item in a view (`DataLineage.java:173` and `:183`) |
| 4. Priority | If a relation name is on the target line, the entity is the relation. If not, it must be exactly one column |
| 5. Targeted form | Can be at any place between statements, also before the declaration. Names follow the case rules of the SQL program. The compiler resolves it after it compiles all statements |

| Case | Result | Span of the message |
|---|---|---|
| Text after `--@` does not match the grammar | Error | The comment |
| Attached form, no entity on the target line | Error: "annotation is attached to no relation or column" | The comment |
| Attached form, two or more columns on the target line | Error: "use the form `--@ relation.column: tag`" | The comment |
| Targeted form, relation or column not in the program | Error, with the nearest known name | The target in the comment |
| A column or relation is renamed | Attached form: the tag moves with the declaration. Targeted form: error "unknown", until the comment is changed. Policies select by tag, so they continue to apply |
| A column or relation is deleted | Attached form: the comment has no entity and gives an error, or is deleted with the line. Targeted form: error "unknown" |
| View column from `SELECT *` | Has no source span. Only the targeted form can tag it |
| Comment starts with `-- @` (space) | Warning: "not an annotation, write `--@`" |
| A tag name has a typing error (`pi`) | The compiler does not find the error, because tags are an open set. See section 7 |
| Annotation for a connector, or for an external system ("this bucket is staging") | Out of scope. A connector has no tags. A rule uses the connector facts of section 4.1 |

Annotation errors are compilation errors of the SQL program, also when the pipeline has no policy file. The compiler also writes the tags to `dataflow.json`. The web console shows them in the Data Lineage tab, so the author sees which tags the compiler read.

## 4. Input document

The compiler writes the input document when it gets the new option `--policyInput <file>`. The input document is a different file from the `lineage` section of `dataflow.json`. The two outputs come from the same lineage data (`DataLineage`).

| | `lineage` section of `dataflow.json` | Input document |
|---|---|---|
| Shape | Compact: integer indexes and tuples | Arrays of flat objects with names |
| Edges | One hop | One hop, and the transitive closure |
| Connector object | One shape (section 4.2) | The same shape, plus `rel` |

Arrays of the input document:

| Array | Fields | Content |
|---|---|---|
| `relations` | `rel`, `kind`, `materialized`, `connectors`, `span` | Each table and view. `kind` is `table`, `view` or `local_view`. `connectors` is the number of declared connectors |
| `columns` | `rel`, `col`, `position`, `type`, `span` | Each column |
| `relation_tags` | `rel`, `tag`, `value`, `span` | Each tag on a relation |
| `column_tags` | `rel`, `col`, `tag`, `value`, `span` | Each tag on a column |
| `reads` | `rel`, `source` | Direct reads: one item for each relation that a view scans |
| `depends` | `rel`, `source` | Transitive closure of `reads` |
| `edges` | `id`, `src_rel`, `src_col`, `dst_rel`, `dst_col`, `kind` | One-hop edges to a column: `D:I`, `D:T`, `D:A`, `I:C` |
| `row_edges` | `id`, `src_rel`, `src_col`, `dst_rel`, `kind` | One-hop edges to a row set: `I:F`, `I:J`, `I:G`, `I:S`, `I:W` |
| `flows` | `src_rel`, `src_col`, `dst_rel`, `dst_col`, `state`, `path` | Value flows: closure of the value edges. One item for each distinct state between two columns |
| `influences` | `src_rel`, `src_col`, `dst_rel`, `path` | Row influence: a path from the source column to the relation exists that has a row edge or an `I:C` edge |
| `input_connectors` | `rel`, `name`, `transport`, `format`, `labels`, `start_after`, `paused`, `secret_refs`, `env_refs`, `props`, `unknown`, `span`, `spans` | Each connector of a table. Section 4.1 |
| `output_connectors` | The same fields | Each connector of a view. Section 4.1 |

Other fields: `schema_version` (integer). `span` is `[start line, start column, end line, end column]` in `program.sql`. `path` is one shortest path, as a list of edge `id` values. The policy check uses it for the message. A policy must not use `path` to prove that all paths have a property, because `path` is only one of the paths.

Design rules for the shape:

| Rule | Reason |
|---|---|
| No `null` | The OPA type checker reads a type list such as `["string", "null"]` as `string`. So tags, edges and flows are split by destination (relation or column) |
| No optional field, with one exception: the keys of `props`, `unknown` and `spans` of a connector | A property that the program does not state is an absent key, not `null` and not `""`. A reference to an absent key is undefined in Rego, so `not c.props.tls` is true for "false", for "unknown" and for "does not apply". A rule with this negated form fails closed (section 7) |
| Connector properties are named fields of one object, not key and value items | A rule reads `c.props.region`. The schema lists the six names, so `c.props.regoin` is an error of `opa check`. No join and no helper function |
| Connectors are arrays of objects, not objects keyed by relation and name | The type checker reads the fields of an array item through `items`. An object with free keys needs `additionalProperties` with a schema. No source shows that the checker reads `additionalProperties` (not run, Q17 of section 15). If the checker does not read it, it checks no field of a connector. A lookup by relation is one library function with an index, `lineage.sinks_of(rel)` |
| Flat objects with string names | A policy joins by name. No index arithmetic |
| Value flow and row influence are different arrays | The most important distinction needs no string constant in the policy (section 7) |
| Closure from the compiler | The closure with flow states is the security-critical part. It is the same for all rules. Rego has no recursion |
| Input and output connectors are different arrays, with no `direction` field | `some c in input.output_connectors` reads as "each sink". A `direction` field needs a string test in each rule, and the checker does not check the string |
| Connector properties are an allow-list of derived facts, not the declared configuration | The configuration can contain credentials. The document goes to user code, to the validation endpoint and to test fixtures in a repository |

Sample (for the program of section 3.1, shortened):

```json
{
  "schema_version": 1,
  "relations": [
    {"rel": "users", "kind": "table", "materialized": false, "connectors": 1, "span": [1, 14, 1, 18]},
    {"rel": "public_orders", "kind": "view", "materialized": false, "connectors": 1, "span": [8, 13, 8, 25]}
  ],
  "columns": [
    {"rel": "users", "col": "email", "position": 1, "type": "VARCHAR", "span": [3, 5, 3, 9]},
    {"rel": "public_orders", "col": "contact", "position": 1, "type": "VARCHAR", "span": [12, 8, 12, 32]}
  ],
  "relation_tags": [
    {"rel": "users", "tag": "region", "value": "eu", "span": [1, 38, 1, 50]},
    {"rel": "public_orders", "tag": "owner", "value": "team-growth", "span": [7, 1, 7, 41]}
  ],
  "column_tags": [
    {"rel": "users", "col": "email", "tag": "pii", "value": "", "span": [3, 38, 3, 44]}
  ],
  "reads":   [{"rel": "public_orders", "source": "users"}, {"rel": "public_orders", "source": "orders"}],
  "depends": [{"rel": "public_orders", "source": "users"}, {"rel": "public_orders", "source": "orders"}],
  "edges": [
    {"id": 7, "src_rel": "users", "src_col": "email", "dst_rel": "public_orders", "dst_col": "contact", "kind": "D:T"}
  ],
  "row_edges": [
    {"id": 8, "src_rel": "users", "src_col": "id", "dst_rel": "public_orders", "kind": "I:J"}
  ],
  "flows": [
    {"src_rel": "users", "src_col": "email", "dst_rel": "public_orders", "dst_col": "contact",
     "state": "DERIVED", "path": [7]}
  ],
  "influences": [
    {"src_rel": "users", "src_col": "id", "dst_rel": "public_orders", "path": [8]}
  ],
  "input_connectors": [
    {"rel": "users", "name": "crm", "transport": "kafka_input", "format": "json",
     "labels": [], "start_after": [], "paused": false, "secret_refs": 1, "env_refs": 0,
     "props": {"hosts": ["broker-1.eu.example.com", "broker-2.eu.example.com"],
               "resource": "crm.users", "tls": true},
     "unknown": {"region": "undetermined"},
     "span": [5, 26, 5, 310],
     "spans": {"hosts": [5, 80, 5, 99], "resource": [5, 130, 5, 137], "tls": [5, 150, 5, 169]}}
  ],
  "output_connectors": [
    {"rel": "public_orders", "name": "to_lake", "transport": "delta_table_output", "format": "",
     "labels": [], "start_after": [], "paused": false, "secret_refs": 2, "env_refs": 0,
     "props": {"scheme": "s3", "hosts": ["lake-eu"], "bucket": "lake-eu", "resource": "orders", "tls": true},
     "unknown": {"region": "secret"},
     "span": [9, 22, 9, 240],
     "spans": {"scheme": [9, 70, 9, 75], "hosts": [9, 70, 9, 75], "bucket": [9, 70, 9, 75],
               "resource": [9, 70, 9, 75], "tls": [9, 70, 9, 75], "region": [9, 110, 9, 122]}}
  ]
}
```

JSON Schema. Feldera ships `lineage-input.schema.json` (draft-07) with each release. A policy author writes no schema. An extract:

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "schema_version": {"type": "integer"},
    "flows": {
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "src_rel": {"type": "string"}, "src_col": {"type": "string"},
          "dst_rel": {"type": "string"}, "dst_col": {"type": "string"},
          "state":   {"type": "string", "enum": ["RAW", "DERIVED", "AGGREGATED"]},
          "path":    {"type": "array", "items": {"type": "integer"}}
        }
      }
    },
    "output_connectors": {
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "rel": {"type": "string"}, "name": {"type": "string"},
          "transport":   {"type": "string", "enum": ["kafka_output", "delta_table_output", "postgres_output", "..."]},
          "format":      {"type": "string"},
          "labels":      {"type": "array", "items": {"type": "string"}},
          "start_after": {"type": "array", "items": {"type": "string"}},
          "paused":      {"type": "boolean"},
          "secret_refs": {"type": "integer"}, "env_refs": {"type": "integer"},
          "props": {
            "type": "object",
            "properties": {
              "scheme": {"type": "string"},
              "hosts":  {"type": "array", "items": {"type": "string"}},
              "bucket": {"type": "string"}, "region": {"type": "string"},
              "resource": {"type": "string"},
              "tls":    {"type": "boolean"}
            }
          },
          "unknown": {
            "type": "object",
            "properties": {
              "scheme": {"type": "string", "enum": ["secret", "env", "undetermined"]},
              "hosts":  {"type": "string", "enum": ["secret", "env", "undetermined"]},
              "...":    {}
            }
          },
          "span":  {"type": "array", "items": {"type": "integer"}},
          "spans": {"type": "object", "properties": {"scheme": {"type": "array", "items": {"type": "integer"}}, "...": {}}}
        }
      }
    }
  }
}
```

| Property of the OPA type checker | Effect |
|---|---|
| With one schema file (`-s file`), the schema applies to `input` in all packages | The author writes no schema annotation |
| A reference to a field that is not in `properties` is an error (`rego_type_error: undefined ref`, with the list of valid names) | `f.dst_coll` or `input.flowz` is a policy error, not a silent "no violation" |
| A field that is in `properties` and is absent in the document is not an error. The reference is undefined when the rule runs | `opa check` accepts `c.props.region` for all connectors. A rule must use it in a form that fails closed (section 7) |
| The checker reads an `enum` as its base type | `f.state == "RAWX"` and `c.transport == "kafka_outptu"` are not errors. Section 7 |
| `opa check`, `opa eval` and `opa test` accept `-s` | The policy check and the tests use the same schema |

The schema uses only the keywords that the checker supports: `type`, `properties`, `items`. `enum` is in the schema for editors and for documentation.

### 4.1 Connector facts

Source of the facts: the connectors of the lineage output (section 4.2). The compiler makes them from the `'connectors'` property of the `WITH` clause, which it parses and validates as JSON today (`SqlToRelCompiler.java:2290`). The pipeline-manager builds the runtime connector configuration from the same property (`generate_program_info`, `crates/pipeline-manager/src/db/types/program.rs:858`). No other source adds a persistent connector to a pipeline. The pipeline configuration that comes from the runtime configuration has empty `inputs` and `outputs`, and the program information fills them (`program.rs:999`). A change of a connector is a change of the program text, so the policy check runs again.

Fields of `input_connectors` and `output_connectors`:

| Field | Type | Content | When the configuration does not have it |
|---|---|---|---|
| `rel` | string | The table or view | Always present |
| `name` | string | The connector name | `unnamed-<index>` |
| `transport` | string | `transport.name`, as written: `kafka_input`, `delta_table_output`, `s3_input`, `postgres_output`, `url_input`, ... | Always present. A connector with no transport is a compilation error |
| `format` | string | `format.name`: `json`, `csv`, `avro`, `parquet`, `raw` | The empty string. Transports with a fixed format (Delta Lake, Iceberg, datagen) have no `format` |
| `labels` | array of strings | The `labels` of the connector, as written. Labels control connector orchestration with `start_after`. A rule can read them, but this design gives them no governance meaning | The empty array |
| `start_after` | array of strings | The `start_after` labels. One string in the configuration becomes an array of one item | The empty array |
| `paused` | boolean | The initial state of the connector. The connector API can change the state at run time | `false` |
| `secret_refs` | integer | Number of string values in the transport and format configuration that are a secret reference (`${secret:...}`) | 0 |
| `env_refs` | integer | The same for environment references (`${env:...}`) | 0 |
| `props` | object | The known properties. See below | An object with no keys |
| `unknown` | object | For each property that the program does not decide: the reason, `secret`, `env` or `undetermined` | An object with no keys |
| `span` | span | The JSON object of the connector in `program.sql` | Always present |
| `spans` | object | For each key of `props` and of `unknown` that comes from a configuration field: the span of the field. The policy check uses it for messages. A policy does not read it | An object with no keys |

Connector properties. Feldera derives a fixed set of fields from the transport configuration. They are the fields of `props`. The declared configuration is not in the document.

| Field of `props` | Type | Meaning | Derived from (examples) |
|---|---|---|---|
| `scheme` | string | The protocol of the location | URI scheme of `uri` (Delta Lake, Postgres), of `path` (`url_input`), of `endpoint_url`, of `connection_string` (Redis), of `server_url` (NATS): `s3`, `abfss`, `gs`, `https`, `http`, `file`, `postgres`, `rediss` |
| `hosts` | array of strings | Host names of the external system, with no port and no user information. Never an empty array. For an object store URI the host is the bucket or the storage account | Kafka `bootstrap.servers` (one item for each broker), the host of the URIs above, `endpoint` (Pub/Sub, S2) |
| `bucket` | string | Object store bucket or container | S3 `bucket_name`, the authority of an `s3://`, `gs://` or `abfss://` URI of Delta Lake |
| `region` | string | Cloud region | `region` of S3, DynamoDB and Kafka, the region key of the object store options of Delta Lake and Iceberg |
| `resource` | string | The object in the external system | Kafka `topic`, Postgres `table` or `source_table`, NATS `subject` or `stream_name`, Pub/Sub `subscription`, S2 `stream`, DynamoDB `table`, Iceberg `table_name`, the path of a URI or a file |
| `tls` | boolean | `true`: the configuration forces an encrypted connection. `false`: it forces a plain connection | Kafka `security.protocol`: `SSL` and `SASL_SSL` give `true`, `PLAINTEXT` and `SASL_PLAINTEXT` give `false`. The scheme: `https`, `rediss` and `tls` give `true`, `http` and `redis` give `false`. An object store scheme gives `true` unless an option permits HTTP |

| State of a property | `props` | `unknown` | Example |
|---|---|---|---|
| The program states the value | Has the field | No key | `"region": "eu-west-1"` in the S3 configuration gives `c.props.region == "eu-west-1"` |
| The field is a secret reference | No field | `secret` | `"uri": "${secret:kubernetes:pg/uri}"` gives `c.unknown.scheme`, `c.unknown.hosts` and `c.unknown.resource` |
| The field is an environment reference | No field | `env` | `"bootstrap.servers": "${env:KAFKA_BOOTSTRAP_SERVERS}"` gives `c.unknown.hosts == "env"` |
| The configuration does not decide the value | No field | `undetermined` | Postgres with `sslmode=prefer`. Kafka with no `region` field |
| The property does not apply to the transport | No field | No key | `bucket` of a Kafka connector. All properties of `datagen` |

How a rule tests the states:

| Test | Rego | True for |
|---|---|---|
| The value is approved | `c.props.region in approved` | A stated value in the set |
| The value is not approved | `not c.props.region in approved` | A stated value outside the set, an unknown value, a property that does not apply |
| The value is stated | `c.props.region`. For a boolean property: `"tls" in object.keys(c.props)` | A stated value |
| The connection is forced to plain text | `c.props.tls == false` | Only a stated `false` |
| The value is unknown | `c.unknown.region` | Each reason |
| A default for a message | `object.get(c.props, "region", "unknown")` | Always defined |

Rules for secrets:

| Rule | Statement |
|---|---|
| No resolution | The compiler and the policy check never resolve a reference. The pipeline resolves it when it starts and each time it resumes. The value at run time can change with no new compilation |
| No reference text | The name of a secret or of an environment variable is not in the document. The document has only the counters `secret_refs` and `env_refs`, and the reason of each unknown property in `unknown` |
| No user information | An item of `hosts` is the host name only. A password in a URI (`postgres://user:password@host/db`) and a query string are dropped before any property is derived |
| No free configuration | A key that is not in the property table is not in the document, also when it is not a credential. Kafka and the object store options accept free key and value pairs, and Feldera cannot classify all of them |
| Whole value only | A reference is the full string value of a field (Feldera does not permit a reference in a part of a string). So a property is fully known or fully unknown. `hosts` is the full list or is not in `props` |

A property name is never a key of `props` and of `unknown` for the same connector. `spans` has the position of the configuration field from which a property is derived, in the string literal of `program.sql`. A property with reason `undetermined` and no field has no key in `spans`. For such a property, the policy check uses the span of the connector.

The table that derives the properties for each transport is part of the schema release. Each transport has one test of the table. A transport with no derivation gives `undetermined` for all six properties, so a policy with an allow-list rejects it.

### 4.2 Connectors in the lineage output

The lineage output is the `lineage` section of `dataflow.json`, written by `DataLineage.writeJson` (`DataLineage.java:244`) and typed in `crates/ir/src/lineage.rs`. Today a relation has `name`, `kind`, `columns`, `span` and `column_spans`. This design adds `connectors` to a relation. All consumers read the same data: the policy input document, the web console and external tools.

Decision: a connector object has the same shape in the lineage output and in the input document. The lineage output does not use tuples for connectors. The input document is a separate file, because the relations, the edges and the closure have a different shape there (names in place of indexes, flows in place of one-hop edges).

```json
"lineage": {
  "relations": [
    {"name": "users", "kind": "table", "columns": ["id", "email"],
     "span": [1, 14, 1, 18], "column_spans": [[2, 5, 2, 6], [3, 5, 3, 9]],
     "connectors": [
       {"name": "crm", "transport": "kafka_input", "format": "json",
        "labels": [], "start_after": [], "paused": false, "secret_refs": 1, "env_refs": 0,
        "props": {"hosts": ["broker-1.eu.example.com", "broker-2.eu.example.com"],
                  "resource": "crm.users", "tls": true},
        "unknown": {"region": "undetermined"},
        "span": [5, 26, 5, 310],
        "spans": {"hosts": [5, 80, 5, 99], "resource": [5, 130, 5, 137], "tls": [5, 150, 5, 169]}}
     ]},
    {"name": "public_orders", "kind": "view", "columns": ["id", "contact"],
     "connectors": [
       {"name": "to_lake", "transport": "delta_table_output", "format": "", "...": "...",
        "props": {"scheme": "s3", "hosts": ["lake-eu"], "bucket": "lake-eu", "resource": "orders", "tls": true},
        "unknown": {"region": "secret"},
        "span": [9, 22, 9, 240], "spans": {"region": [9, 110, 9, 122], "...": "..."}}
     ]}
  ],
  "columns": [ ... ],
  "rows": [ ... ]
}
```

| Part | Encoding | Reason |
|---|---|---|
| Place | `relations[r].connectors`, a list on the relation object. Omitted for a relation with no connector | A connector belongs to one table or view. The relation index `r` identifies the relation, as for `columns` and `rows`. No relation name is repeated |
| Identity | The pair (relation index, position in `connectors`). The position is the index in the `'connectors'` list of the program | The same style as a column: (relation index, column index). The default name `unnamed-<index>` uses this position |
| Direction | Not stored. `kind` = `table` gives input connectors, `view` gives output connectors | A table accepts only input transports and a view only output transports. A `local_view` has no connectors |
| Connector object | The object of section 4.1 with no `rel` field. All other fields are written, also when empty | One shape for the policy, the web console and external tools. Connectors are few, so a compact form saves nothing |
| `span`, `spans` | Omitted when the compiler gives no source positions, as `span` of a relation | The existing rule of the lineage format |
| Content | Only the fields of section 4.1. No declared configuration, no credential, no reference text. The compiler never resolves a secret or environment reference, and never copies one to the lineage output | `dataflow.json` is in the program information that the API returns, and the web console shows it. The same allow-list protects the two outputs |

Mapping to the input document. The mapping adds `rel` and loses no data:

| Lineage output | Input document |
|---|---|
| `relations[r].connectors[i]`, `kind` = `table` | The same object plus `rel` = `relations[r].name`, in `input_connectors` |
| `relations[r].connectors[i]`, `kind` = `view` | The same object plus `rel`, in `output_connectors` |
| Number of items of `connectors` | `relations[].connectors` (the count) |

An external tool that reads only `dataflow.json` gets the same connector facts.

## 5. Policy file

`policy.rego` is a new text file of the pipeline, next to `udf.rs` and `udf.toml` (API field `policy_rego`). If the file is empty, the policy check does not run.

| Convention | Rule |
|---|---|
| Package | `package policy`. One file, one package |
| Language version | Rego v1 (OPA 1.0 or later). `if`, `contains`, `in` and `every` need no import |
| Error rules | `deny.<rule_id> contains v if { ... }`. Each `v` is one violation. The pipeline stops |
| Warning rules | `warn.<rule_id> contains v if { ... }`. The compilation continues |
| Rule id | The key under `deny` or `warn`. It is in each message. The policy check finds the rule position in `policy.rego` by this name |
| Description | A `# METADATA` comment block with `description` above the rule. The policy check adds it to the message |
| Library | `import data.feldera.lineage`. Feldera supplies this package (section 7). It has constants and helper functions with indexes |
| Extra data | Not in version 1. Constants (approved functions, rank tables) are rules in the policy file |
| Other rules | Helper rules and functions with other names are permitted. The policy check reads only `deny` and `warn` |

Violation object:

| Field | Required | Meaning |
|---|---|---|
| `msg` | Yes | Text for the message |
| `flow` | One of `flow`, `rel` or `connector` | An item of `input.flows` or `input.influences`, as it is. The location is its destination. The policy check shows the source and the path |
| `rel` | One of `flow`, `rel` or `connector` | Location: a relation of the program |
| `connector` | One of `flow`, `rel` or `connector` | An item of `input.input_connectors` or `input.output_connectors`, as it is. The location is its `span`. With `flow`, the location is the connector and the message shows the path of the flow |
| `col` | No, with `rel` | Location: a column of `rel` |
| `prop` | No, with `connector` | The name of one property (`"region"`). The location is the span of its configuration field. A name that is not one of the six properties is a policy error, so a wrong name is not silent |
| `src_rel`, `src_col` | No, with `rel` | A source to name in the message |
| `details` | No | An object. Shown as `name = value` |

The policy check fails closed:

| Event | Result |
|---|---|
| `opa check` reports an error | Policy error at the position in `policy.rego`. The pipeline stops |
| Evaluation error, timeout, or `opa` is not installed | Error. The pipeline stops |
| A violation object does not match the table above | Policy error that names the rule. The pipeline stops |
| The package has no `deny` and no `warn` rule | Warning: "the policy file defines no rule" |
| `rel`, `col` or `connector` is not in the program (possible in a change rule) | The message is at the rule in `policy.rego` |

## 6. Reference rules

The samples are not run: no `opa` binary was available for this proposal. The constructs were checked against the OPA documentation and source (rule heads with references and `contains`, schema check through `items`, capabilities, data loading for tests). Section 15 lists what a prototype must still confirm.

```rego
package policy

import data.feldera.lineage

# METADATA
# description: Each view that contains data from a pii column has an owner tag.
deny.pii_views_have_owner contains v if {                          # S1
    some f in input.flows
    lineage.col_has_tag(f.src_rel, f.src_col, "pii")
    lineage.is_view(f.dst_rel)
    not lineage.rel_has_tag(f.dst_rel, "owner")
    v := {"msg": "a view with PII data must have an owner tag",
          "rel": f.dst_rel, "src_rel": f.src_rel, "src_col": f.src_col}
}

# METADATA
# description: No public view column contains a pii value, unless aggregated.
deny.no_raw_pii_in_public contains v if {                          # S2
    some f in input.flows
    f.state in lineage.unaggregated
    lineage.col_has_tag(f.src_rel, f.src_col, "pii")
    lineage.is_view(f.dst_rel)
    startswith(f.dst_rel, "public_")
    v := {"msg": "PII reaches a public view and is not aggregated", "flow": f}
}

# An ordered scale is a table in the policy.
rank := {"public": 0, "internal": 1, "confidential": 2, "restricted": 3}

deny.clearance contains v if {                                     # S3
    some f in input.flows
    f.state in lineage.unaggregated
    some s in lineage.col_tag_values(f.src_rel, f.src_col, "sensitivity")
    some c in lineage.rel_tag_values(f.dst_rel, "clearance")
    rank[s] > rank[c]
    v := {"msg": sprintf("sensitivity '%s' is above clearance '%s'", [s, c]), "flow": f}
}

# Allowed values are a rule too. Without it, a wrong value makes the rule above silent.
deny.known_sensitivity contains v if {
    some t in input.column_tags
    t.tag == "sensitivity"
    not t.value in object.keys(rank)
    v := {"msg": sprintf("'%s' is not a sensitivity", [t.value]), "rel": t.rel, "col": t.col}
}

deny.gold_reads_certified contains v if {                          # S4
    some d in input.depends
    "gold" in lineage.rel_tag_values(d.rel, "tier")
    lineage.is_table(d.source)
    not lineage.rel_has_tag(d.source, "certified")
    v := {"msg": sprintf("a gold view reads table '%s', which is not certified", [d.source]),
          "rel": d.rel, "src_rel": d.source}
}

traced contains [f.dst_rel, f.dst_col] if {                        # S5
    some f in input.flows
    lineage.rel_has_tag(f.src_rel, "authoritative")
}

deny.cde_traces_to_authoritative contains v if {
    some t in input.column_tags
    t.tag == "cde"
    lineage.is_view(t.rel)
    not [t.rel, t.col] in traced
    v := {"msg": "a critical data element has no authoritative source", "rel": t.rel, "col": t.col}
}

constrained contains [i.dst_rel, i.src_rel] if {                   # S6: row influence
    some i in input.influences
    lineage.col_has_tag(i.src_rel, i.src_col, "tenant_key")
}

deny.tenant_isolation contains v if {
    some d in input.depends
    lineage.has_connector(d.rel)
    lineage.is_view(d.rel)
    lineage.rel_has_tag(d.source, "tenant_scoped")
    not [d.rel, d.source] in constrained
    v := {"msg": sprintf("no filter or join on the tenant key of '%s'", [d.source]),
          "rel": d.rel, "src_rel": d.source}
}

warn.max_fan_in contains v if {                                    # S7: a warning
    some r in input.relations
    n := count([x | some x in input.reads; x.rel == r.rel])
    n > 8
    v := {"msg": sprintf("reads %d relations; the limit is 8", [n]), "rel": r.rel}
}
```

Rules for later phases (section 13):

```rego
deny.contract_columns_stay contains v if {                         # S8: needs input.prev
    some c in input.prev.columns
    some t in input.prev.column_tags
    t.rel == c.rel; t.col == c.col; t.tag == "contract"
    not lineage.has_column(c.rel, c.col)
    v := {"msg": sprintf("contract column '%s' was removed", [c.col]), "rel": c.rel}
}

approved_hash := {"SHA256", "pan_truncate"}

deny.pan_only_hashed contains v if {                               # S9: needs flows[].functions
    some f in input.flows
    lineage.col_has_tag(f.src_rel, f.src_col, "pan")
    not lineage.rel_has_tag(f.dst_rel, "cardholder_zone")
    count(approved_hash & {x | some x in f.functions}) == 0
    v := {"msg": "a card number leaves the cardholder zone without a hash", "flow": f}
}
```

### 6.1 Connector rules

These rules are in the same `package policy` and use the `rank` table from above. They are not run. The library functions are in section 7.

```rego
approved_transports := {lineage.transport.kafka_output, lineage.transport.delta_table_output}
approved_hosts := {"broker-1.eu.example.com", "broker-2.eu.example.com"}
approved_buckets := {"lake-eu"}

# Undefined, and so not approved, when the property is unknown or does not apply.
approved_destination(c) if c.props.bucket in approved_buckets
approved_destination(c) if {
    not c.props.bucket
    every h in c.props.hosts { h in approved_hosts }
}

approved_sink(c) if {
    c.transport in approved_transports
    approved_destination(c)
}

# METADATA
# description: A pii value leaves the pipeline only through an approved transport and destination.
deny.pii_only_to_approved_sinks contains v if {                    # S10
    some f in input.flows
    f.state in lineage.unaggregated
    lineage.col_has_tag(f.src_rel, f.src_col, "pii")
    some c in lineage.sinks_of(f.dst_rel)
    not approved_sink(c)
    v := {"msg": sprintf("PII reaches connector '%s' (%s), which is not an approved destination",
                         [c.name, c.transport]),
          "flow": f, "connector": c}
}

# Cloud regions map to the values of the region tag.
region_of := {"eu-west-1": "eu", "eu-central-1": "eu", "us-east-1": "us"}
# Systems with no region in their configuration: the policy states the region of each known host.
host_region := {"broker-1.eu.example.com": "eu", "broker-2.eu.example.com": "eu"}

# True only if the declared configuration puts the connector in `region`.
in_region(c, region) if region_of[c.props.region] == region
in_region(c, region) if {
    not c.props.region
    not c.unknown.region == "secret"
    not c.unknown.region == "env"
    every h in c.props.hosts { host_region[h] == region }
}

# METADATA
# description: Data of a table with a region tag is written only to that region.
deny.residency_of_outputs contains v if {                          # S11, also aggregated flows
    some f in input.flows
    some want in lineage.rel_tag_values(f.src_rel, "region")
    some c in lineage.sinks_of(f.dst_rel)
    not in_region(c, want)
    v := {"msg": sprintf("data of region '%s' is written by connector '%s' with region '%s'",
                         [want, c.name, object.get(c.props, "region", "unknown")]),
          "flow": f, "connector": c, "prop": "region"}
}

# METADATA
# description: A table with a region tag reads only from that region.
deny.residency_of_inputs contains v if {                           # S11
    some c in input.input_connectors
    not c.transport in lineage.generated_transports
    some want in lineage.rel_tag_values(c.rel, "region")
    not in_region(c, want)
    v := {"msg": sprintf("table of region '%s' reads from region '%s'",
                         [want, object.get(c.props, "region", "unknown")]),
          "connector": c, "prop": "region"}
}

# METADATA
# description: A connector that carries confidential data uses TLS.
deny.tls_for_confidential contains v if {                          # S12, output side
    some f in input.flows
    some s in lineage.col_tag_values(f.src_rel, f.src_col, "sensitivity")
    rank[s] >= rank.confidential
    some c in lineage.sinks_of(f.dst_rel)
    not c.props.tls
    v := {"msg": sprintf("connector '%s' carries %s data and does not force TLS", [c.name, s]),
          "flow": f, "connector": c, "prop": "tls"}
}

deny.tls_for_confidential contains v if {                          # S12, input side
    some t in input.column_tags
    t.tag == "sensitivity"
    rank[t.value] >= rank.confidential
    some c in lineage.sources_of(t.rel)
    not c.transport in lineage.generated_transports
    not c.props.tls
    v := {"msg": sprintf("connector '%s' reads %s data and does not force TLS", [c.name, t.value]),
          "connector": c, "prop": "tls"}
}

# METADATA
# description: Each view with an output connector has an owner tag.
deny.outputs_have_owner contains v if {                            # S13
    some c in input.output_connectors
    not lineage.rel_has_tag(c.rel, "owner")
    v := {"msg": "a view with an output connector must have an owner tag", "connector": c}
}

# METADATA
# description: Each column of a table with an external input connector has a class tag.
deny.external_inputs_are_classified contains v if {                # S14
    some c in input.input_connectors
    not c.transport in lineage.generated_transports
    some col in input.columns
    col.rel == c.rel
    not lineage.col_has_tag(col.rel, col.col, "class")
    v := {"msg": sprintf("column '%s' comes from connector '%s' and has no class tag", [col.col, c.name]),
          "rel": col.rel, "col": col.col}
}

# Guard: shows each property that the policy check cannot see. The rules above reject these connectors
# when they carry tagged data; this warning tells the author why.
warn.destination_is_static contains v if {
    some c in lineage.connectors
    some prop, reason in c.unknown
    reason in {"secret", "env"}
    v := {"msg": sprintf("property '%s' of connector '%s' is known only at run time", [prop, c.name]),
          "connector": c, "prop": prop}
}
```

| Rule | Scenario | Shape | Facts used |
|---|---|---|---|
| `pii_only_to_approved_sinks` | S10 | Forbid a flow to a sink with a given attribute, with an allow-list of destinations | `flows`, `c.transport`, `c.props.hosts`, `c.props.bucket` |
| `residency_of_outputs`, `residency_of_inputs` | S11 | Attribute consistency between a source and a sink | relation tag `region`, `c.props.region`, `c.props.hosts`, tables in the policy |
| `tls_for_confidential` | S12 | Conditional completeness by lineage, on a connector, with ordered labels | `flows`, tag `sensitivity`, `c.props.tls` |
| `outputs_have_owner` | S13 | Metadata completeness | `output_connectors`, relation tags |
| `external_inputs_are_classified` | S14 | Metadata completeness | `input_connectors.transport`, column tags |
| `destination_is_static` | Guard | Metadata completeness of the configuration | `c.unknown` |
| The data arrived at the declared host. The bucket is in the declared region. A secret has an approved value | | Run-time rule. Not possible | Needs the run-time state |

Variants with the same facts:

| Requirement | Change |
|---|---|
| The rule also covers the HTTP output endpoint, which needs no declared connector | Add a rule with `lineage.is_exposed(f.dst_rel)` in place of `some c in lineage.sinks_of(f.dst_rel)`. Tagged data can then be only in `LOCAL` views. Section 8 |
| One connector with a secret location is accepted | A constant in the policy names it: `reviewed := {["public_orders", "to_warehouse"]}` and `approved_destination(c) if [c.rel, c.name] in reviewed`. The exception is in the policy file, so the review of the policy covers it |
| Sinks are selected by a naming convention or by a label | `startswith(c.name, "partner_")` or `"partner" in c.labels` |
| Only some formats leave the pipeline | `deny` if `not c.format in {"avro", "parquet", ""}` |
| Row influence counts as egress | Use `input.influences` in place of `input.flows` |
| Each connector has an explicit name | `deny` if `startswith(c.name, "unnamed-")` |
| No test source in production | `deny` if `c.transport in lineage.generated_transports` |

Rule shapes that the samples cover:

| Shape | Rule | Facts used |
|---|---|---|
| Metadata completeness, also by lineage | `pii_views_have_owner`, `known_sensitivity` | tags, `flows` |
| Forbid a flow, with aggregation as a barrier | `no_raw_pii_in_public` | `flows.state` |
| Ordered labels | `clearance` | tag values, a rank table |
| Allow-list of sources, layering | `gold_reads_certified` | `depends` |
| Must depend on | `cde_traces_to_authoritative` | `flows`, negation |
| Row influence | `tenant_isolation` | `influences` |
| Quantitative limit | `max_fan_in` | `reads`, `count` |
| Change rule | `contract_columns_stay` | `input.prev` |
| Required transformation | `pan_only_hashed` | `flows.functions` |
| Egress to a connector, residency, encryption in transit | Section 6.1 | Connector arrays |
| Run-time rules (freshness, group size, consent, the real destination of a connection) | Not possible | Needs data values or the run-time state |

## 7. Constants, helper functions and the enum gap

The OPA type checker does not check `enum` values. `f.state == "RAWX"` passes `opa check` and matches nothing, so the rule never gives a violation. This document calls this problem the enum gap. The design makes the gap smaller in four ways.

| # | Measure | What it finds |
|---|---|---|
| 1 | Shape of the document. Each of these pairs is two different arrays: value flow and row influence, relation tags and column tags, input and output connectors | The most common tests need no string constant. A wrong array name is a schema error |
| 2 | The library `data.feldera.lineage` has the constants. The policy writes `lineage.state.raw`, `lineage.unaggregated`, or `lineage.transport.kafka_output`, not `"RAW"` or `"kafka_output"` | A wrong name (`lineage.state.rawx`) is a reference to a missing key of an object with a fixed type. The OPA source shows that the checker reports this as `undefined ref`. Not run (section 15) |
| 3 | Helper functions of the library (`is_view`, `col_has_tag`) | A wrong function name is always a compile error |
| 4 | Policy tests with input from the real compiler (section 11) | A rule that never matches, for any reason |

The library is a Rego file that Feldera ships and versions with the schema. The policy check adds it to each OPA call.

```rego
package feldera.lineage

state := {"raw": "RAW", "derived": "DERIVED", "aggregated": "AGGREGATED"}
unaggregated := {"RAW", "DERIVED"}
kind := {"identity": "D:I", "transformation": "D:T", "aggregation": "D:A", "condition": "I:C",
         "filter": "I:F", "join": "I:J", "group_by": "I:G", "sort": "I:S", "window": "I:W"}

# Indexes are computed one time for each evaluation.
_rel_tags[t.rel][t.tag] contains t.value if some t in input.relation_tags
_col_tags[[t.rel, t.col]][t.tag] contains t.value if some t in input.column_tags
_kind[r.rel] := r.kind if some r in input.relations

rel_has_tag(rel, tag) if _rel_tags[rel][tag]
col_has_tag(rel, col, tag) if _col_tags[[rel, col]][tag]
rel_tag_values(rel, tag) := object.get(object.get(_rel_tags, rel, {}), tag, set())
col_tag_values(rel, col, tag) := object.get(object.get(_col_tags, [rel, col], {}), tag, set())
is_table(rel) if _kind[rel] == "table"
is_view(rel) if _kind[rel] in {"view", "local_view"}
# The HTTP output endpoint can read each table and each view that is not LOCAL.
is_exposed(rel) if _kind[rel] in {"table", "view"}
# also: has_column(rel, col)

# Connectors. Each key of `transport` is equal to its value: the object exists for the name check.
transport := {"kafka_input": "kafka_input", "kafka_output": "kafka_output",
              "delta_table_input": "delta_table_input", "delta_table_output": "delta_table_output",
              "s3_input": "s3_input", "url_input": "url_input", "postgres_output": "postgres_output"}
              # ... one key for each transport of the Feldera version
generated_transports := {"datagen", "nexmark", "clock_input", "empty_input"}   # no external system

_sinks[c.rel] contains c if some c in input.output_connectors
_sources[c.rel] contains c if some c in input.input_connectors

# Lookup by relation with an index. A relation with no connector gives the empty set.
sinks_of(rel) := object.get(_sinks, rel, set())
sources_of(rel) := object.get(_sources, rel, set())
has_connector(rel) if count(sinks_of(rel)) + count(sources_of(rel)) > 0
connectors := array.concat(input.input_connectors, input.output_connectors)
```

The library has no function for connector properties. A rule reads `c.props` and `c.unknown` directly.

Connector names and the enum gap:

| String set | Size | Check in this design |
|---|---|---|
| Direction of a connector | 2 | The array name. No string |
| `transport` | About 30, grows with each release | `lineage.transport.<name>`. A wrong key is a reference to a missing key of a constant object (not run, section 15). A string literal `"kafka_outptu"` passes `opa check` and matches nothing |
| Property name (`c.props.region`) | 6 | A field name of the schema. A wrong name is an error of `opa check` (`undefined ref`), as for all fields of the document |
| Property name as a string (`"prop": "region"` in a violation, `object.get(c.props, "region", ...)`) | 6 | The policy check rejects a wrong `prop` name in a violation. A wrong string in `object.get` gives the default, which is used only in a message |
| Reason of an unknown property (a value of `unknown`) | 3 | String literal. Most rules do not read the reason, because a property that is not in `props` is not approved for each reason |
| Property values (`hosts`, `bucket`, `region`) | Open | No check. An allow-list fails closed: a wrong host in `approved_hosts` gives a violation. A deny-list with a wrong value gives no violation |
| `format` | 5 | String literal. Not in the library in version 1 |

The form of a connector rule decides the direction of the failure, because a reference to an absent property is undefined:

| Form | Example | Unknown property, property that does not apply, new transport, wrong constant |
|---|---|---|
| Negated allow-list | `not c.props.region in approved`, `not c.props.tls`, `not approved_sink(c)` | A violation. Fails closed |
| Comparison | `c.props.region != "eu-west-1"`, `c.props.tls == false` | The rule body is undefined. No violation. Fails open |
| Deny-list | `c.props.region in forbidden` | No violation. Fails open |
| `every` over a list | `every h in c.props.hosts { ... }` as a rule body of `deny` | Undefined when `hosts` is absent. Use it only in a helper rule that a `deny` rule negates (`approved_destination`) |

The reference rules use only the first form. The starter policy and the documentation state this rule. A fixture with a secret reference (section 11) shows that a rule fails closed.

Two gaps stay open:

- A wrong string constant in a policy passes `opa check`.
- Tag names are an open set. The checker does not find `"pi"` in place of `"pii"`.

To close the second gap, a team writes a completeness rule, for example "each table column has a `class` tag" or the rule `known_sensitivity` of section 6.

## 8. Semantics and guarantees

| Topic | Behavior | Class |
|---|---|---|
| Plan node that the lineage does not know | Each output column depends on all input columns with `D:T` | Sound (over-approximation) |
| Scalar function, user-defined function (SQL or Rust) | `D:T` from all arguments. The body is not analyzed. A Rust function is trusted to be a function of its arguments | Sound for flows through arguments |
| User-defined aggregate, `MIN`, `MAX`, `ARRAY_AGG`, window aggregates | Not in the safe list. The flow is `DERIVED` | Sound |
| `DISTINCT`, `UNION`, `INTERSECT`, `EXCEPT` | Not an aggregation. Values are `D:I`. The other inputs are filters | Sound |
| Recursive views | The closure is a fixpoint on a finite graph | Sound |
| Structs, arrays, maps, `VARIANT` | A tag is for the full column. No tags on fields | Sound, coarse |
| Optimized plan | The lineage is from the plan after the optimizer. A dependency that the optimizer removes is not reported | Sound for the program that runs |
| Aggregation as a barrier | Syntactic. `SUM(salary) GROUP BY employee_id` is the raw value. The check does not know group sizes | Best-effort |
| Row influence | Shows that a column is used in a filter or join. Does not show that the predicate is correct | Best-effort |
| Policy evaluation | Rego always terminates. The policy check adds a time limit | Sound |
| Rule that matches nothing because of a wrong constant or tag name | Passes with no message | Limit. Sections 7 and 11 |
| Ad hoc queries on materialized relations | Not seen by the check. `relations.materialized` lets a policy forbid them on tagged data | Out of scope |
| Declared connectors | The set is complete: a persistent connector exists only in the `'connectors'` property of the program. The runtime configuration and the API cannot add one. A change is a new program version, and the policy check runs again | Sound for the set of declared connectors |
| Connector properties | Declared configuration, not the state of the external system. The check does not open a connection. A DNS name can move, a bucket can replicate to a different region, a Kafka topic can be mirrored | Best-effort |
| Property that a secret or environment reference decides | Not in `props`. `unknown` has the reason. The value exists only when the pipeline starts, and can change at each resume with no new compilation. A reference to the property is undefined, and the reference rules treat it as not approved | Sound (fail closed), when rules have the negated allow-list form of section 7 |
| Property that the configuration does not decide (`undetermined`) | The same as unknown. `tls` is `true` only when the configuration forces encryption | Sound for allow-list rules |
| Tags on connectors or on external systems | Not done. A policy states facts about external systems as constants (approved hosts, the region of a host) | Out of scope |
| HTTP output endpoint (`/egress/<relation>`) | Not a declared connector. A client with write permission on the pipeline can open it on a table or on a view that is not `LOCAL`. `lineage.is_exposed` lets a policy forbid tagged data in these relations | Out of scope for connector rules. Covered by a rule on exposed relations |
| HTTP input endpoint (`/ingress/<table>`) | Not a declared connector. A client can write to each table. A rule about the source of a table (S11, S14) covers only the declared connectors | Out of scope |
| Connector state at run time | `paused` and `start_after` are the initial state. The connector API starts and pauses connectors. A paused output connector is still a sink for a policy | Sound |
| Preprocessors and postprocessors of a connector | Not in the document. A postprocessor is user code between the view and the transport | Out of scope |
| Flows between pipelines | The lineage stops at the pipeline boundary. Connector properties name the boundary (topic, table, bucket), but the policy check does not join the output of one pipeline with the input of another | Out of scope |
| Side channels, inference from incremental output, `LATENESS` | Not modeled | Out of scope |

Reasons to treat an unknown property as not approved, and not to skip it:

| Reason | Detail |
|---|---|
| The policy check fails closed in all other cases | A policy error, a timeout and a wrong violation object stop the pipeline (section 5). A rule that gives no violation for a secret location would be the only case that fails open |
| A reference is an easy way to bypass a rule | If the policy check accepted an unknown property, an author could move a forbidden bucket name into a secret and pass the policy check |
| The fix is small | Location fields (host, bucket, region, topic) are not credentials. The author writes them in the program and keeps references for passwords, keys and tokens |
| An exception stays visible | When a location must be a secret (a Postgres URI with a password), the policy names the connector (relation and connector name) in a constant and accepts it. The rule `warn.destination_is_static` lists each such property |

## 9. Pipeline flow

OPA runs in the pipeline-manager, as an `opa` subprocess after the SQL compiler. Reasons:

- The pipeline-manager runs external tools today and owns the step between the SQL and the Rust compilation.
- The SQL compiler stays pure Java.
- The full set of built-in functions and the schema check are available.
- The user runs the same binary in `opa test`, so the results agree.

The security-critical closure stays in the compiler.

```
 pipeline:   program_code                     policy_rego (new)
                  |                                |
                  v                                v
 pipeline-manager writes  program.sql         policy.rego
                  |                                |
                  v                                |
 +------ SQL compiler (Java): sql-to-dbsp program.sql --policyInput policy-input.json ...
 |  annotation scanner       --@ comments with positions
 |  parser, SqlToRelCompiler tables, views, plans; annotation errors
 |  DataLineage              one-hop edges with kind sets, reads
 |                           connectors of each relation: properties, unknowns;
 |                           no credentials (new)
 |  PolicyInput (new)        closure: depends, flows with states, influences, paths
 |                           connector arrays: a flat copy of the lineage connectors
 +------> stderr: messages   Rust code   dataflow.json   policy-input.json
                  |                                |
       SQL errors? --yes--> status SqlError        |
                  | no                             |
                  v                                v
 +------ policy check (new, pipeline-manager), only when policy_rego is not empty ---+
 |  1. opa check --strict -s lineage-input.schema.json  feldera.rego policy.rego     |
 |  2. opa eval  -s ... -d feldera.rego -d policy.rego -i policy-input.json          |
 |               data.policy.deny, data.policy.warn                                  |
 |  3. each violation -> message with span, path and rule                            |
 +-----------------------------------------------------------------------------------+
                  |
       deny result or policy error? --yes--> status SqlError, messages. STOP
                  | no (warn results are warnings)
                  v
 status SqlCompiled --> Rust compilation --> deployment
```

| Topic | Decision |
|---|---|
| Status | A `deny` result uses the existing status `SqlError` with message type `PolicyViolation`. An error in the policy file uses `PolicyError`. No new program status |
| Program version | A change of `policy_rego` increments the program version and starts a new compilation, as a change of `udf_toml` does |
| Safety of the `opa` call | The policy is user code on a shared service. The policy check gives `opa check` and `opa eval` a capabilities file (`--capabilities`) with `allow_net: []` and without `http.send`, `net.lookup_ip_addr`, `opa.runtime` (it returns the environment variables) and the other non-deterministic built-in functions. A policy that calls one of them is a compile error. The subprocess starts with an empty environment, `--timeout`, a memory limit of the operating system (`--timeout` does not limit memory) and a limit for the output size |
| `opa` binary | A pinned release in the Feldera image. Path in the compiler configuration, next to `sql_compiler_path`. If the policy is not empty and the `opa` binary is missing, the result is a system error |
| Older runtime versions | A pipeline can select an older SQL compiler. If it has no `--policyInput` and the policy is not empty, the result is an error |
| Standalone compiler | `sql-to-dbsp --policyInput` writes the document and does not run OPA. A CI job runs `opa eval` on it with the same schema and library |
| Where connector facts are made | In the SQL compiler, in `DataLineage`, from the validated `'connectors'` property of each `CREATE` statement. They are part of the lineage output (`lineage` in `dataflow.json`), and the input document copies them from there. Reasons: there is one source for the policy, the web console and external tools. The compiler has the source positions in the string literal. The standalone compiler and the test fixtures get the same data. The policy check needs no second parser. The pipeline-manager parses the same JSON into the runtime configuration, with no change |
| Order of connector errors | The compiler reports a `'connectors'` value that is not legal JSON as an error before the policy check. The pipeline-manager finds a configuration that does not match its types (`ConnectorGenerationError`) when it builds the program information. The policy check runs after this check, so a policy sees only connectors that the pipeline-manager accepts |
| Secrets in the policy check | The policy check and `opa` get no secret: the document has no credential and no reference text, and the `opa` subprocess has an empty environment. `program.sql` can contain an inline credential, but the policy check does not pass `program.sql` to `opa` |

## 10. Error reporting

One message for each violation, at the location in `program.sql`. The path comes from `flow.path`. Each edge gives the span of its destination column.

```
program.sql:21:8: error: PolicyViolation: [no_raw_pii_in_public] PII reaches a public view and is not aggregated.
'public_orders.contact' contains 'users.email' (DERIVED).
  step 1  program.sql:4:5    users.email has tag 'pii'
  step 2  program.sql:12:49  customers_clean.email copies users.email (D:I)
  step 3  program.sql:21:8   public_orders.contact is computed from customers_clean.email (D:T)
  rule    policy.rego:14     No public view column contains a pii value, unless aggregated.
   21 |        LOWER(c.email) AS contact
      |        ^^^^^^^^^^^^^^^^^^^^^^^^^
```

```
policy.rego:9:5: error: PolicyError: rego_type_error: undefined ref: input.flows[_].stat
  have: "stat"   want (one of): ["dst_col" "dst_rel" "path" "src_col" "src_rel" "state"]
```

A violation with a connector points into the `'connectors'` string literal. The steps show the flow to the view of the connector first.

```
program.sql:31:5: error: PolicyViolation: [residency_of_outputs] data of region 'eu' is written by connector 'to_us_lake' with region 'us-east-1'.
'orders_export.contact' contains 'users.email' (DERIVED).
  step 1  program.sql:2:38   users has tag 'region=eu'
  step 2  program.sql:27:8   orders_export.contact is computed from users.email (D:T)
  step 3  program.sql:31:5   connector orders_export.to_us_lake (delta_table_output)
            region = us-east-1   program.sql:34:9
  rule    policy.rego:52     Data of a table with a region tag is written only to that region.
   34 |         "aws_region": "us-east-1",
      |         ^^^^^^^^^^^^^^^^^^^^^^^^^
```

| Topic | Decision |
|---|---|
| Location | `flow`: the destination column, or the relation name for an influence. `rel` and `col`: that entity. A column with no span (`SELECT *`): the relation name |
| Location of a connector | The `span` of the connector in `connector`: the JSON object of the connector. With `prop`: the span of the configuration field of the property, from `spans`. The compiler computes positions in the `'connectors'` JSON today for its connector warnings (`ConfigReporter.java`, `Utilities.jsonPointerLocation`). The policy check does not know which properties a rule read, so the message lists all properties and unknowns of the connector when the violation has no `prop`, and only the one property when it has `prop` |
| Redaction | The policy check quotes a source line inside the `'connectors'` literal only if it is the line of a field from which a property is derived, and only that field. For all other positions in the literal the message has the position and no source text. The pipeline-manager replaces the `connectors` value with `[REDACTED]` in its own messages today |
| Source in the message | From `flow`, or from `src_rel` and `src_col`. The first tag-carrying step shows the annotation position |
| File | Messages get an optional `file` field (`program.sql` or `policy.rego`), so the web console opens the correct editor |
| Duplicates | One message for each (rule, location, source). The policy check shows a limited number of messages for each rule (default 20). A message gives the total number |
| Warnings | `warn` results use the existing `warning` flag |
| Machine output | The messages are in the program error of the pipeline, as SQL messages are today. Later: SARIF 2.1.0, with the path in `codeFlows` |

## 11. Policy tests

Tests are Rego tests and run with `opa test`. Feldera does not require tests for a policy.

A test needs a realistic `input`. A fixture is a small SQL program with annotations. The real compiler makes the input document from it, so the test uses the real lineage analysis, not a graph that the author built by hand.

```
tests/
  policy_test.rego
  fixtures/
    pii.sql                 small SQL program with --@ annotations
    pii/data.json           generated: the input document of pii.sql
```

| Step | Command |
|---|---|
| Make the documents | `fda policy fixtures tests/fixtures` compiles each `*.sql` and writes `<name>/data.json`. It uses the existing validation path of the pipeline-manager (`/validate_program`, SQL compilation with no Rust compilation), which gets an option to return the input document. With a local compiler: `sql-to-dbsp pii.sql --policyInput pii/data.json --noRust` |
| Run | `fda policy test` gets the schema and the library of the Feldera version and runs `opa test -s lineage-input.schema.json feldera.rego policy.rego tests/`. OPA drops the folder `tests`, uses the subfolders as keys and ignores the file name, so the document is `data.fixtures.pii`. The default time limit of `opa test` is 5 s for each test (`--timeout`) |
| CI | The generated documents can be committed. Then CI needs only `opa`. A job that generates them again finds a change of the lineage in a new Feldera version |

```sql
-- tests/fixtures/pii.sql
CREATE TABLE users (id BIGINT, email VARCHAR);   --@ users.email: pii
CREATE VIEW public_emails AS SELECT email FROM users;
CREATE VIEW public_counts AS SELECT COUNT(email) AS n FROM users;
CREATE VIEW public_mixed  AS
    SELECT CONCAT(email, CAST(COUNT(email) AS VARCHAR)) AS x FROM users GROUP BY email;
```

```rego
package policy_test

import data.fixtures
import data.policy

denied(rule, rel) if {
    some v in policy.deny[rule]
    v.flow.dst_rel == rel
}

test_copy_is_denied if denied("no_raw_pii_in_public", "public_emails") with input as fixtures.pii

test_count_is_allowed if not denied("no_raw_pii_in_public", "public_counts") with input as fixtures.pii

# Fails on this branch until the lineage keeps all kinds of parallel paths (section 13, G1).
test_mixed_is_denied if denied("no_raw_pii_in_public", "public_mixed") with input as fixtures.pii
```

Connector rules use the same fixtures. A fixture program declares connectors with the real `WITH ('connectors' = ...)` syntax, so the test covers the derivation of the properties. The compilation does not open a connection and resolves no reference, so a fixture can name a host or a secret that does not exist.

```sql
-- tests/fixtures/egress.sql
CREATE TABLE users (id BIGINT, email VARCHAR);   --@ users.email: pii
CREATE VIEW to_partner
WITH ('connectors' = '[
  {"name": "ok",  "transport": {"name": "kafka_output", "config": {
      "bootstrap.servers": "broker-1.eu.example.com:9093", "topic": "out", "security.protocol": "SSL"}},
   "format": {"name": "json"}},
  {"name": "bad", "transport": {"name": "kafka_output", "config": {
      "bootstrap.servers": "${secret:kubernetes:partner/brokers}", "topic": "out"}},
   "format": {"name": "json"}}
]')
AS SELECT email FROM users;
```

```rego
denied_connectors(rule) := {v.connector.name | some v in object.get(policy.deny, rule, set())}

# The connector with a secret host is denied. The connector with an approved host is not.
test_secret_host_is_denied if {
    denied_connectors("pii_only_to_approved_sinks") == {"bad"} with input as fixtures.egress
}
```

| Topic | Rule |
|---|---|
| Generated documents in a repository | The document has no credential and no reference text. `program.sql` of a fixture must not have a real credential |
| Unknown properties | Each policy with connector rules has one fixture with a secret reference in a location field. It shows that the rule fails closed |
| Library | The Feldera repository has `opa test` cases for the connector functions of the library, with one fixture for each transport |

Standard OPA tools apply with no change: `opa test --coverage` shows rules that no test reaches, `opa fmt` formats, Regal (linter and language server of the OPA organization) lints. Regal has no rule for input schemas. The schema check is `opa check -s`.

## 12. Web console and API changes

| Area | Change |
|---|---|
| Pipeline API | New string field `policy_rego` in the create, replace and patch bodies and in the pipeline type. Default empty |
| Messages | `SqlCompilerMessage` gets an optional `file` field. New message types `PolicyViolation`, `PolicyError` |
| Validation endpoint | Option to return the input document (for fixtures and for external tools) |
| `fda` | `--policy <file>` on create and update, and the commands `fda policy fixtures` and `fda policy test` |
| Python SDK | `policy_rego` parameter of `PipelineBuilder` |
| Web console, editor | A tab `policy.rego` next to `udf.rs` and `udf.toml`. A message opens the file of its `file` field |
| Web console, Data Lineage tab | Tags on relation and column nodes. Later: highlight of the path of a violation. Connectors from the lineage output on the relation node of their table or view: name, transport, known properties, unknown properties. This covers source tables and sink views. A click opens the span of the connector in the editor. Later: connectors as separate nodes at the pipeline boundary |
| `dataflow.json` | Relations in `lineage` get `tags`, `column_tags` and `connectors` (section 4.2). The OpenAPI schema of `Lineage` gets the new types. Old clients ignore the new fields. A program that was compiled before this change has no `connectors` |
| Documentation | Annotation syntax, input document reference (generated from the schema), the library, the reference rules as a starter policy, the property derivation for each transport on the connector pages |

## 13. Prerequisites and phases

Lineage defects on this branch that a policy cannot accept:

| # | Defect | Evidence | Effect | Fix |
|---|---|---|---|---|
| G1 | Parallel paths between two columns merge to one kind | `Sources.add`, `DataLineage.java:107` keeps the stronger kind. `CONCAT(ssn, COUNT(ssn))` gives only `D:A` | A raw value passes as aggregated. Unsound | Keep the set of kinds for each pair |
| G2 | A view that reads no column of a relation has no edge to it | `aggregate`, `DataLineage.java:469`: `COUNT(*)` has no argument | `reads` and `depends` are incomplete | A read fact for each scan |
| G3 | The aggregate function is not recorded | An edge is (relation, column, kind) | `MAX` and `ARRAY_AGG` count as aggregation | The compiler gives `D:A` only to functions of the safe list when it computes the state |
| G4 | Window aggregates are `D:A` | `windowCallKind`, `DataLineage.java:641` | `SUM(x) OVER (PARTITION BY pk)` is the raw value | Window aggregates are not a barrier |
| G5 | Scalar functions are not recorded | All calls compose to `D:T` | "Only through a hash" cannot be checked | `functions` on edges and flows (phase 2) |

| Phase | Scope | Scenarios |
|---|---|---|
| 0 Base | G1, G2, safe aggregate list (G3, G4). Each with a test that fails first. Confirm the OPA facts of section 15 with a prototype | |
| 1 First version | Annotation scanner and resolution. `--policyInput`, schema, library. Connectors in the lineage output and in the input document, with `transport`, `format`, labels, reference counters, and the properties of the Kafka, Delta Lake, S3, URL and Postgres transports. All other transports give `undetermined`. Policy check with `opa check` and `opa eval`, capabilities file, `deny` and `warn`. Messages with span, path and file. Field `policy_rego` in the API, `fda`, Python SDK, web console tab. `fda policy fixtures` and `fda policy test`. Tags and connectors in `dataflow.json` and in the Data Lineage tab | S1 to S7, S10 to S14 |
| 2 Declassification | G5: `functions` on edges and flows. Path highlight in the web console. Property derivation for the remaining transports | S9 |
| 3 Versions and scale | `input.prev` from the last deployed program. A policy set for a tenant, applied to all its pipelines. SARIF export | S8 |

## 14. Code entry points

| Step | File | Change |
|---|---|---|
| Compiler option | `sql-to-dbsp-compiler/SQL-compiler/src/main/java/org/dbsp/sqlCompiler/compiler/CompilerOptions.java:194` (near `--dataflow`) | `--policyInput <file>` |
| Annotation scan | New `.../compiler/frontend/parser/AnnotationScanner.java`, called from `.../sqlCompiler/CompilerMain.java:171` (after `setEntireInput`) | The generated parser skips line comments (`SINGLE_LINE_COMMENT` is a `SKIP` token), so this is a separate pass over the text |
| Resolution | `.../compiler/frontend/calciteCompiler/DataLineage.java:173` (`nameSpan`), `:183` (`columnSpans`) | Attach annotations by span. Report errors through `IErrorReporter.reportProblem` |
| Lineage fixes | `DataLineage.java:107` (`Sources.add`), `:380` (`analyzeNode`), `:469` (`aggregate`), `:492` (`window`), `:641` (`windowCallKind`) | G1 to G4. Split the computation from `writeJson` (`:244`) |
| Input document | New `.../frontend/calciteCompiler/PolicyInput.java`, written in `CompilerMain.java` before `getFinalCircuit` (`:185`). `DBSPCompiler.java:203` (`getDataflow`) shows the lineage call | Closure, flow states, influences, paths, JSON |
| Connector facts | New `.../frontend/connectors/ConnectorFacts.java`, next to `ConnectorValidator.java` (the `switch` on `transport.name`, `:222`). Positions with `Utilities.jsonPointerLocation` (`Utilities.java:311`), as in `ConfigReporter.java`. `SqlToRelCompiler.java:2290` (`validateConnectorsProperty`) validates the property first | Derive properties and unknowns for each transport, with positions. Count references. Reference test: a string that starts with `${secret:` or `${env:` and ends with `}`, the rule of `crates/feldera-types/src/secret_ref.rs:211` |
| Connectors in the lineage | `DataLineage.java:141` (constructor: it has each `CreateRelationStatement`, and `getProperties()` gives the `connectors` value with its position, as in `IHasSchema.java:68`), record `Relation` (`:132`), `writeJson` (`:264`, the relation object), `CreateRelationStatement.java:81` (`getProperties`) | A `connectors` list on each `Relation`, made with `ConnectorFacts` and written in the relation object |
| Lineage types | `crates/ir/src/lineage.rs:30` (`LineageRelation`) | `connectors: Vec<LineageConnector>` with `skip_serializing_if`. `LineageConnector` with named fields: `props: LineageConnectorProps` (six optional fields, omitted when `None`), and `unknown` and `spans` as maps. A derived OpenAPI schema and a round-trip test. The JSON Schema of the input document uses the same types plus `rel` |
| Connector names | `crates/pipeline-manager/src/db/types/program.rs:758` (`determine_connector_endpoint_names`) | The compiler uses the same rule `unnamed-<index>`. A test compares the names of the document with the endpoint names of the program information |
| Contract types | New `crates/ir/src/policy_input.rs`, next to `crates/ir/src/lineage.rs` | Serde types of the document. The JSON Schema is generated from them, and a snapshot test checks it |
| Tags in the IR | `crates/ir/src/lineage.rs` (`LineageRelation`) | `tags`, `column_tags` |
| Pipeline field | `crates/pipeline-manager/src/db/types/pipeline.rs:271` and `:346`, version comment at `:333`, new migration after `migrations/V38__staged_program.sql` | `policy_rego` |
| API | `crates/pipeline-manager/src/api/endpoints/pipeline_management.rs:114` | Field in the request bodies and in `openapi.json` |
| Compiler call | `crates/pipeline-manager/src/compiler/sql_compiler.rs:743` (writes `program.sql`), `:801` (arguments) | Write `policy.rego`. Add `--policyInput` |
| Policy check | New `crates/pipeline-manager/src/compiler/policy_check.rs`, called in `perform_sql_compilation` (`sql_compiler.rs:665`) after the messages are read (`:933`) and after `generate_program_info` accepts the connectors (`:1026`), before the result is returned for status `SqlCompiled` | `opa` calls, result check, messages |
| Messages | `crates/pipeline-manager/src/db/types/program.rs:106` (`SqlCompilerMessage`) | Optional `file` |
| Configuration | `crates/pipeline-manager/src/config.rs:1974` (`sql_compiler_path`) | `opa_path`. `deploy/Dockerfile` adds the binary |
| Validation path | `sql_compiler.rs:1087` (`validate_program`) | Return the input document on request |
| Clients | `crates/fda/src/cli.rs:638`, `python/feldera/pipeline_builder.py:35`, `js-packages/web-console/src/lib/components/lineage/RelationNode.svelte` and `js-packages/web-console/src/lib/functions/lineage/graph.ts` | Field, commands, editor tab, tags, connectors on relation nodes |
| Tests | `SQL-compiler/src/test/java/org/dbsp/sqlCompiler/compiler/sql/MetadataTests.java` | Scanner, resolution, lineage fixes, document golden files. Connector facts for each transport. A test that no credential field and no reference text is in the document. The reference rules run in an `opa test` job |

## 15. Open questions

| # | Question | Default |
|---|---|---|
| Q1 | OPA facts that a prototype must run before phase 1. Confirmed in the documentation or source, not run: (a) `deny.<rule_id> contains v if` (OPA 0.46 and later), (b) capabilities for `opa check` and `opa eval`, (c) `tests/fixtures/pii/data.json` is loaded as `data.fixtures.pii` (the folder on the command line is dropped, the file name is not used). Not confirmed: (d) `opa check` reports a wrong key of a constant object of the library, (e) a rule id with no violation is an empty set or is absent | The policy check and the test helper of section 11 accept an absent rule id. If the constant check fails: measure 2 of section 7 is a convention only |
| Q2 | Size of `flows` and `influences` for a large program (500 views). The closure can be quadratic in the number of columns | Measure in phase 0. Fallback: emit flows only from table columns and from tagged columns |
| Q3 | Is the input document a public, versioned contract from the first release? | Yes, with `schema_version`. `path` is marked internal |
| Q4 | Must a tenant be able to make a policy mandatory for all its pipelines? | Phase 3 |
| Q5 | Exceptions (waivers) for one view: a tag such as `--@ waiver=TICKET-1` that the policy reads, or a list in the policy file? | A tag, and each rule decides if it accepts it. A `warn` rule reports each waiver so it stays visible |
| Q6 | Is a Rust user-defined function trusted as a hash or mask function when a policy names it (phase 2)? | Yes. The policy author is responsible |
| Q7 | Block comments (`/*@ ... */`) for long tag lists? | No |
| Q8 | Do policy tests also run in the web console? | No. `fda` and CI only |
| Q9 | Letter case of `rel` and `col` in the input document. A test such as `startswith(f.dst_rel, "public_")` depends on it | The canonical name of the compiler, the same as in `dataflow.json`. To be stated in the reference |
| Q10 | Is the `opa` binary acceptable in the Feldera image (Apache-2.0, static binary, one more component to patch)? | Yes |
| Q11 | Which transport fields give each property. The table of section 4.1 has examples from the configuration types (`crates/feldera-types/src/transport/`). Not confirmed: the region key of the object store options of Delta Lake and Iceberg, the Postgres `sslmode` values, and the Kafka default for `security.protocol` | Phase 1 fixes the table for five transports, with a test for each. A field that is not confirmed gives `undetermined` |
| Q12 | Do the positions in the `'connectors'` literal stay correct when the SQL string has an escaped quote (`''`) or has many lines? The compiler uses these positions for warnings today. The case with an escape was not tested | Test in phase 1. If a position is wrong, the message uses the span of the full property value |
| Q13 | Must the document show that a credential field has an inline value (not a reference)? It permits the rule "each credential is a secret reference". The list of credential fields is in the Rust types (`visit_credentials`), not in the compiler | Not in version 1. Later: a boolean `inline_credentials` |
| Q14 | Is a transport field that is not in the property table necessary for policies (Delta Lake `mode`, Kafka `acks`)? | No. A new key gets a row in the table and a new schema version |
| Q15 | The compiler validator and the runtime types do not agree on some transport names (`null` and `null_output`, `empty` and `empty_input`, `clock` and `clock_input`). Which name is in `transport`? | The name as written in the program. The library has the names of the runtime types. To be confirmed with a compilation |
| Q16 | Rego and checker behavior of the connector rules that is not run: (a) `not c.props.tls` and `not c.props.region in approved` are true for an absent key, (b) `every` over an undefined list is undefined, (c) `some prop, reason in c.unknown` iterates an object, (d) `object.get(policy.deny, rule, set())` in the test, (e) a set of objects as the value of an index (`_sinks`), (f) `opa check` accepts a reference to a field that is in `properties` and reports a field that is not (`c.props.regoin`) for a nested object | A prototype runs them with the facts of Q1. If the nested check fails, `props` gets a library function with a constant object of names |
| Q17 | Does the OPA type checker read `additionalProperties` with a schema, so that an object keyed by relation and connector name (`input.sinks[rel][name]`) keeps the field check? | Not assumed. Connectors are arrays. If a prototype confirms it, a keyed index can be added later with no change of the arrays |

## 16. Compared with existing policy engines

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
| The OPA ecosystem | `opa test`, `opa fmt`, coverage, Regal [24], editor support, and the Rego skills that platform and security teams have from Kubernetes and Terraform checks |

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
| This design | Annotations in SQL comments. Rego policies over column lineage with edge kinds, flow states and connector facts | After the SQL compilation, before the Rust compilation | Yes | The whole program: all views and connectors together | This document |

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
| A check of rule constants: a wrong state or tag string passes | Typed policy languages |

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
23. OPA type checker and schemas: https://www.openpolicyagent.org/docs/cli , https://github.com/open-policy-agent/opa/issues/3796
24. Regal: https://github.com/open-policy-agent/regal
