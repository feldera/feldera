# Data lineage requirements: design considerations

Status: design considerations, revision 4. No production code is changed.
Branch: `data-lineage`. Date: 2026-12-18.

| Revision | Change |
|---|---|
| 1 | Rule language fitted to one example (PII to `public_` views) |
| 2 | Started from the rule shapes used in practice (section 1.2). General rule language |
| 3 | Roc evaluated with a platform |
| 4 | Decision by the user: policies are SQL over the lineage catalog, in a separate pipeline file from the first version. Roc is a recorded finding (section 5.8, appendix A). Rego compared with Roc (section 5.9). SQL improvements from the comparison (section 5.3). Research from earlier revisions is kept in appendices A to C |

## 0. Summary

| Question | Decision or recommendation |
|---|---|
| 1. Where are requirements written? | Decided: in a separate pipeline file, `policy.sql`, next to `udf.rs` and `udf.toml`, from the first version. Not in the program SQL, not in comments. A tenant-level policy set with the same format comes later. |
| 2. How are tables and columns annotated? | Decided: in the program SQL, with a `TAG (...)` clause with an optional value: as a column attribute, as a table or view clause, and as a standalone statement `TAG relation.column (...)`. Tags carry all governance metadata (classification, owner, retention, region, certification). |
| 3. What can a requirement express? | Decided: a policy is a SQL query over a lineage catalog that the compiler supplies (section 5.1). Each result row is a violation. This covers 13 of the 14 rule shapes in practice. The last one needs run-time data. |
| SQL ergonomics | Helper views in the catalog and user views in the policy file (reuse). A result with the column names of `flows` is a violation with a path (`SELECT f.*`). The compiler checks literals for `state` and `kind`. Policy tests run the real compiler on a small SQL program. Section 5.3. |
| Short forms (`FORBID FLOW`, `REQUIRE ...`) | A readability layer for reviewers, not the answer to verbosity. Not in version 1. |
| Architecture | The compiler gets the policy file as a second input (`--policy`). It computes the lineage (`DataLineage.java`), derives the closure with flow states, exposes both as in-memory relations, evaluates the policy queries, and reports rows as errors with source spans and a flow path, before circuit generation. The same facts go into `dataflow.json` for external tools. |
| Other languages | Roc and Rego are possible later as external engines over `dataflow.json`. If one is added, Rego has the lower cost (section 5.9). |
| Version 1 | Lineage fixes G1, G2, G6. Tags. The lineage catalog with helper views. `policy.sql` as a pipeline file. `CREATE POLICY ... AS SELECT` and `CREATE VIEW` in the policy file. Literal check. Violation report. Golden-file policy tests. A short spike first decides if Calcite's built-in executor can evaluate the queries in the compiler (section 7.2). |

## 1. Problem, scenarios and rule shapes

A user declares facts about data (tags) and requirements about the dataflow (policies). The compiler must reject a program that breaks a requirement, before the Rust compilation starts, and must show why.

### 1.1 Scenarios

The scenarios come from different rule shapes. The user's PII example is S2.

| # | Domain | Requirement | Shape (1.2) |
|---|---|---|---|
| S1 | Stewardship | Each view that contains data from a `pii` column has an `owner` tag | T2 |
| S2 | Privacy | No column of a view with name `public_%` contains a `pii` value, unless the value is aggregated | T4, T5 |
| S3 | Classification | A view cannot contain data with a `sensitivity` above its declared `clearance` (public < internal < confidential < restricted) | T3 |
| S4 | Certified sources | A view with tag `tier = 'gold'` reads, directly or indirectly, only tables with tag `certified` | T7 |
| S5 | BCBS 239 traceability | Each view column with tag `cde` (critical data element) traces to a table with tag `authoritative` | T8 |
| S6 | Tenant isolation | Each view with an output connector that reads a `tenant_scoped` table is constrained by the `tenant_key` column of that table | T13 |
| S7 | Complexity | No view reads more than 8 relations | T11 |
| S8 | Contract stability | A column of a view with tag `contract` is not removed between two versions of the program | T12 |
| S9 | Residency | A view with tag `region = X` reads only tables with `region = X` | T9 |
| S10 | PCI DSS scope | A `pan` column reaches a view outside the cardholder data environment only through a hash or truncation function | T5 |

### 1.2 Rule shapes used in practice

Sources: compliance texts and the rules that practitioners derive from them, the rule sets of open-source tools (dbt-project-evaluator, dbt-checkpoint, dbt-bouncer), governance products, and research systems (LEGALEASE, PrivGuard, Meta Policy Zones, PBAC). Section 10 has the URLs.

| # | Shape | Definition | Examples | Where it is used today |
|---|---|---|---|---|
| T1 | Metadata completeness | A node of a given kind has given attributes | Each table has an owner. Each `pii` column has a retention | Common: dbt-checkpoint `check-model-has-meta-keys`, DataHub Metadata Tests, OpenMetadata workflows |
| T2 | Conditional completeness by lineage | A node downstream of a label has given attributes | Downstream of PII has an owner. A CDE has quality rules (BCBS 239) | Occasional: usually emulated by tag propagation followed by T1 |
| T3 | Label propagation with an order | The label of a derived node is the most restrictive label of its inputs. A rule compares it with a limit | Purview "most restrictive is chosen". Snowflake `ON_CONFLICT = ALLOWED_VALUES_SEQUENCE`. Meta "equal or stricter" | Common as propagation (Snowflake, Databricks, Purview, Atlas, Atlan, OpenMetadata). Rare as a check |
| T4 | Forbid flow | No path from a labelled source to a sink with a given attribute | GDPR Art. 9 data to an advertising sink. Personal data to a sink outside the EEA | Rare in products. Core of LEGALEASE and Meta Policy Zones |
| T5 | Required transformation on the path | A flow is permitted only through a given step | PAN hashed or truncated (PCI DSS 3.4, 3.5). HIPAA Safe Harbor redaction. Aggregation before release | Rare: LEGALEASE typestate (`IPAddress:Truncated`), PrivGuard `REDACT`, Meta reclassification, Atlas blocked edge |
| T6 | Purpose compatibility | The purpose of a consumer is in the permitted set of each source | GDPR Art. 5(1)(b). CCPA sale and share | Rare: Meta, LEGALEASE, PrivGuard. Immuta at access time |
| T7 | Allow-list of sources | A node depends only on sources in a given set | Marts read only staging and intermediate. A regulatory report reads only golden sources | Occasional: dbt-bouncer `check_lineage_permitted_upstream_models`, dbt-project-evaluator layer rules |
| T8 | Must depend on (coverage) | Each node of a given kind traces to a node with a given attribute | A CDE traces to an authoritative source. Each copy of a subject key is known (GDPR Art. 17) | Occasional: lineage reports and manual review |
| T9 | Attribute consistency along edges | An attribute is equal, or not weaker, across an edge | `check-column-desc-are-same`. Region is equal at both ends. Retention of a copy is not longer than the source | Occasional |
| T10 | Structure and layering | The kind or name of a node constrains its parents or children | `fct_staging_dependent_on_staging`, `fct_direct_join_to_source`, `fct_rejoining_of_upstream_concepts` | Common in dbt tools |
| T11 | Quantitative limits | A count on a node or path is below a limit | Fan-out at most 3, joins at most 7, chained views at most 5 (dbt-project-evaluator defaults) | Common: dbt-project-evaluator, dbt-bouncer |
| T12 | Change rules | A comparison of two versions of the graph classifies the change | A contracted column is removed or changes type (dbt contracts). A `WHERE` change is breaking (SQLMesh). A new flow from PII appears | Common: dbt, SQLMesh, Datafold, Recce |
| T13 | Row-influence rules | The rule is about filter, join and group edges, not value flow | A tenant filter is present. An opt-out filter is present (CCPA). A public view groups PII | Rare: PrivGuard `FILTER`. Absent in catalog products |
| T14 | Run-time rules | The rule needs data values or time | Freshness, minimum group size, differential privacy budget, consent of each row | Common in observability tools. Not static |

What is used most: T1, T3 (as propagation), T10, T11 and T12 are the rules that teams run in CI today. T4, T5, T6 and T13 are what the regulations ask for. Products approximate them with "propagate a tag, then mask on read", and only research systems check them as flows. A compiler with column lineage and edge kinds can check them directly. The same catalog also covers the shapes that teams run in CI.

### 1.3 Lineage facts for each shape, and support in Feldera today

| Shape | Facts it needs | Support on this branch |
|---|---|---|
| T1 | Tags on one node | No tags yet. No lineage needed |
| T2 | Transitive closure, tags | Closure is not computed (lineage is one hop). Needs tags |
| T3 | Closure, ordered tag values | Needs tags with ordered values |
| T4 | Closure by edge class (value or row), tags on sinks | Edge kinds exist. Needs G1 for value flow, G2 for row flow |
| T5 | Path contents: edge kinds and function names | Kinds exist. Needs G1, G3, G4, G5 |
| T6 | Closure, set-valued tags | Same as T4 |
| T7 | Direct and transitive reads | Needs G2 (a view that reads no column has no edge) |
| T8 | Closure, negation | Same as T2 |
| T9 | Direct reads, tag values | Needs G2 |
| T10 | Relation names and kinds, direct reads | Names and kinds exist. Needs G2 |
| T11 | Counts of reads, of edges by kind, path length | Reads need G2. The join count of a plan is not in the lineage |
| T12 | Two versions of the lineage | Not available. The compiler sees one program |
| T13 | Row edges with kinds, for each relation | `rows` exists for one hop. Proves that a column is used in a filter or join, not that the predicate is correct |
| T14 | Run-time data | Out of scope for a compiler. Section 3.6 gives the options |

G1 to G6 are the gaps of section 3.4.

## 2. What exists today

| Item | Location | Notes |
|---|---|---|
| Lineage computation | `sql-to-dbsp-compiler/SQL-compiler/src/main/java/org/dbsp/sqlCompiler/compiler/frontend/calciteCompiler/DataLineage.java` | Its own walk over the optimized Calcite `RelNode` plan of each view (`analyzeNode`, line 380). It does not use `RelMetadataQuery`. |
| Edge kinds | `DataLineage.java:72` `Kind` | Value kinds `D:I`, `D:T`, `D:A`. Row kinds `I:F`, `I:J`, `I:G`, `I:S`, `I:W`. `I:C` (CASE condition) is stored with the column edges. |
| One hop | `DataLineage.java:421` `scan` | A view refers only to the relations that its plan scans. A transitive closure is the work of the consumer. |
| Output | `DBSPCompiler.java:204` `getDataflow` | Only when the compiler has the `--dataflow` argument. Key `lineage` in `dataflow.json`. |
| Rust types | `crates/ir/src/lineage.rs` | `Lineage { relations, columns, rows }`, `LineageEdge(relation, column, kind)`, `LineageSpan`. |
| Tests | `SQL-compiler/src/test/java/org/dbsp/sqlCompiler/compiler/sql/MetadataTests.java:224` | `dataflowLineage`, `dataflowLineageSpans`. `visitors/outer/LineageTests.java` tests a different analysis (`visitors/outer/Lineage.java`, value identity on the DBSP circuit for `--correlatedColumns`). |
| Table and view properties | `SQL-compiler/src/main/codegen/includes/ddl.ftl:174` `KeyValueList` | `WITH ('key' = 'value', ...)`, string to string. Unknown keys are compilation errors (`SqlToRelCompiler.java:2242` and `:2469`). |
| Column attributes | `ddl.ftl:77` `ColumnAttribute` | Only `PRIMARY KEY`, `FOREIGN KEY REFERENCES`, `LATENESS`, `DEFAULT`. There are no column-level properties. |
| View column annotation precedent | `ddl.ftl:104` `LatenessStatement` | Standalone statement `LATENESS view.column expr`. |
| Comments | Calcite parser | The parser discards comments. They are not in the `SqlNode` tree. |
| Errors and warnings | `compiler/IErrorReporter.java`, `compiler/errors/CompilerMessages.java` | `reportProblem(range, warning, continuation, errorType, message)`. A continuation message adds a second source position to the same problem. JSON output with `-je`. |
| Pipeline program files | `crates/pipeline-manager/src/db/types/pipeline.rs:271` | `program_code`, `udf_rust`, `udf_toml`, plus `program_config`. |
| Compiler invocation | `crates/pipeline-manager/src/compiler/sql_compiler.rs:793` | One SQL file, `-js`, `--dataflow`, `-i`, `-je`, `--alltables`, `--ignoreOrder`. Messages become `SqlCompilerMessage` (`db/types/program.rs:106`). |

## 3. Semantics

### 3.1 The lineage graph

```
node  = (relation, column)            a column of a table or view
        (relation)                    the row set of a table or view
value edge  src column -> dst column  kinds D:I, D:T, D:A
row edge    src column -> dst relation kinds I:F, I:J, I:G, I:S, I:W
cond edge   src column -> dst column  kind I:C
```

The compiler computes one hop for each view. The policy pass computes the closure over all views of the program. Recursive views give cycles. The closure is a fixpoint on a finite graph and always terminates.

### 3.2 Flow state of a path

The check uses the vocabulary of static taint tools: source, sink, barrier (sanitizer), flow state.

| Term | Meaning here |
|---|---|
| Source | Columns that a selector gives, for example "columns with tag `pii`" |
| Sink | Columns or relations that a selector gives, for example "columns of views with name `public_%`" |
| Flow state | The most protective step on a path, see the table below |
| Barrier | A step that the rule accepts as declassification: an aggregation, or an approved function |

| State of a path | Definition | Example | Disclosure |
|---|---|---|---|
| RAW | All edges are `D:I` | `SELECT email` | Full value |
| DERIVED | Only `D:I` and `D:T`, at least one `D:T` | `SELECT UPPER(email)` | Possibly the full value |
| AGGREGATED | Only value edges, at least one `D:A` | `SELECT COUNT(email)` | Aggregate of many rows |
| MASKED | Passes through an approved function | `SELECT SHA256(email)` | As good as the function. Which functions are approved is a decision of each rule, so the catalog stores the functions on the path (`flows.functions`, section 5.1) and not this state |
| INFLUENCE | At least one row edge or `I:C` edge | `WHERE email LIKE '%@x.com'` | Implicit flow: some bits |

Rules to combine:

| Operation | Rule | Reason |
|---|---|---|
| Along one path | The most protective step wins (INFLUENCE > MASKED > AGGREGATED > DERIVED > RAW) | An aggregate of a copy is an aggregate |
| Across paths between the same two columns | Keep all states. A rule fails if one forbidden path exists | A column that is `ssn || COUNT(ssn)` contains the raw value |

Definition for scenario S2: a view column "contains unaggregated information" from source column `c` when a path from `c` to that column exists with state RAW or DERIVED.

Regular path form: with `V = D:I | D:T`, the rule "FORBID VALUE FLOW ... UNLESS AGGREGATED" forbids paths that match `V+`. The rule "FORBID ANY FLOW" forbids paths that match `(any edge)+`. A product of the graph with a small automaton decides each rule in time linear in edges times states.

### 3.3 Value flow and row influence

Two flow scopes, selected in the rule:

| Scope | Edges that count | What it catches | What it permits |
|---|---|---|---|
| VALUE FLOW (default) | `D:I`, `D:T`, and `D:A` when the rule has no aggregation barrier | PII values in output columns | `SELECT COUNT(*) ... WHERE ssn = '123'`, joins on `user_id` |
| ANY FLOW | All value, row and condition edges, transitively | Also filters, join keys, group keys, sort keys, window keys, CASE conditions | Nothing that depends on the source |

VALUE FLOW follows Denning's explicit flows. ANY FLOW adds implicit flows. Snowflake projection policies have the same split: the column cannot be in the output but can be in WHERE and JOIN.

Row influence is transitive across views: if view `a` filters on `ssn` and view `b` reads `a`, then all columns of `b` have INFLUENCE from `ssn`.

### 3.4 Gaps in the current lineage that the policy needs closed

These are facts about the code on this branch. They do not matter for the diagram in the web console. They matter for a security check.

| # | Gap | Evidence | Effect on a policy | Fix |
|---|---|---|---|---|
| G1 | Parallel paths merge to the strongest kind | `Sources.add`, `DataLineage.java:107`: merge keeps the higher ordinal. `SELECT CONCAT(ssn, COUNT(ssn)) FROM t GROUP BY ssn` gives only `D:A` for `ssn` | Raw PII passes "UNLESS AGGREGATED". Unsound | Keep the set of kinds for each (source, destination) pair. The JSON format already permits more than one edge for a pair |
| G2 | A view that reads no column of a relation has no edge to it | `aggregate`, line 469: `COUNT(*)` has an empty argument list. `SELECT COUNT(*) FROM a` has no edge to `a` | Row influence of `a` does not reach the reader. ANY FLOW is unsound. Allow-list and structure rules (T7, T10) cannot see the read | Add a relation-level "reads" edge for each `TableScan` |
| G3 | Aggregate function is not recorded | Edge is `(relation, column, kind)` only | `MIN`, `MAX`, `ARRAY_AGG`, `ARG_MAX` and user-defined aggregates return raw values but count as AGGREGATED | Record the aggregate function on `D:A` edges, or a sub-kind "value-preserving aggregate" |
| G4 | Window aggregates are `D:A` | `windowCallKind`, line 641 | `SUM(x) OVER (PARTITION BY pk)` is the raw value | Mark window aggregation as a different sub-kind. Default: not a barrier |
| G5 | Scalar function is not recorded | `visitExpression` composes all calls to `D:T` | "UNLESS THROUGH FUNCTION (SHA256)" cannot be checked | Record, for each value edge, the approved functions that are on every expression path from the input reference to the output (dominating calls) |
| G6 | Lineage runs only with `--dataflow` | `DBSPCompiler.java:204` | The CLI compiler without `--dataflow` does not check | Compute lineage when the program has policies |

These gaps affect all rule shapes that use `flows`, `reads` or `depends` (section 1.3), not only flow rules. G1, G2 and G6 are prerequisites of version 1. G3 and G4 are necessary for a safe default of AGGREGATED. Until they are fixed, version 1 can use a fixed allow-list: `COUNT`, `SUM`, `AVG`, `STDDEV`, and no window functions. G5 is for the phase with approved functions.

### 3.5 Sound, best-effort and out of scope

| Topic | Behavior | Class |
|---|---|---|
| Unknown plan node | Each output column depends on all input columns with `D:T` (`unknown`, line 409) | Sound (over-approximation) |
| Scalar UDF (SQL or Rust) | `D:T` from all arguments. The body is not analyzed. A Rust UDF is trusted to be a function of its arguments | Sound for flows through arguments |
| User-defined aggregate | `D:A`. Not a barrier unless the rule lists it | Sound after G3 |
| DISTINCT | An `Aggregate` with no calls: keys are `D:I` plus `I:G`. Not an aggregation barrier | Sound |
| UNION, INTERSECT, EXCEPT | Values `D:I` from the first or all inputs. Other inputs are `I:F` | Sound |
| Recursive views | The scan of the declaration maps to the view itself. The closure handles the cycle | Sound |
| Structs, arrays, maps, VARIANT | A tag covers the whole column. No field-level tags | Sound, coarse |
| Optimized plan | Lineage is from the plan after the Calcite optimizer. A dependency that the optimizer removes (`WHERE ssn = ssn`) is not reported | Sound for the program that runs |
| Aggregation as a barrier | Syntactic. `SUM(salary) GROUP BY employee_id` is the raw value. The check cannot know group sizes | Best-effort. See 3.6 |
| Row influence through LATENESS and `emit_final` | A lateness column decides which rows are dropped. Lineage has no edge for it | Gap, low risk. Document it |
| Ad hoc queries | A materialized table or view can be queried at run time. The compile-time check does not see these queries | Out of scope. A later rule can forbid `materialized` on tagged tables |
| Output connectors on non-matching views | The sink selector decides. A view named `internal_x` with a Kafka connector is not checked by a `public_%` rule | By design. Recommend a selector "views with connectors" |
| Flows between pipelines | Lineage stops at the pipeline boundary. Tags do not travel through Kafka or Delta | Out of scope until phase 4 |
| Side channels | Timing, row counts, run-time errors that depend on a value | Out of scope |
| Inference attacks, differencing on incremental output | A changing aggregate shows the change of one row | Out of scope for the static check |

### 3.6 Minimum group size (k-anonymity style)

A static check cannot prove a group size. Options:

| Option | How | Prior art | Trade-off |
|---|---|---|---|
| K1 Pattern check | The rule passes only if the plan has a filter `COUNT(*) >= k` (or `COUNT(DISTINCT unit) >= k`) above the aggregate that carries the tagged value | AWS Clean Rooms `outputConstraints` | No change of the program. The pattern match is syntactic and can reject equivalent queries |
| K2 Compiler inserts the filter | The compiler adds the HAVING clause to matching views | Snowflake `AGGREGATION_CONSTRAINT(MIN_GROUP_SIZE => n)`, BigQuery `aggregation_threshold_policy` | Changes the result of the view without a change in the SQL. This is enforcement, not a check |
| K3 Restrict group keys | Group keys must not have a given tag (`identifier`) | Clean Rooms dimension columns | Simple and static, but weaker |

Recommendation: K3 and K1 in a later phase. Not K2: a compile-time check must not change query results.

## 4. Annotation syntax (question 2)

| Option | Example | For | Against |
|---|---|---|---|
| A1 SQL comments | `ssn VARCHAR, -- @tag pii` | No grammar change | Calcite discards comments. Needs a second parser, has no validation, and a typo disables protection silently |
| A2 Table or view `WITH` | `WITH ('tags' = 'pii,region=eu')` | Exists for tables and views | No column level. A list in a string. Mixes governance with connector configuration in one clause |
| A3 Column `WITH` | `ssn VARCHAR WITH ('tags' = 'pii')` | Same form as A2 | New grammar in the same way as A4, but stringly typed |
| A4 `TAG` clause (recommended) | `ssn VARCHAR TAG (pii)` | Identifiers, source spans, validation. One form in three places | New keyword `TAG` (add it to the non-reserved keywords in `config.fmpp`) |
| A5 Catalog statements | `CREATE TAG pii; ALTER TABLE users MODIFY COLUMN ssn SET TAG pii = 'x'` (Snowflake), `ALTER TABLE ... ALTER COLUMN ssn SET TAGS ('pii' = 'ssn')` (Databricks) | Familiar. Tags can be in a separate file | Feldera has no `ALTER`. Verbose |
| A6 External metadata file | YAML as in dbt `meta` | Decoupled from SQL | Second format, no spans in SQL, drifts from the schema |
| A7 Classification by pattern in rules | `COLUMNS LIKE '%ssn%'` | No annotation at all | Fragile. Useful only as a supplement |

Recommended syntax (A4, with the standalone statement taken from A5):

```sql
-- Optional declaration. Catches typos and restricts values.
CREATE TAG pii;
CREATE TAG region ALLOWED VALUES ('eu', 'us');
-- ORDERED: the values are a scale, lowest first (shape T3).
CREATE TAG sensitivity ALLOWED VALUES ('public', 'internal', 'confidential', 'restricted') ORDERED;

CREATE TABLE users (
    id      BIGINT NOT NULL PRIMARY KEY,
    email   VARCHAR TAG (pii),
    ssn     VARCHAR TAG (pii, sensitivity = 'high'),
    country VARCHAR
) TAG (region = 'eu')
  WITH ('connectors' = '[...]');

CREATE VIEW exported TAG (owner = 'team-export', tier = 'gold', clearance = 'internal') AS SELECT ...;

-- Standalone form: tags a relation or column that is declared in a different place.
-- Same pattern as the statement LATENESS view.column.
TAG users (region = 'eu');
TAG users.ssn (pii);
```

| Rule | Decision |
|---|---|
| Tag shape | Name with an optional string value: `pii`, `region = 'eu'` |
| Use | Tags carry all governance metadata that rules read: classification, owner, retention, region, tier, clearance, purpose. Feldera gets no separate property for each of these |
| Ordered values | `CREATE TAG ... ORDERED` gives each value a rank (`lineage.tag_values`). Rules compare ranks. This is the user-ordered scale of Snowflake `ON_CONFLICT = ALLOWED_VALUES_SEQUENCE` |
| More than one value | A tag can occur more than one time on a node with different values (`purpose = 'billing'`, `purpose = 'support'`), for set-valued labels (shape T6) |
| A tag on a table or view | Applies to the relation and to each of its columns for column selectors |
| Derived tags | Not stored. Rules read `lineage.flows`. The web console can show "carries `pii` (RAW)" on downstream columns |
| Unknown tag | Version 1: a warning if a policy names a tag that no relation or column has. With `CREATE TAG`: an error for an undeclared tag |
| Output | `dataflow.json` `lineage.relations[i]` gets `tags` and `column_tags` (`crates/ir/src/lineage.rs`) |

## 5. Rule language (question 3)

### 5.1 The fact model: a lineage catalog

All candidate languages need the same facts. The compiler supplies them as relations in a read-only schema `lineage`. This schema is the stable contract. It is also written to `dataflow.json`.

| Relation | Columns | Content |
|---|---|---|
| `relations` | `rel`, `kind`, `materialized`, `connectors` | Each table and view. `kind` is `table`, `view` or `local_view`. `connectors` is the number of connectors |
| `columns` | `rel`, `col`, `position`, `type` | Each column |
| `tags` | `rel`, `col`, `tag`, `value` | Each tag. `col` is NULL for a tag on the relation. `value` is NULL for a tag with no value |
| `tag_values` | `tag`, `value`, `rank` | Declared values of a tag, in order (section 4) |
| `reads` | `rel`, `source` | Direct reads (one row for each scanned relation) |
| `depends` | `rel`, `source` | Transitive closure of `reads` |
| `edges` | `src_rel`, `src_col`, `dst_rel`, `dst_col`, `kind`, `functions` | One-hop lineage edges. `dst_col` is NULL for row edges |
| `flows` | `src_rel`, `src_col`, `dst_rel`, `dst_col`, `state`, `functions` | Closure of `edges` with the flow states of section 3.2: `RAW`, `DERIVED`, `AGGREGATED`, `INFLUENCE`. One row for each distinct state between two columns. `dst_col` is NULL for `INFLUENCE`. `functions` has the functions that each path of that state goes through |
| `prev.*` | Same relations | The previous version of the program, when the caller supplies it (T12) |

The compiler computes `depends` and `flows`. A rule author does not write a recursion, and policy queries cannot be recursive. Reasons: the closure with flow states is the security-critical part (gap G1 shows how easy it is to get wrong), it is the same for all rules, and without recursion each rule is a plain query that always terminates.

### 5.2 Reference rules

Eight rules, one for each main group of shapes.

| Rule | Shape | Text |
|---|---|---|
| P1 | T1, T2 | Each view that contains data from a `pii` column has an `owner` tag |
| P2 | T4, T5 | No column of a view with name `public_%` contains a `pii` value, unless aggregated |
| P3 | T3 | No view column contains data with a `sensitivity` above the `clearance` of the view |
| P4 | T7, T9, T10 | A view with tag `tier = 'gold'` reads, directly or indirectly, only tables with tag `certified` |
| P5 | T8 | Each view column with tag `cde` traces by value to a table with tag `authoritative` |
| P6 | T13 | Each view with a connector that reads a `tenant_scoped` table is constrained by the `tenant_key` column of that table |
| P7 | T11 | No view reads more than 8 relations |
| P8 | T12 | No column of a view with tag `contract` is removed |

### 5.3 The rules in the general candidates

#### (a) SQL over the lineage catalog (decided)

A policy is a query. Each result row is one violation.

Output convention:

| Result columns | Meaning |
|---|---|
| `rel`, optional `col` | The location of the violation |
| `dst_rel`, `dst_col` | The location, when `rel` is absent. These are the column names of `flows`, so `SELECT f.*` works |
| `src_rel`, `src_col` | The source. The compiler adds the flow path from the source to the location |
| `message` | Text for the message |
| Other columns (for example `state`, `functions`) | Shown in the message as `name = value` |

Helper views that the catalog supplies (in addition to the relations of section 5.1):

| View | Columns | Definition |
|---|---|---|
| `lineage.tables`, `lineage.views` | As `relations` | `tables`: `kind = 'table'`. `views`: `kind IN ('view', 'local_view')` |
| `lineage.relation_tags` | `rel`, `tag`, `value` | `tags` with `col IS NULL` |
| `lineage.column_tags` | `rel`, `col`, `tag`, `value` | `tags` with `col IS NOT NULL` |
| `lineage.value_flows` | As `flows` | `flows` with `state <> 'INFLUENCE'` |

The policy file can define its own views with `CREATE VIEW`. They are local to the policy file, can read the catalog and other policy views, and are not part of the pipeline. This is the reuse mechanism: a shared condition is written one time.

```sql
-- policy.sql

-- Helper: all value flows that start at a pii column. Used by P1 and P2.
CREATE VIEW pii_flows AS
SELECT f.*
FROM lineage.value_flows f
JOIN lineage.column_tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii';

-- P1
CREATE POLICY pii_views_have_owner AS
SELECT DISTINCT dst_rel AS rel, src_rel, src_col
FROM pii_flows
WHERE dst_rel NOT IN (SELECT rel FROM lineage.relation_tags WHERE tag = 'owner');

-- P2
CREATE POLICY no_raw_pii_in_public AS
SELECT f.*
FROM pii_flows f
JOIN lineage.views v ON v.rel = f.dst_rel
WHERE f.dst_rel LIKE 'public\_%' ESCAPE '\' AND f.state IN ('RAW', 'DERIVED');

-- P3
CREATE POLICY clearance AS
SELECT f.*
FROM lineage.value_flows f
JOIN lineage.column_tags s   ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'sensitivity'
JOIN lineage.relation_tags c ON c.rel = f.dst_rel AND c.tag = 'clearance'
JOIN lineage.tag_values sr   ON sr.tag = 'sensitivity' AND sr.value = s.value
JOIN lineage.tag_values cr   ON cr.tag = 'sensitivity' AND cr.value = c.value
WHERE f.state IN ('RAW', 'DERIVED') AND sr.rank > cr.rank;

-- P4
CREATE POLICY gold_reads_certified AS
SELECT d.rel, d.source AS src_rel
FROM lineage.depends d
JOIN lineage.relation_tags g ON g.rel = d.rel AND g.tag = 'tier' AND g.value = 'gold'
JOIN lineage.tables t        ON t.rel = d.source
WHERE d.source NOT IN (SELECT rel FROM lineage.relation_tags WHERE tag = 'certified');

-- P5
CREATE POLICY cde_traces_to_authoritative AS
SELECT c.rel, c.col
FROM lineage.column_tags c
JOIN lineage.views v ON v.rel = c.rel
WHERE c.tag = 'cde'
  AND NOT EXISTS (SELECT 1 FROM lineage.value_flows f
                  JOIN lineage.relation_tags a ON a.rel = f.src_rel AND a.tag = 'authoritative'
                  WHERE f.dst_rel = c.rel AND f.dst_col = c.col);

-- P6
CREATE POLICY tenant_isolation AS
SELECT d.rel, d.source AS src_rel
FROM lineage.depends d
JOIN lineage.relations v     ON v.rel = d.rel AND v.connectors > 0
JOIN lineage.relation_tags t ON t.rel = d.source AND t.tag = 'tenant_scoped'
WHERE NOT EXISTS (SELECT 1 FROM lineage.flows f
                  JOIN lineage.column_tags k ON k.rel = f.src_rel AND k.col = f.src_col AND k.tag = 'tenant_key'
                  WHERE f.src_rel = d.source AND f.dst_rel = d.rel
                    AND f.state IN ('RAW', 'INFLUENCE'));

-- P7
CREATE POLICY max_fan_in SEVERITY WARNING AS
SELECT rel, 'reads ' || CAST(COUNT(*) AS VARCHAR) || ' relations' AS message
FROM lineage.reads GROUP BY rel HAVING COUNT(*) > 8;

-- P8
CREATE POLICY contract_columns_stay AS
SELECT p.rel, 'column ' || p.col || ' was removed' AS message
FROM prev.columns p
JOIN prev.relation_tags t ON t.rel = p.rel AND t.tag = 'contract'
WHERE NOT EXISTS (SELECT 1 FROM lineage.columns c WHERE c.rel = p.rel AND c.col = p.col);
```

Check of literals. The columns `flows.state`, `edges.kind` and `relations.kind` have fixed value sets. The compiler checks each string literal that a policy compares with these columns (`=`, `<>`, `IN`):

| Policy text | Result |
|---|---|
| `f.state IN ('RAW', 'DERIVED')` | Accepted |
| `f.state = 'RAWX'` | Error at the literal: `'RAWX'` is not a flow state. The states are RAW, DERIVED, AGGREGATED, INFLUENCE |
| `s.tag = 'pi'`, and no relation or column of the program has tag `pi` | Warning: tags are an open set, so this is not an error |

Without this check a typing error gives an empty result, and an empty result means "no violation". The model for the implementation is the visitor `WarnFloatingPointEquality`, which `SqlToRelCompiler.sqlToRel` runs on each validated query.

Policy tests. A test is a small SQL program with `TAG` annotations (the fixture), compiled with the policy file. Two forms:

| Form | How | Phase |
|---|---|---|
| Golden file | `sql-to-dbsp fixture.sql --policy policy.sql --noRust -je` writes the violations as JSON. The test compares them with an expected file. No new syntax | Version 1 |
| `EXPECT` statements | The fixture has statements `EXPECT [NO] VIOLATION policy AT rel[.col]`, accepted only with a test option of the compiler. The compiler reports each expectation that does not hold | Later |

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

The fixture is real SQL, so the test runs the lineage analysis of the compiler, not a graph that the test author built by hand. The third expectation fails on this branch: it is gap G1 (section 3.4). A test with a hand-built graph, as in Roc `expect` or `opa test` with mocked input, checks only the rule and cannot find a lineage defect.

Precedent: dbt-project-evaluator is built this way. Each of its rules is a SQL model over tables of the project graph, and each result row is a violation. DataLawyer (SIGMOD 2015) states usage policies as SQL over metadata.

#### (b) Datalog (Soufflé style)

Assumes facts `tag(node, key, value)`, `relTag(rel, key, value)`, `flow(src, dst, state)`, `colOf(col, rel)`, `relation(rel, name, kind)`, `depends(rel, src)`, `reads(rel, src)`, `rank(value, n)`, and `prev` copies.

```prolog
hasOwner(v) :- relTag(v, "owner", _).
p1(v, s) :- tag(s, "pii", _), flow(s, d, st), st != "INFLUENCE", colOf(d, v), !hasOwner(v).

p2(s, d) :- tag(s, "pii", _), flow(s, d, st), (st = "RAW" ; st = "DERIVED"),
            colOf(d, v), relation(v, n, "view"), match("public_.*", n).

p3(s, d) :- tag(s, "sensitivity", a), flow(s, d, st), (st = "RAW" ; st = "DERIVED"),
            colOf(d, v), relTag(v, "clearance", b), rank(a, ra), rank(b, rb), ra > rb.

certified(t) :- relTag(t, "certified", _).
p4(v, t) :- relTag(v, "tier", "gold"), depends(v, t), relation(t, _, "table"), !certified(t).

traced(d) :- flow(s, d, st), st != "INFLUENCE", colOf(s, t), relTag(t, "authoritative", _).
p5(d) :- tag(d, "cde", _), colOf(d, v), !relation(v, _, "table"), !traced(d).

keyed(v, t) :- tag(k, "tenant_key", _), colOf(k, t), flow(k, d, st),
               (st = "RAW" ; st = "INFLUENCE"), colOf(d, v).
p6(v, t) :- hasConnector(v), depends(v, t), relTag(t, "tenant_scoped", _), !keyed(v, t).

p7(v) :- relation(v, _, _), n = count : { reads(v, _) }, n > 8.

p8(r, c) :- prevColumn(r, c), prevRelTag(r, "contract", _), !column(r, c).
```

#### (c) Short forms (readability layer, not in version 1)

Appendix B.1 has the grammar sketch and the extensions (aggregate list, minimum group size, exceptions).

Short forms exist for the shapes that are used most. Each form is defined by its expansion to a query of form (a), so both forms have one semantics. The helper views and the output convention of form (a) already keep policies short. The value of short forms is that a reviewer who does not read SQL can read them. They can be added later with no change to existing policies.

```sql
-- P1
CREATE POLICY pii_views_have_owner
    REQUIRE VIEWS DOWNSTREAM OF COLUMNS TAGGED pii HAVE TAG (owner);

-- P2
CREATE POLICY no_raw_pii_in_public
    FORBID VALUE FLOW FROM COLUMNS TAGGED pii
    TO VIEWS LIKE 'public\_%' ESCAPE '\'
    UNLESS AGGREGATED;

-- P4
CREATE POLICY gold_reads_certified
    REQUIRE VIEWS TAGGED tier = 'gold' READ ONLY TABLES TAGGED certified;

-- P5
CREATE POLICY cde_traces_to_authoritative
    REQUIRE COLUMNS TAGGED cde DEPEND ON TABLES TAGGED authoritative;
```

P3, P6, P7 and P8 have no short form. They use form (a).

| Form | Shapes | Expansion |
|---|---|---|
| `FORBID (VALUE or ANY) FLOW FROM sel TO sel [UNLESS AGGREGATED] [UNLESS THROUGH FUNCTION (...)]` | T4, T5, T6 | Join of `flows` with the two selectors and a filter on `state` and `functions` |
| `REQUIRE sel READ ONLY sel` | T7, T9, T10 | `depends` with NOT EXISTS |
| `REQUIRE sel DEPEND ON sel` | T8 | Selector with NOT EXISTS on `flows` |
| `REQUIRE sel HAVE TAG (...)` | T1, T2 | Selector with NOT EXISTS on `tags` |
| Selector | | `(COLUMNS or TABLES or VIEWS or RELATIONS) [TAGGED tag [= 'value']] [LIKE 'pattern'] [DOWNSTREAM OF sel]` |

The clause structure follows LEGALEASE (`DENY ... EXCEPT ALLOW ...` over attributes), which was designed for and tested with policy authors who are not programmers.

### 5.4 The other candidates

Appendix B has earlier samples for all candidates, with the transitive closure written in each language. Appendix A has Roc in full.

With `flows` and `depends` supplied by the compiler, these languages do not need recursion. The samples show P3 (ordered labels), P5 (negation) and P7 (count), which separate the candidates most.

#### Rego (OPA)

```rego
package lineage
import rego.v1

rank := {v.value: v.rank | some v in input.tag_values; v.tag == "sensitivity"}

deny contains msg if {                                   # P3
    some f in input.flows; f.state in {"RAW", "DERIVED"}
    some s in input.tags; s.rel == f.src_rel; s.col == f.src_col; s.tag == "sensitivity"
    some c in input.tags; c.rel == f.dst_rel; c.col == null; c.tag == "clearance"
    rank[s.value] > rank[c.value]
    msg := sprintf("P3: %s.%s exceeds clearance", [f.dst_rel, f.dst_col])
}

traced contains [f.dst_rel, f.dst_col] if {              # P5
    some f in input.flows; f.state != "INFLUENCE"
    some a in input.tags; a.rel == f.src_rel; a.col == null; a.tag == "authoritative"
}
deny contains msg if {
    some c in input.tags; c.tag == "cde"; c.col != null
    not [c.rel, c.col] in traced
    msg := sprintf("P5: %s.%s has no authoritative source", [c.rel, c.col])
}

deny contains msg if {                                   # P7
    some v in input.relations
    n := count([r | some r in input.reads; r.rel == v.rel]); n > 8
    msg := sprintf("P7: %s reads %d relations", [v.rel, n])
}
```

#### Roc

Section 5.8 has the platform model and samples.

#### CEL

CEL evaluates one expression for one subject. The host iterates and supplies helper functions.

```
// P7, for each relation v
lineage.reads.filter(r, r.rel == v.rel).size() <= 8
// P5, for each column c with tag cde; the host supplies traces_to_tag()
traces_to_tag(c, "authoritative")
// P3, for each flow f; the host supplies rank()
!(f.state in ["RAW", "DERIVED"]) || rank(f.src, "sensitivity") <= rank(f.dst_rel, "clearance")
```

#### YAML rule data

```yaml
- id: P2
  shape: forbid_flow
  from: {column_tag: pii}
  to: {view_like: "public_%"}
  states: [RAW, DERIVED]
- id: P7
  shape: max_count
  of: reads
  limit: 8
# P3, P5, P6 and P8 each need a new shape in the schema and in the interpreter.
```

#### Cedar

Cedar decides `permit` or `forbid` for one request (principal, action, resource). A lineage rule becomes "can column X flow to column Y". The host must enumerate the pairs and put path facts into the context. Counts (P7), coverage (P5) and comparison of versions (P8) are not authorization requests. No sample: the model does not fit.

### 5.5 Coverage of the shapes

Legend: Y = direct. H = only with a host function or a host loop for each shape. E = needs an extension of the language or schema for each new shape. N = no.

| Shape | Flow-only DDL (revision 1) | Short forms (c) | SQL catalog (a) | Datalog (b) | Rego | CEL | Cedar | YAML | Roc |
|---|---|---|---|---|---|---|---|---|---|
| T1 completeness | N | Y | Y | Y | Y | Y | N | E | Y |
| T2 conditional completeness | N | Y | Y | Y | Y | H | N | E | Y |
| T3 ordered labels | N | E | Y | Y (numbers) | Y | H | N | E | Y |
| T4 forbid flow | Y | Y | Y | Y | Y | H | H | Y | Y |
| T5 required transformation | Y | Y | Y | Y | Y | H | H | Y | Y |
| T6 purpose compatibility | E | Y | Y | Y | Y | H | H | E | Y |
| T7 allow-list | Y | Y | Y | Y | Y | H | H | E | Y |
| T8 must depend on | N | Y | Y | Y (negation) | Y | H | N | E | Y |
| T9 consistency along edges | N | Y | Y | Y | Y | H | N | E | Y |
| T10 structure | N | E | Y | Y | Y | Y | N | E | Y |
| T11 counts | N | E | Y | Engine-specific aggregates | Y | Y | N | E | Y |
| T12 change rules | N | E | Y (`prev`) | Y | Y | H | N | E | Y |
| T13 row influence | Partly (`ANY FLOW`) | E | Y | Y | Y | H | N | E | Y |
| T14 run-time | N | N | N | N | N | N | N | N | N |
| Shapes with Y | 3 | 8 | 13 | 13 | 13 | 3 | 0 | 2 | 13 |

Result: when the host supplies the closure, the four general languages (SQL, Datalog, Rego, Roc) have the same coverage. Expressiveness does not separate them. Reuse, types, tests and integration do (section 5.6). The fixed-shape candidates (flow-only DDL, YAML, CEL, Cedar) do not cover the taxonomy.

### 5.6 Comparison of the general languages

| Criterion | SQL catalog | Datalog | Rego | Roc on a platform |
|---|---|---|---|---|
| Known by Feldera users | Yes: it is the language of the program | No | Platform teams | No |
| Lines for P1 to P8 | About 50 with helper views (section 5.3) | About 18 | About 45 (estimate from 3 rules) | About 60. 4 of 8 rules are one library call |
| Joins of facts, negation, counts, order | Native | Native. Aggregates differ between engines | Native | Library functions |
| Reuse | Helper views of the catalog. `CREATE VIEW` in the policy file | Shared predicates | Functions and rules | Functions and packages |
| New short forms | A view (by the user) or a statement (compiler grammar) | A predicate | A function | A library function |
| Always terminates | Yes (no recursion in policy queries) | Yes | Yes: recursion is not permitted | Platform functions are bounded. User recursion is possible, so the host sets a limit |
| Evaluation from the JVM compiler | Calcite is in the compiler (`calcite-core`, `linq4j`, `janino`). Needs a spike (section 7.2) | New engine | `opa-java-wasm` in-process, or `opa eval` as a subprocess (section 5.9) | A host must be written: `wasm32` in a JVM runtime, or a C ABI library (section 5.9) |
| Parser, spans and error channel | The Feldera parser and `CompilerMessages` | Separate | Separate | Separate |
| Violation location and path | By result column convention. The compiler adds the path | Tuples. The host maps them | Objects. The host maps them | Typed records. The host maps them |
| Safety against typing errors | Unknown columns are errors. Literals for `state` and `kind` are checked. Tag names give a warning | Typed declarations | Field names are checked with a JSON Schema that Feldera ships. Enum values are not (section 5.9.4) | Static types. Exhaustive `match` |
| Tests | SQL fixture compiled by the real compiler: the test covers the rule and the lineage | Fact files | `opa test` with mocked input | `expect` with a fixture graph |
| Readable by a compliance reviewer | Medium. Short forms can be added later | Medium | Low | High for library calls. Custom rules are code |

Assessment:

| Candidate | Verdict |
|---|---|
| SQL over the lineage catalog | Decided. Full coverage, no new language, the parser and the error channel exist, proven as a pattern by dbt-project-evaluator. The weaknesses found in the comparison with Roc have SQL answers: views for reuse, a literal check for typing errors, fixture tests. Open risk: the in-compiler evaluator needs a spike |
| Rego | First choice if a second, external language is added later: stable, known to platform teams, and it has an in-process JVM runtime (section 5.9) |
| Roc on a lineage platform | A good technical fit (section 5.8). Not chosen: a second language for the team, and its advantages do not justify that |
| Datalog | The most compact general form. Its main advantage, recursion, is not needed when the host supplies the closure. External option |
| Short forms only | Not sufficient alone (8 of 14 shapes, and each new shape is a compiler release) |
| YAML, CEL, Cedar | Not recommended. Each needs host work for each shape |

### 5.7 Capabilities and phases

| Capability | Phase |
|---|---|
| Lineage catalog: `relations`, `columns`, `tags`, `reads`, `depends`, `edges`, `flows`, and the helper views | Version 1 |
| `policy.sql` with `CREATE POLICY name [SEVERITY (ERROR or WARNING)] AS query` and `CREATE VIEW` | Version 1 |
| Output convention, violation location and flow path | Version 1 |
| Literal check for `state` and `kind`. Warning for unknown tags | Version 1 |
| Golden-file policy tests | Version 1 |
| `functions` on edges and flows (needs G3 to G5) | 2 |
| Ordered tag values, `tag_values`, `CREATE TAG` | 2 |
| `EXPECT` statements for tests | 2 |
| Exceptions with a reason | 2 |
| Short forms (`FORBID FLOW`, `REQUIRE ...`) as a readability layer | 2 or later |
| Tenant-level policy set | 2 |
| `prev` schema for change rules | 3 |
| Minimum group size pattern, group key restriction (section 3.6) | 3 |
| Policies across pipelines | 4 |

### 5.8 Findings about Roc

Roc was evaluated with its platform model (revision 3). It is not chosen. The finding is recorded because the fit is good and the option stays open over `dataflow.json`. This section is the summary. Appendix A has the full research: the platform API, all eight rules, the custom closures, the test, the ergonomics comparison, the host options and the risk line.

Facts about Roc 0.1.0, released 2026-11-30. Section 10 has the sources.

| Fact | Status |
|---|---|
| A platform declares what the application supplies, for example `requires { main : Str -> Str }`. The required value can be a pure function | Verified |
| A platform exposes modules written in Roc that the application imports | Verified |
| "Platforms have exclusive control over all I/O primitives" and "there are no escape hatches" | Verified |
| Pure functions "are not guaranteed to be total" | Verified |
| Platform templates for Rust and Zig. `roc glue` for Rust, Zig and C | Verified |
| `expect` blocks are run by `roc test` | Verified |
| Whether `requires` can name types that the platform defines | Not verified |
| The samples below | Follow the 0.1.0 documentation. Not compiled |

What a Feldera lineage platform would be:

| Part | Content |
|---|---|
| Contract | `requires { rules : Graph -> List(Violation) }`: a rule set is one pure function |
| Types | `Node : [Rel(Str), Col(Str, Str)]`, `EdgeKind` and `State` as tag unions, `Relation`, `Edge`, `Flow`, `Violation` as records |
| Facts | `views`, `tables`, `has_tag`, `tag_value`, `level` (rank on an ordered scale), `tagged_cols`, `reads`, `edges_from` |
| Closure from the host | `depends`, `flows_from`, `flows_into`, with the semantics of section 3 |
| Custom closure | `reach : Graph, List(Node), (Edge -> Bool) -> Set(Node)`. `fixpoint : Set(a), (Set(a) -> Set(a)) -> Set(a)`, bounded: the set only grows and the node universe is finite |
| Versions | `previous : Graph -> [None, Some(Graph)]` |
| Short forms | Module `Policy` in Roc: `forbid_flow`, `require_tag`, `read_only`, `depend_on`. Users can add their own |

Three of the eight reference rules, a custom closure and a test (appendix A.3 has all eight, in about 60 lines, and 4 of them are one library call):

```roc
app [rules] { pf: platform "https://.../feldera-lineage/0.1.0.tar.br" }

import pf.Lineage exposing [Graph, Node, Violation]
import pf.Policy

# P2
p2 = |g| Policy.forbid_flow(g, {
    name: "no_raw_pii_in_public",
    from: g.tagged_cols("pii"),
    to: |n| g.is_view(n) and Lineage.like(Lineage.rel_of(n), "public\\_%"),
    states: [Raw, Derived],
})

# P3
exceeds : Graph, Node, Node -> Bool
exceeds = |g, src, view|
    match (g.level(src, "sensitivity", "sensitivity"), g.level(view, "clearance", "sensitivity")) {
        (Ok(s), Ok(c)) => s > c
        _ => False
    }

p3 = |g|
    g.tagged_cols("sensitivity").join_map(|src|
        g.flows_from(src)
            .keep_if(|f| f.state == Raw or f.state == Derived)
            .keep_if(|f| exceeds(g, src, Rel(Lineage.rel_of(f.dst))))
            .map(|f| Lineage.error("clearance", f.dst, Some(src), "sensitivity is above the clearance")))

# P7
p7 = |g|
    g.views()
        .keep_if(|v| g.reads(v.name).len() > 8)
        .map(|v| Lineage.warning("max_fan_in", Rel(v.name), None, "reads too many relations"))

# Custom closure: a relation with tag declassified stops the propagation
tainted = |g|
    g.reach(g.tagged_cols("pii"), |e| !g.has_tag(Rel(Lineage.rel_of(e.dst)), "declassified"))

expect {
    g = Lineage.fixture({
        tables: [("users", ["id", "email"])],
        views: [("public_v", ["email"])],
        tags: [(Col("users", "email"), "pii")],
        edges: [(Col("users", "email"), Col("public_v", "email"), Identity)],
    })
    p2(g).map(|v| v.at) == [Col("public_v", "email")]
}
```

Why the platform model fits:

| Property | Effect |
|---|---|
| The host supplies the facts and the closure. Rules are pure | Same split as "compiler supplies the catalog, policy is a query" |
| `reach`, `fixpoint`, `previous` are platform functions | Rule authors write no recursion for the common shapes. Custom closures are possible, which fixed `flows` in SQL does not give |
| Run time is bounded by the host (time limit for a subprocess, fuel for `wasm32`) | The language permits recursion in application code, and the platform cannot remove that. The bound comes from outside |
| Short forms are library functions | No compiler grammar. Users extend them |
| Tag unions and exhaustive `match` | A wrong state name is a compile error |
| `expect` tests | Rule tests with no pipeline |
| An application can call only what the platform exposes | A policy file is sandboxed by construction |

Why it is not chosen:

| Reason | Detail |
|---|---|
| A second language | The team and each rule author must learn and maintain it. SQL is the language that all Feldera users have |
| Type safety alone does not justify it | The practical part of the advantage (wrong `state` and `kind` literals) is covered by the literal check of section 5.3 |
| Verbosity is about equal | About 60 lines in Roc and about 50 in SQL for P1 to P8 |
| Reuse and tests have SQL answers | Views in the policy file. Fixture tests that also cover the lineage analysis |
| Risk | Roc 0.1.0 states "0.1 is not 1.0". No stability guarantee for the value layout at the host boundary |

Status: a possible external engine over `dataflow.json` at a later time.

### 5.9 Rego compared to Roc

Question: if a second rule language is added later, as an engine that the JVM SQL compiler (Java 19, `sql-to-dbsp-compiler/pom.xml`) runs or that reads `dataflow.json`, what does each language need? Status marks: V = verified in a primary source by the research, U = not verified.

#### 5.9.1 Rego from the JVM

| Topic | Finding | Status |
|---|---|---|
| Must Feldera write a Rego compiler or interpreter? | No. The `opa` binary compiles policies. Existing runtimes evaluate them | V |
| `opa build -t wasm -e package/rule` | Makes a bundle with a WebAssembly module. The host calls the exported `eval` or `opa_eval`, supplies memory, and supplies the built-ins that the module does not have (`opa_builtin0` to `opa_builtin4`) | V |
| `opa-java-wasm` | Owner: the `open-policy-agent` organization. Runs the Wasm module in-process in pure Java. Java 11 or later. Latest release 2.1.1. "Community supported and maintained" | V |
| JVM Wasm runtime | `opa-java-wasm` used Chicory and moved to Endive in 1.1.0. Chicory was renamed Endive and moved to the Bytecode Alliance in May 2026. Apache-2.0. Interpreter and compilers. No native code | V |
| `opa eval` as a subprocess | `opa eval -f json -d policy/ -i lineage.json 'data.lineage.deny'`. All built-ins are available. `--fail-defined` gives a non-zero exit code for a defined result | V |
| Other JVM paths | jarl (Clojure, evaluates the plan IR from `opa build -t plan`): early stage, no release, last push 2024-02. Regorus (Rust interpreter, Microsoft): Java binding by JNI, not published, built from source | V |
| A Rego interpreter in pure Java that reads Rego source | None found | V |
| Needed where pipelines compile | The `opa` binary (to build the policy file to Wasm, or to evaluate it directly) | V |

Built-ins in the Wasm target (from the table in the OPA built-in reference):

| Built-in | In the Wasm module | Note |
|---|---|---|
| `graph.reachable` | Yes | |
| `regex.match`, `glob.match`, `startswith`, `count`, `walk` | Yes | |
| `graph.reachable_paths` | No: the host SDK must supply it | `opa-java-wasm` does not supply it. Not needed when the compiler supplies `flows` with a witness path |
| `sprintf` | No: the host SDK must supply it | `opa-java-wasm` supplies it "limited to trivial cases". A policy should return objects, not formatted strings |

#### 5.9.2 Roc from the JVM

This table corrects revision 3, which overstated two obstacles. Appendix A.7 has the host options with these corrections.

| Topic | Revision 3 said | Finding | Status |
|---|---|---|---|
| `wasm32` target | "Open `wasm32` bugs in Roc 0.1.0" | Roc 0.1.0 "can compile to WebAssembly". The three issues named in revision 3 (#12741, #12778, #13195) are closed. No open issue has the `wasm` label. #13195 (a load error with `--opt=dev`) is fixed for 0.1.1. `--opt=size` works in 0.1.0. These are corner cases, not blockers | V |
| Call from Java | "No JVM evaluator". JNI rated as the worst option | No ready SDK exists, but two normal paths do. A built application with its host is a C ABI library, so JNI, JNA or the Java foreign function API can call it. A `wasm32` build can run in Endive in-process | V for the C header. U for both paths in practice: no example of Roc called from a JVM was found |
| Java foreign function API | Not stated | Preview in Java 19, 20 and 21 (JEP 424, 434, 442). Final in Java 22 (JEP 454). The compiler targets Java 19: JNI works now. The foreign function API needs preview flags or Java 22 | V |
| Data across the boundary, native | Not stated | `roc glue` with `CGlue.roc` generates `roc_platform_abi.h` with `RocStr`, `RocList` and the host functions `roc_alloc`, `roc_dealloc`, `roc_realloc`. No stability guarantee for the layouts: the glue is generated again for each Roc release | V |
| Data across the boundary, `wasm32` | "Not documented" | Still true: no official document on how a host writes Roc lists and records into linear memory. A simpler pattern is one JSON string in and one out. The Roc examples have a JSON module validated with 0.1.0 | V for the gap and the JSON example. U for its use in a pure application |
| Wasm features | Not stated | Endive supports SIMD, tail calls, exceptions, threads and multi-memory. Which features the Roc backend emits is not known | U |
| Needed where pipelines compile | `roc` toolchain | The `roc` binary, to build the policy with the platform. Reported build times: below 1 s for 66,000 lines | V |
| Work for Feldera | "Native toolchain" | A host must be written (the platform: allocator functions, entry point, data conversion). For Rego the equivalent exists as a library | V |

#### 5.9.3 Side by side

| Aspect | Rego | Roc |
|---|---|---|
| Language model | Declarative queries over JSON documents, in the Datalog family. A rule is a set of conditions | Typed, pure functional language. A rule is a function over typed values |
| Recursion and closure | Recursion is not permitted ("policy evaluation should be known to terminate"). `graph.reachable(graph, initial)` is built in. A closure with flow states must come from the host | General recursion. `reach` and `fixpoint` are platform functions. Custom closures are possible |
| Termination | By the language | By the host (time or fuel) |
| Typing | Dynamic. A wrong field name gives "undefined", which looks like "no violation". With a JSON Schema from Feldera, `opa check` turns this into an error. Enum values are not checked (section 5.9.4) | Static inference. Tag unions. Exhaustive `match` |
| Tests | `opa test`: rules named `test_`, mocked input with `with input as ...`, coverage report | `expect` blocks, `roc test` |
| Tooling | Regal (linter, language server, debugger) from the OPA organization. Editors: VS Code, Neovim, Zed, Helix. Online playground | `roc check`, `roc test`, experimental language server. Editors: VS Code, Zed, Neovim, Helix, Emacs |
| Adoption | CNCF graduated project since 2021-01-29. Known to platform and security teams (Kubernetes admission, Terraform, CI checks with conftest) | New language. 0.1.0 on 2026-11-30 |
| Stability | 1.0 released. Latest 1.23.3 (2026-12-16). The founders and several engineers moved to Apple in 2025. The project stays under CNCF governance | "0.1 is not 1.0". Syntax changed in the compiler rewrite |
| Error messages for the rule author | Compile errors are clear. The silent "undefined" is the known risk | Type errors name the expected and the actual type |
| Embedding in the JVM | Library exists: `opa-java-wasm` on Endive, pure Java, in-process. Or one subprocess call | Must be built: a host in Rust, Zig or C, plus JNI or a Wasm runtime |
| License | Apache-2.0 | UPL-1.0 |

Fit for the reference rules (both get `flows` and `depends` from the compiler as input):

| Rule | Rego | Roc |
|---|---|---|
| P1 completeness by lineage | Direct | One library call |
| P2 forbid flow | Direct | One library call |
| P3 ordered labels | Direct (rank lookup, section 5.4) | Direct, typed |
| P4 allow-list | Direct | One library call |
| P5 must depend on | Direct (helper set and `not`, section 5.4) | One library call |
| P6 row influence | Direct | Direct |
| P7 counts | Direct (`count`) | Direct |
| P8 change rules | Direct with a second input document | Direct with `previous` |
| A closure that the host did not compute | `graph.reachable` on a filtered edge map. No flow states | `reach`, `fixpoint` |

Result:

| Question | Answer |
|---|---|
| Can both express P1 to P8? | Yes |
| Which costs less to embed? | Rego: the runtime is a Java library, and no host code is necessary |
| Which is safer for rule authors? | Roc by types. Rego with a schema from Feldera finds wrong field names but not wrong `state` or `kind` values (section 5.9.4) |
| Which has the lower project risk? | Rego: stable releases, CNCF governance, wide use |
| Which will users know? | Rego, in platform teams. Neither is known to SQL authors |
| If a second language is added | Rego first, as an engine over the same facts (`dataflow.json` or the in-memory catalog as the input document). Roc stays a finding |

#### 5.9.4 The Rego type checker with a schema from Feldera

Question from the user: Rego is dynamic, but OPA has a type checker that accepts JSON Schemas. Can Feldera use it, or must users write schemas?

What the checker does (OPA 1.x):

| Topic | Finding | Status |
|---|---|---|
| With no schema | Checks built-in calls (arity: `rego_type_error: split: arity mismatch`) and comparisons of values with known, incompatible types (`rego_type_error: match error`). `input` and `data` have the type `Any`: "OPA type checks what it knows statically and leaves the unknown parts to be type checked at runtime" | V. That `input` is `Any` follows from the quote |
| With a schema for `input` | A reference to a field that the schema does not have is an error: `rego_type_error: undefined ref: input.request.kind.kinds`, with `have: "kinds"` and `want (one of): ["kind" "version"]` | V |
| `additionalProperties` | Ignored. An object schema with `properties` is always read strictly, so unknown fields are errors with or without `additionalProperties: false` | V (documentation and source) |
| Supported keywords | `type`, `properties`, `items` (one schema gives a dynamic array, a list of schemas gives a static array), `allOf` (types are merged), `anyOf` (union type), `$ref` (remote references are fetched by default. A capabilities file with `allow_net` limits this) | V |
| Not supported | "additional properties for objects, pattern properties for objects, additional items for arrays, contains for arrays, oneOf, not, enum, if/then/else". `required` and `const` have no effect on types | V |
| `enum` | The values are not checked. `{"type": "string", "enum": [...]}` becomes the type `string`. So `f.state == "RAWX"` passes `opa check`. Issue 3796 asks for enum support and is open | V in the source. Not run |
| Commands that take a schema | `opa check`, `opa eval`, `opa test`, `opa bench` have `-s` / `--schema`. `opa build` (also `-t wasm`) and `opa run` do not | V |
| `--strict` | Adds errors for unused local assignments and unused imports | V |
| Regal | No rule about schemas was found | U |
| The Wasm runtimes | No type check at load time: the check is a step of the `opa` binary before the build | U |

Can the policy author write no schema and no annotation?

| Mechanism | Finding | Status |
|---|---|---|
| One schema file with `-s` | "When a single file is passed, it is a schema file associated with the input document globally ... for all rules in all packages, the `input` has a type derived from that schema." The author writes no annotation | V |
| A schema directory with `-s` | Each policy must name its schema in a `# METADATA` / `# schemas:` annotation. `scope: package` attaches it one time for a package | V |
| In the bundle | The bundle format has no place for schemas. They are passed separately | V |
| Go API (`rego.Schemas`) | Exists, but the SQL compiler is Java, so the path is the `opa` binary | U |

Design consequence:

| Point | Statement |
|---|---|
| Who writes the schema | Feldera. The input document is the lineage catalog, and its shape is Feldera's. Feldera generates the JSON Schema and ships it with each release. Users write no schema and no annotation |
| How it is applied | Feldera runs `opa check --strict -s lineage-input.schema.json policy/` on the policy before `opa build` or `opa eval`, and reports the errors as policy messages |
| When users write a schema | Only for their own extra `data` documents (for example a list of approved functions), with a `data.x` annotation |
| Source of the schema | Not the OpenAPI schema of `crates/ir/src/lineage.rs` as it is. Reasons below |

Why the existing OpenAPI schema is not the input schema:

| Property of `openapi.json` (OpenAPI 3.0.3) for the lineage types | Problem for OPA |
|---|---|
| The shape is the compact index format: `LineageEdge` is an array `[relation index, column index, kind]` with `items: { oneOf: [integer, LineageKind] }` | `oneOf` is not supported. A policy would index tuples by position (`e[2]`) and join by integer index. The policy input must be the catalog shape of section 5.1: objects with named string fields (`src_rel`, `dst_col`, `state`) |
| `$ref: "#/components/schemas/..."` | Resolves only inside the full OpenAPI file. `input` needs one root schema, so the schemas must be extracted and the references rewritten (not verified that OPA resolves this pointer form) |
| `nullable: true` (for example in `column_spans`) | An OpenAPI 3.0 keyword, not JSON Schema. OPA ignores it. A type list such as `["string", "null"]` is read as `string` only |
| Draft | OPA uses a fork of `gojsonschema` (JSON Schema drafts 4, 6, 7 upstream). Keywords of draft 2020-12 are probably not understood |

Recommendation for this option: Feldera defines the policy input document one time (the catalog as JSON: `relations`, `columns`, `tags`, `reads`, `depends`, `edges`, `flows` as arrays of flat objects) and generates a plain draft-07 schema for it. The same document serves Rego and other external engines. It can be a Rust type in `crates/ir` with a JSON Schema derive, next to the existing `ToSchema` derive for OpenAPI.

A workaround for the enum gap (not verified): Feldera ships a `data` document with the fixed values and its schema, for example `data.lineage.state.raw = "RAW"`. A policy writes `f.state == data.lineage.state.raw`. A wrong name (`data.lineage.state.rawx`) is then an undefined reference, which the checker reports. This depends on the author using the constants. A string literal still passes.

Safety compared (rule author makes a typing error):

| Error | SQL catalog (decided) | Rego with the Feldera schema | Roc on a platform |
|---|---|---|---|
| Wrong relation or column of the catalog (`f.stat`, `lineage.flowz`) | Error: Calcite validates names against the catalog schema | Error: `undefined ref`, with the list of valid names | Compile error |
| Wrong value for `state` or `kind` (`'RAWX'`) | Error: the proposed literal check (section 5.3) | Not found by `opa check`. Result is silently empty. Found only with the constants workaround or a test | Compile error: tag unions |
| Wrong tag name (`'pi'` for `pii`) | Warning: no relation or column has this tag | Not found | Not found: tag names are strings |
| Type mismatch (a string compared with a number) | Error: SQL type check | Error: `match error`, when the schema gives the types | Compile error |
| A new flow state is added in a later Feldera release | Not found: policies that list states stay silent | Not found | Found where a policy uses `match` on the state: the match is no longer exhaustive |
| Wrong name of a helper (view, rule, function) | Error | Error | Compile error |
| Schema or types written by | Feldera (the catalog schema) | Feldera (the JSON Schema) | Feldera (the platform types) |

Result: with a schema from Feldera, Rego finds wrong field names, which removes its best-known risk for this use. It does not find wrong enum values, because OPA reads `enum` as its base type. On that point the SQL option with the literal check is stronger than Rego, and Roc is the strongest of the three. In no option does the user write a schema.

### 5.10 Possible solution: each policy has a test that finds a violation

Status: a possible solution for any policy engine. It is not a requirement in version 1 of any design.

A deny rule with a defect usually does not fail. It matches nothing, and the policy passes with no message. This is the worst result for a compliance check. One rule can prevent most of these silent passes: the engine accepts a policy only if at least one test shows that the policy finds a violation.

| Problem | Example | Found by the language | Found by a test that must find a violation |
|---|---|---|---|
| Wrong field or column name | `f.dst_coll` | SQL, Rego with a schema, Roc | Yes |
| Wrong constant | `state = 'RAWX'`, a wrong tag name | SQL literal check (not tag names), Roc | Yes |
| New edge kind or flow state in a later release | A new row kind that the rule does not include | Roc `match` only | Yes, if a fixture has the new kind |
| Wrong logic | Wrong join, wrong flow direction, `NOT EXISTS` on the wrong key | No language | Yes |
| Lineage defect in the compiler | Gap G1 (section 3.4) | No language | Yes, with a real SQL fixture (section 5.3) |
| Policy that a later program change makes empty | A view is renamed, the name pattern no longer matches | No language | Partly: the fixture still matches, so the test passes. A separate "policy matched no relation" warning finds it |

Costs and limits:

- Each policy needs a fixture. For short rules the fixture can be longer than the rule.
- A test shows that the rule can fire. It does not show that the rule fires for all cases that it must find.
- The fixture must use the real compiler lineage (a SQL fixture). A hand-built graph (`opa test` with mocked input, Roc `expect`) tests only the rule.

## 6. Where rules live (question 1)

Decided: policies are in a separate pipeline file from the first version. Annotations (`TAG`) are in the program SQL.

| Option | For | Against | Status |
|---|---|---|---|
| L1 SQL comments | No grammar change | Calcite discards comments. A requirement in a comment looks optional and can fail silently | Rejected |
| L2 Statements in the program SQL | One file, no API change | The pipeline author can delete the rule. Program and policy have the same owner and the same review. Policy queries read a different schema (`lineage`) from program queries, in one file | Rejected by the user |
| L3 A new pipeline file `policy.sql`, next to `udf.rs` and `udf.toml` | Separate owner and review. The same file can be used in many pipelines, because rules refer to tags, kinds and name patterns, not to fixed relation names. A different schema in a different file | New field in the API, database migration, SDK, `fda`, web console tab. The compiler reads two files and reports file names | Decided |
| L4 `program_config` or `runtime_config` field | Field exists | Not for long text. No editor support | Rejected |
| L5 Tenant-level policy set in the pipeline-manager | Matches "all pipelines". The pipeline author cannot change it | New API resource, authorization, recompilation of all pipelines when a policy changes | Later. Same file format as L3 |
| L6 External (CI tool over `dataflow.json`) | No product change after tags and lineage are in the JSON | Not enforced by the platform | Stays possible |

Content of the files:

| File | Statements | Owner |
|---|---|---|
| `program.sql` (`program_code`) | Tables, views, `TAG (...)` clauses, standalone `TAG rel[.col] (...)`, `CREATE TAG` | Pipeline author |
| `policy.sql` (new field `policy_sql`) | `CREATE POLICY ... AS query`, `CREATE VIEW` over the `lineage` schema. No tables, no connectors | Policy author |

Rules for the policy file:

| Rule | Decision |
|---|---|
| Empty policy file | No check. The lineage is still written to `dataflow.json` |
| Names | Policy views and policies have their own name space. They cannot be read from the program, and the program relations are visible to a policy only as rows of the catalog |
| Program version | A change of `policy_sql` increments the program version and starts a new SQL compilation, as a change of `udf_toml` does |
| Error positions | A message has the file name (`program.sql` or `policy.sql`), so the web console can open the correct editor |
| More than one policy file | Later (tenant-level set): the pipeline-manager gives the compiler more than one `--policy` argument |

## 7. Enforcement architecture

### 7.1 Where the lineage facts come from

| Option | Description | For | Against |
|---|---|---|---|
| E1 Calcite `RelMetadataProvider` | A new metadata kind (`Taint`) with one handler method for each `RelNode` class | Planner rules can read it. Calcite-idiomatic | 3 to 4 classes of boilerplate for each kind. Silent `null` for unknown nodes. Cache lives for one query. Works inside one plan, and Feldera views are separate plans (a view scan is a `TableScan`). `RelMdColumnOrigins` has one `derived` flag, no aggregate kind, no row influence, and returns `null` for `Window`. It would duplicate `DataLineage.java`. The reflective metadata API is deprecated (CALCITE-4544). It fixes the analysis to one question (taint). The taxonomy needs general facts |
| E2 Pass over the computed lineage in the compiler (decided) | `DataLineage` gives the one-hop graph. A new component derives the closure and fills the lineage catalog | Reuses the lineage on this branch. Spans and the error channel exist. Fails before circuit generation and before the Rust compilation. The standalone compiler checks policies too | The lineage becomes security-relevant: gaps G1 to G5 must be closed and each new plan node must be handled |
| E3 Separate tool over `dataflow.json` | A check in the pipeline-manager, `fda`, CI, or an external engine (Rego, Roc, Datalog) | Any rule language. Works across pipelines and versions | Second error channel. Not enforced unless the pipeline-manager calls it |

The planner does not need taint data, so E1 gives no benefit. E2 is the enforcement point. E3 stays open because the facts are in `dataflow.json`.

### 7.2 Where the policy queries are evaluated

| Option | Description | For | Against |
|---|---|---|---|
| V1 Calcite executor in the compiler (planned, after a spike) | The policy query is parsed and validated by the Feldera front end against the `lineage` schema, then run by Calcite's built-in executor (Enumerable convention or `org.apache.calcite.interpreter`) over in-memory tables | No new dependency: `calcite-core`, `calcite-linq4j` and `janino` are in `SQL-compiler/pom.xml`. One process, one error channel | Not verified by experiment. The executor implements Calcite's functions, not Feldera's `sqllib`: policy queries use a documented subset. The optimizer rules of the compiler are for DBSP, so the policy path needs its own small planner program |
| V2 Embedded Java SQL engine | The catalog is loaded into an in-memory database (for example SQLite by JDBC, which is a test dependency today) | Mature executor | A second SQL dialect and parser for policy text. A native library in the compiler jar. The literal check and spans need the Feldera parser too |
| V3 Small evaluator for a SQL subset | A Java interpreter for the validated `RelNode` plan of the policy: scan, filter, project, join, aggregate, semi and anti join | Full control. No dialect difference | New code to write and test |
| V4 Policies as Feldera views over catalog tables | The policy queries become views of a small Feldera program | Same dialect and functions as user programs. Live policy results across many pipelines | Needs a Rust compilation to check a program before its Rust compilation. Not for the compile path. A candidate for a later lineage service |

Spike for V1, before version 1 is planned: register the catalog tables as `ScannableTable`, run P1, P2 and P7 (join, `NOT IN`, `GROUP BY`, `LIKE`) through the Calcite executor from inside the compiler jar, and measure the start-up cost on a program with 500 views. If V1 fails, V3 is the fallback: policy queries have no recursion and use few operators.

### 7.3 Components

```
 pipeline: program_code          policy_sql (new)        previous dataflow.json
              |                       |                   (optional, later, T12)
              v                       v                          |
 pipeline-manager writes  program.sql    policy.sql              |
              |                       |                          |
              v                       v                          v
 +---------- SQL compiler (Java):  sql-to-dbsp program.sql --policy policy.sql ----------+
 | parser (ddl.ftl)          program: TAG, CREATE TAG                                    |
 |      |                    policy:  CREATE POLICY, CREATE VIEW                         |
 |      v                                                                                |
 | SqlToRelCompiler          tables, views, tags; optimized RelNode for each view        |
 |      v                                                                                |
 | DataLineage               one-hop edges, kind sets, reads, functions (G1 to G5)       |
 |      v                                                                                |
 | LineageCatalog (new)      closure: depends, flows with states and witness paths;      |
 |      |                    in-memory relations lineage.* (later prev.*), helper views  |
 |      v                                                                                |
 | PolicyCompiler (new)      validate each policy query against the lineage schema;      |
 |      |                    literal check for state and kind                            |
 |      v                                                                                |
 | PolicyEvaluator (new)     run each query; rows are violations                         |
 |      v                                                                                |
 | PolicyReporter (new)      row -> span in program.sql; path from the witness           |
 |      +--> CompilerMessages (with file name) --> stderr JSON (-je)                     |
 |      v                                                                                |
 | [stop on error]  else  circuit generation --> Rust                                    |
 |      +--> dataflow.json: lineage + tags + policies + violations                       |
 +---------------------------------------------------------------------------------------+
              |                                             |
              v                                             v
 pipeline-manager: SqlCompilerMessage (+ file)       external engines over dataflow.json
 web console: policy editor tab, tags and            (Rego, Roc, Datalog, CI), OpenLineage
 violations in the Data Lineage tab                  export
```

### 7.4 Code entry points

Compiler:

| Step | File | Change |
|---|---|---|
| Option | `sql-to-dbsp-compiler/SQL-compiler/src/main/java/org/dbsp/sqlCompiler/compiler/CompilerOptions.java` (near `--dataflow`, line 194) | New `--policy <file>`. Can occur more than one time later |
| Read the file | `.../sqlCompiler/CompilerMain.java`, `run()` (after `compiler.setEntireInput`, line 171) | Read the policy file. Give it to the compiler as a second source |
| Two sources | `.../compiler/errors/SourceFileContents.java` (`getSourceFileName` ignores the position today, line 182), `.../compiler/errors/CompilerMessages.java` (`toJson`, line 166) | Keep the text of both files. A message knows its file. JSON messages get a `file` field |
| Keywords | `SQL-compiler/src/main/codegen/config.fmpp` | Add `TAG`, `POLICY`, `SEVERITY` to the keywords and to the non-reserved list |
| Grammar | `SQL-compiler/src/main/codegen/includes/ddl.ftl` | `ColumnAttribute` (line 77): `TAG (...)`. `SqlCreateExtendedTable` (301) and `SqlCreateView` (372): `TAG (...)` clause. New productions for `TAG rel[.col] (...)`, `CREATE TAG`, `CREATE POLICY ... AS query`. `LatenessStatement` (104) is the model |
| Parse nodes | `.../compiler/frontend/parser/` | `SqlExtendedColumnDeclaration.java` gets tags. New `SqlTag.java`, `SqlCreateTag.java`, `SqlCreatePolicy.java` |
| Statement rules | `.../frontend/calciteCompiler/SqlToRelCompiler.java` (statement switch near line 2683) | `CREATE POLICY` only in the policy file. Tables only in the program. Policy queries and policy views are validated against the `lineage` schema |
| Registration | `.../compiler/DBSPCompiler.java:836` | Collect tags next to `declaredRelations`. Collect policies from the policy source |
| Lineage | `.../frontend/calciteCompiler/DataLineage.java` | G1: `Sources` keeps a set of kinds (line 107). G2: reads edge in `scan` (421). G3, G4: function and window flag in `aggregate` (469), `window` (492). Split "compute" from `writeJson` (244) |
| Catalog | New `.../frontend/calciteCompiler/LineageCatalog.java` | Closure with flow states and witness paths. Tables for the executor (`ScannableTable`, as used in `frontend/statements/CalciteTableDescription.java`). Helper views |
| Literal check | New visitor, run where `WarnFloatingPointEquality` runs (`SqlToRelCompiler.sqlToRel`) | Literals compared with `state` and `kind`. Warning for unknown tags |
| Evaluation and report | New `PolicyEvaluator.java`, `PolicyReporter.java` | Execution. Output convention. Mapping of rows to messages |
| Call site | `DBSPCompiler.compileInput()` (line 992), after all program statements | Run when a policy source is present. `CompilerMain.run()` stops on `hasErrors()` before `getFinalCircuit` |
| JSON | `DataLineage.writeJson`, `crates/ir/src/lineage.rs` | `tags`, `column_tags`, `reads`. Later `policies` and `violations` |
| Tests | `SQL-compiler/src/test/java/org/dbsp/sqlCompiler/compiler/sql/MetadataTests.java`. New `LineagePolicyTests.java` | Lineage fixes next to `dataflowLineage` (224). One fixture test for each reference rule P1 to P8, and the G1 fixture of section 5.3 |

Pipeline-manager and clients (the new field follows `udf_toml` in each place):

| Step | File | Change |
|---|---|---|
| Pipeline type | `crates/pipeline-manager/src/db/types/pipeline.rs:271` and `:346` | Field `policy_sql`. The version comment at line 357 lists it |
| Database | `crates/pipeline-manager/migrations/` (latest is `V38__staged_program.sql`) | New migration with a `policy_sql` column, default empty |
| Storage | `crates/pipeline-manager/src/db/operations/pipeline.rs`, `storage.rs`, `storage_postgres.rs` | Read and write the field. Program version increment |
| API | `crates/pipeline-manager/src/api/endpoints/pipeline_management.rs:114`, `:169`, `:225`. `openapi.json` | Field in the create, replace and patch bodies |
| Compiler call | `crates/pipeline-manager/src/compiler/sql_compiler.rs:743` (writes `program.sql`) and `:793` (arguments) | Write `policy.sql` to the working directory. Add `--policy` when the field is not empty |
| Messages | `crates/pipeline-manager/src/db/types/program.rs:106` (`SqlCompilerMessage`) | Optional `file` field |
| CLI | `crates/fda/src/cli.rs:638` (`udf_toml` arguments) | `--policy` file argument |
| Python SDK | `python/feldera/pipeline_builder.py:35` | `policy_sql` parameter |
| Web console | `js-packages/web-console/src/lib/services/pipelineManager.ts`. The editor tabs. `.../functions/lineage/types.ts`, `.../components/lineage/RelationNode.svelte` | Editor tab `policy.sql`. Messages open the correct file. Tags and violation path in the Data Lineage tab |

## 8. Error reporting

Each result row of a policy query is one violation. The compiler reports it as one message at the location of the row (`rel`, `col`), which is the sink of a flow rule. If the row has `src_rel` and `src_col`, the compiler adds one continuation message for each step of the shortest forbidden path in `lineage.flows`. Each step has the span that the lineage already stores (`span`, `column_spans`). The example is for rule P2.

```
program.sql:21:8: error: Lineage policy violation: policy 'no_raw_pii_in_public' forbids
value flow from columns tagged 'pii' to views like 'public\_%' unless aggregated.
Column 'public_orders.contact' contains 'users.email' (DERIVED).
   21 |        LOWER(c.email) AS contact
      |        ^^^^^^^^^^^^^^^^^^^^^^^^^
program.sql:4:5: step 1 of 3: 'users.email' has tag 'pii'
    4 |     email VARCHAR TAG (pii),
      |     ^^^^^
program.sql:12:27: step 2 of 3: 'customers_clean.email' copies 'users.email' (D:I)
   12 | CREATE LOCAL VIEW customers_clean AS SELECT id, email FROM users ...
      |                                                 ^^^^^
program.sql:21:8: step 3 of 3: 'public_orders.contact' is computed from 'customers_clean.email' (D:T)
policy.sql:12:1: the policy is declared here
```

| Topic | Decision |
|---|---|
| Result columns | The output convention of section 5.3: `rel`, `col` or `dst_rel`, `dst_col` for the location. `src_rel`, `src_col` for the source. `message`. Other columns are shown as `name = value` |
| File | A violation is reported in `program.sql`, with a last continuation message at the policy in `policy.sql`. An error in a policy query is reported in `policy.sql` |
| Row with no location in the program | A change rule can report a relation that no longer exists. The message is at the policy statement |
| Error type string | `Lineage policy violation` (the `error_type` field of `SqlCompilerMessage`) |
| Number of messages | One message for each (policy, sink column, source column). A limit for each policy stops a large number of messages |
| Path | Shortest forbidden path. All other sources are listed by name |
| Column with no span | `SELECT *` gives no column span. Use the span of the view name |
| Severity | `SEVERITY WARNING` uses the `warning` flag. The compilation continues |
| Machine output | Later: `violations` in `dataflow.json` with edge indexes. A SARIF 2.1.0 export maps a path to `codeFlows[].threadFlows[].locations[]` |
| Exceptions | An applied exception is reported as a warning with its reason, so it stays visible |

## 9. OpenLineage ColumnLineageDatasetFacet as vocabulary

The internal format stays the compact index format. The facet is a vocabulary and a possible export target.

| OpenLineage (facet 1-2-0) | Feldera lineage | Policy concept | Note |
|---|---|---|---|
| `DIRECT` / `IDENTITY` | `D:I` | RAW | Same |
| `DIRECT` / `TRANSFORMATION` | `D:T` | DERIVED | Same |
| `DIRECT` / `AGGREGATION` | `D:A` | AGGREGATED | Policy needs the function too (G3, G4) |
| `INDIRECT` / `FILTER` | `I:F` | INFLUENCE | Same |
| `INDIRECT` / `JOIN` | `I:J` | INFLUENCE | Same |
| `INDIRECT` / `GROUP_BY` | `I:G` | INFLUENCE | Same |
| `INDIRECT` / `SORT` | `I:S` | INFLUENCE | Same |
| `INDIRECT` / `WINDOW` | `I:W` | INFLUENCE | Same |
| `INDIRECT` / `CONDITIONAL` | `I:C` | INFLUENCE | Feldera stores it on the column, as the facet does |
| `masking: true` | Not present | MASKED, and "aggregate that hides values" | The spec says the list of masking functions depends on the source system. In Feldera the policy defines it (`THROUGH FUNCTION`, aggregate list) |
| `description` | Not present | Function names (G3, G5) | Free text in the facet |
| `fields.<col>.inputFields[]` | `lineage.columns[rel][col]` | | Facet uses `namespace`, `name`, `field` strings |
| `dataset[]` (dataset-level inputs) | `lineage.rows[rel]` | Row edges | Same idea |
| Job run event, input to output datasets | One hop, view to its direct inputs | | The facet is for each run and dataset. Feldera is for each program and relation |

| Finding | Consequence |
|---|---|
| The kind codes on this branch already follow the facet | Keep them. Do not invent new names |
| The Spark integration merges subtypes with precedence AGGREGATION, TRANSFORMATION, IDENTITY | This is the same merge as gap G1. It is correct for a catalog display and unsound for a policy |
| The facet has one `masking` bit and no function identity | Not sufficient as a policy input. The policy needs function names or sub-kinds |
| An export is a lossless mapping from `dataflow.json` | A later exporter can write the facet for external catalogs without a change of the internal format |

## 10. Prior art

| Source | What it does | What this design takes from it |
|---|---|---|
| Snowflake tags and propagation | `CREATE TAG ... PROPAGATE = ON_DEPENDENCY | ON_DATA_MOVEMENT`. `ALTER TABLE t MODIFY COLUMN c SET TAG ...`. Tag-based masking policies | `CREATE TAG` with allowed values. Propagation there copies tags and has no documented aggregate handling. This design computes reachability with flow states |
| Snowflake aggregation, projection and join policies | `AGGREGATION_CONSTRAINT(MIN_GROUP_SIZE => n)`. `PROJECTION_CONSTRAINT(ALLOW => false)` | Safe aggregate list (`COUNT`, `SUM`, `AVG`). VALUE or ANY flow scope matches the projection policy |
| Databricks Unity Catalog | `ALTER TABLE ... ALTER COLUMN c SET TAGS (...)`. ABAC `CREATE POLICY ... MATCH COLUMNS has_tag_value(...)`. Governed tag propagation (Beta) | The name `CREATE POLICY` and selectors by tag |
| BigQuery | Policy tags do not follow data into derived tables. Analysis rules: `aggregation_threshold_policy` with `privacy_unit_column` | Minimum group size counted in privacy units (section 3.6) |
| AWS Clean Rooms analysis rules | Each column has a role: aggregate, join or dimension. `outputConstraints` with a minimum | Group key restriction K3 and pattern check K1 |
| dbt | Column `meta`. Contracts check names and types only. Column lineage has no filter or join edges | Shows the need: no official PII propagation exists |
| Apache Atlas, Atlan, DataHub, Immuta | Classification propagation through lineage with switches (block at an edge, no propagation by default) | Exceptions must be explicit and visible |
| Trino with OPA, Ranger with Atlas | Query-time column masks and tag-based policies | Run-time model. Not a static check |
| Provenance semirings, why-provenance and where-provenance | Annotations combine along a plan: join multiplies, union adds | Value edges are where-provenance. Row edges are why-provenance |
| Denning's lattice model | Explicit and implicit flows | VALUE or ANY flow scope |
| DataLawyer | Policies as SQL over usage metadata | The core: policies as SQL over lineage relations |
| dbt-project-evaluator | Each rule is a SQL model over tables of the project graph. A result row is a violation. Rules for structure, fan-out (default 3), joins (7), chained views (5), documentation and test coverage | The core pattern, and shapes T1, T10, T11 |
| dbt-checkpoint, dbt-bouncer | Hooks such as `check-model-has-meta-keys`, `check-model-parents-schema`. `check_lineage_permitted_upstream_models` with a path pattern | Shapes T1, T7, T9 |
| dbt contracts and deprecations, SQLMesh | Breaking changes: a removed column, a changed type. `deprecation_date`. Breaking or non-breaking categories | Shape T12 |
| Open Data Contract Standard | Fields `classification`, `criticalDataElement`, `transformSourceObjects`. SLA `retention` | Metadata that tags must carry |
| Purview, Snowflake, Databricks, Atlas, OpenMetadata propagation | "Most restrictive is chosen". `ON_CONFLICT = ALLOWED_VALUES_SEQUENCE`. Blocked edges. Stop conditions | Shape T3 and ordered tag values |
| OpenMetadata policies, DataHub Metadata Tests | Predicates on one asset: `matchAnyTag('PII.Sensitive')`, `noOwner()`, and "all datasets ... must have an owner" | Shape T1. No lineage predicates: these tools check single nodes |
| LEGALEASE (IEEE S&P 2014) | `DENY DataType IPAddress UseForPurpose Advertising EXCEPT ALLOW DataType IPAddress:Truncated`, checked on a dataflow graph | Shapes T4, T5, T6 and the clause style of the short forms |
| PrivGuard (USENIX Security 2022) | `ALLOW SCHEMA HealthInformation AND FILTER age < 90 AND REDACT zip`. Static analysis gives a residual policy | Shapes T5, T13. The idea of obligations for T14 |
| Meta Policy Zones | Annotations on data. A flow must meet all requirements of the source. Reclassification after an approved step | Shapes T3, T6 |
| Provenance-based access control (Park, Nguyen, Sandhu) | Named dependencies defined by regular path expressions over provenance edges | `flows` as a named, compiler-defined path relation |
| ECB guide on risk data aggregation (BCBS 239) | Critical data elements with lineage to their sources | Shape T8 |
| CodeQL, Semgrep taint mode | Source, sink, barrier, additional steps, flow state. Path results in SARIF | The vocabulary and the path report |

URLs:

- OpenLineage facet: https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet and https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json
- OpenLineage Spark column lineage: https://openlineage.io/docs/integrations/spark/spark_column_lineage
- Snowflake: https://docs.snowflake.com/en/sql-reference/sql/create-tag , https://docs.snowflake.com/en/user-guide/object-tagging/propagation , https://docs.snowflake.com/en/user-guide/tag-based-masking-policies , https://docs.snowflake.com/en/user-guide/aggregation-policies , https://docs.snowflake.com/en/user-guide/projection-policies , https://docs.snowflake.com/en/user-guide/join-policies
- Databricks: https://docs.databricks.com/aws/en/database-objects/tags , https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies , https://docs.databricks.com/aws/en/admin/governed-tags/tag-propagation
- BigQuery: https://docs.cloud.google.com/bigquery/docs/column-level-security-intro , https://docs.cloud.google.com/bigquery/docs/analysis-rules
- AWS Clean Rooms: https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules-aggregation.html , https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules-list.html , https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules-custom.html
- dbt: https://docs.getdbt.com/reference/resource-configs/meta , https://docs.getdbt.com/docs/mesh/govern/model-contracts , https://docs.getdbt.com/docs/explore/column-level-lineage
- Catalogs: https://atlas.apache.org/1.1.0/ClassificationPropagation.html , https://docs.datahub.com/docs/automations/glossary-term-propagation , https://documentation.immuta.com/SaaS/integrations/snowflake/reference-guides/overview
- Trino OPA: https://trino.io/docs/current/security/opa-access-control.html
- Calcite: https://github.com/apache/calcite/blob/main/core/src/main/java/org/apache/calcite/rel/metadata/RelMdColumnOrigins.java , https://github.com/apache/calcite/blob/main/core/src/main/java/org/apache/calcite/rel/metadata/RelMdExpressionLineage.java , https://calcite.apache.org/javadocAggregate/org/apache/calcite/rel/metadata/RelMetadataQuery.html , https://issues.apache.org/jira/browse/CALCITE-4544
- Provenance: https://www.cs.ucdavis.edu/~green/papers/pods07.pdf (semirings), https://doi.org/10.1007/3-540-44503-X_20 (why and where), https://homepages.inf.ed.ac.uk/jcheney/publications/provdbsurvey.pdf (survey)
- Information flow: https://doi.org/10.1145/360051.360056 (Denning), https://homes.cs.washington.edu/~suciu/p49_camera_ready.pdf (DataLawyer), https://www.usenix.org/conference/usenixsecurity17/technical-sessions/presentation/mehta (Qapla)
- Taint tools: https://codeql.github.com/docs/writing-codeql-queries/creating-path-queries/ , https://docs.semgrep.dev/writing-rules/data-flow/taint-mode/overview , https://docs.oasis-open.org/sarif/sarif/v2.1.0/sarif-v2.1.0.html
- dbt rule tools: https://dbt-labs.github.io/dbt-project-evaluator/latest/rules/ , https://dbt-labs.github.io/dbt-project-evaluator/latest/customization/overriding-variables/ , https://github.com/dbt-checkpoint/dbt-checkpoint , https://godatadriven.github.io/dbt-bouncer/stable/checks/manifest/check_lineage/
- Change rules: https://docs.getdbt.com/reference/deprecations , https://sqlmesh.readthedocs.io/en/stable/concepts/plans/
- Contracts: https://bitol-io.github.io/open-data-contract-standard/latest/schema/ , https://bitol-io.github.io/open-data-contract-standard/latest/service-level-agreement/
- Label propagation: https://learn.microsoft.com/power-bi/enterprise/service-security-sensitivity-label-downstream-inheritance , https://docs.getcollate.io/how-to-guides/data-governance/automation , https://docs.atlan.com/product/integrations/automation/always-on/references/tag-propagation
- Single-node policy tools: https://docs.open-metadata.org/v1.13.x/how-to-guides/admin-guide/roles-policies/authorization , https://docs.datahub.com/docs/tests/metadata-tests , https://docs.cloudera.com/runtime/7.2.18/security-ranger-authorization/topics/security-ranger-tags-and-policy-evaluation.html
- Certification: https://docs.databricks.com/aws/en/data-governance/unity-catalog/certify-deprecate-data , https://help.tableau.com/current/online/en-us/dm_dqw.htm
- Research systems: https://www.andrew.cmu.edu/user/danupam/sen-guha-datta-oakland14.pdf (LEGALEASE), https://www.usenix.org/conference/usenixsecurity22/presentation/wang-lun (PrivGuard), https://engineering.fb.com/2024/08/27/security/privacy-aware-infrastructure-purpose-limitation-meta/ and https://engineering.fb.com/2025/07/23/security/policy-zones-meta-purpose-limitation-batch-processing-systems/ (Meta Policy Zones), https://mail.profsandhu.com/cs6393_s13/pbac%20model.pdf (PBAC)
- Regulations: https://gdpr-info.eu/art-5-gdpr/ , https://gdpr-info.eu/art-17-gdpr/ , https://www.ecfr.gov/current/title-45/part-164 , https://www.bis.org/bcbs/publ/d239.pdf , https://www.bankingsupervision.europa.eu/ecb/pub/pdf/ssm.supervisory_guides240503_riskreporting.en.pdf
- Roc: https://www.roc-lang.org/tutorial , https://raw.githubusercontent.com/roc-lang/roc/main/docs/langref/platforms.md , https://raw.githubusercontent.com/roc-lang/roc/main/docs/langref/modules.md , https://raw.githubusercontent.com/roc-lang/roc/main/docs/langref/functions.md , https://raw.githubusercontent.com/roc-lang/roc/main/docs/langref/statements.md , https://github.com/lukewilliamboswell/roc-platform-template-rust , https://github.com/lukewilliamboswell/roc-platform-template-zig , https://rtfeldman.com/roc-0.1.0 , https://github.com/roc-lang/roc/issues/13195
- Rego and OPA: https://www.openpolicyagent.org/docs/wasm , https://www.openpolicyagent.org/docs/policy-reference/builtins , https://www.openpolicyagent.org/docs/cli , https://www.openpolicyagent.org/docs/policy-language , https://www.openpolicyagent.org/docs/errors/rego-recursion-error/rule-name-is-recursive , https://github.com/open-policy-agent/opa-java-wasm , https://github.com/open-policy-agent/regal , https://github.com/borgeby/jarl , https://github.com/microsoft/regorus , https://www.cncf.io/projects/open-policy-agent-opa/ , https://github.com/open-policy-agent/opa/releases
- Rego type checker: https://www.openpolicyagent.org/docs/errors/rego-type-error/match-error.md , https://www.openpolicyagent.org/docs/errors/rego-type-error/arity-mismatch.md , https://raw.githubusercontent.com/open-policy-agent/opa/main/v1/ast/compile.go , https://github.com/open-policy-agent/opa/issues/3796
- JVM WebAssembly runtime: https://bytecodealliance.org/articles/endive-and-the-next-chapter-of-webassembly-on-the-jvm , https://github.com/bytecodealliance/endive , https://github.com/dylibso/chicory/releases
- Roc and the JVM: https://github.com/roc-lang/roc/issues/12741 , https://github.com/roc-lang/roc/issues/12778 , https://raw.githubusercontent.com/roc-lang/roc/main/src/glue/src/CGlue.roc , https://roc-lang.org/examples/Json/README.html , https://www.roc-lang.org/install/linux , https://openjdk.org/jeps/454 , https://openjdk.org/jeps/442
- Policy languages: https://github.com/google/cel-spec/blob/master/doc/langdef.md , https://github.com/StyraOSS/opa-java-wasm , https://central.sonatype.com/artifact/com.cedarpolicy/cedar-java , https://www.roc-lang.org/tutorial

Not verified by the research:

| Item | Note |
|---|---|
| Texts of the regulations | Not fetched again. The clause numbers are from memory |
| dbt-bouncer check names | From an older page |
| A vendor that enforces "certified reads only certified" natively | None found |
| Which Spark functions set `masking` | |
| Tag propagation in Collibra | |
| Syntax of the Snowflake entity-level aggregation policy | |
| If a Roc platform can name its own types in `requires` | |
| How a host passes lists and strings into a Roc `wasm32` module | No official document found |
| A Roc call from a JVM in practice | No example found |
| The Wasm features that the Roc backend emits | |
| Release years of some OPA and Chicory releases | The pages show no year |
| Roc, Rego, Datalog, CEL and YAML samples | Not compiled or run |
| SQL policies | Not run, because the evaluator does not exist yet |

## 11. Decisions, recommendation and phases

### 11.1 Decisions and their history

| Topic | Decision | History |
|---|---|---|
| Rule language | SQL queries over a lineage catalog. Each result row is a violation | Revision 1: narrow `FORBID FLOW` DDL (3 of 14 shapes). Revision 2: SQL core plus short forms. Revision 3: Roc recommended with maturity set aside. Revision 4: the user decided for SQL |
| Where policies live | A separate pipeline file `policy.sql` from version 1 | Revisions 1 and 2 started in the program SQL |
| Annotations | `TAG (...)` in the program SQL, with values | Unchanged since revision 1. Values and ordered values since revision 2 |
| Role of the compiler | Supplier of facts (catalog with closure and flow states) and evaluator of queries | Since revision 2 |
| Short forms | A readability layer for reviewers, defined by expansion to queries. Not in version 1 | Revision 2 had two forms in version 1 as the answer to verbosity. In revision 4, helper views and the `flows` output convention keep policies short |
| Roc | Recorded finding (section 5.8). Possible external engine later | Revision 3 |
| Rego | First choice if a second language is added (section 5.9) | Revision 4 |
| Lineage source | Pass over `DataLineage`, not `RelMetadataProvider` | Unchanged |
| Other decisions | Gaps G1 to G6, error report with path, OpenLineage as vocabulary | Unchanged |

### 11.2 Phases

| Phase | Scope | Shapes that work |
|---|---|---|
| 0 Base and spike | G1 (kind sets), G2 (reads edges), G6 (lineage without `--dataflow`), each with a test that fails first. Spike of the Calcite executor (section 7.2) | |
| 1 Version 1 | `TAG (...)` with optional value on columns, tables, views. Standalone `TAG`. Lineage catalog: `relations`, `columns`, `tags`, `reads`, `depends`, `edges`, `flows` (states RAW, DERIVED, AGGREGATED, INFLUENCE, with a fixed safe aggregate list) and the helper views. Pipeline field `policy_sql`, compiler option `--policy`, messages with a file name. `CREATE POLICY ... [SEVERITY] AS query` and `CREATE VIEW` in the policy file. Output convention. Literal check. Violation report with span and path. Golden-file policy tests. Tags in `dataflow.json` and in the Data Lineage tab. Policy editor tab | T1, T2, T4, T7, T8, T9, T10, T11, T13. T5 for aggregation. T6 with one tag for each purpose |
| 2 Declassification and governance | G3 to G5, `functions` on edges and flows. Ordered tag values and `CREATE TAG`. `EXPECT` statements. Exceptions with a reason. Tenant-level policy set. Short forms, if reviewers ask for them. Violation path highlight in the web console | T3, T5 complete |
| 3 Versions and thresholds | `prev` schema from the previous `dataflow.json`. Group key restriction and minimum group size pattern. SARIF and OpenLineage export | T12. Part of T14 as a pattern check |
| 4 Across pipelines | Tags on connector endpoints or a shared catalog. One lineage catalog for many pipelines (option V4 is a candidate). External engine (Rego) if there is demand | All shapes across pipelines |

## 12. Open questions for the user

| # | Question | Default if no answer |
|---|---|---|
| Q1 | Which shapes of section 1.2 are most important for the first users? The order decides the helper views and the facts in the first catalog | T1, T2, T4, T5, T7 first |
| Q2 | Policy queries run on Calcite's executor, so they can use Calcite's functions and not all of Feldera's. Is a documented subset acceptable? | Yes |
| Q3 | Can the policy file also have standalone `TAG rel.col (...)` statements, so that a governance role can tag relations and not edit the program? The decision says annotations are in the program SQL | No in version 1 |
| Q4 | Is a pipeline with an empty policy file compiled with no check, or does a tenant setting make a policy file mandatory? | No check |
| Q5 | Field and file names: `policy_sql` and `policy.sql`? | Yes |
| Q6 | Policy tests: is the golden-file form sufficient for version 1, with `EXPECT` statements later? Where do tests run: only in the user's CI with the compiler, or also from `fda`? | Golden file, tests in CI |
| Q7 | Is the schema of the lineage catalog a public, versioned contract from the first release? | Yes for `relations`, `columns`, `tags`, `reads`, `depends` and the helper views. `flows` is marked experimental |
| Q8 | Change rules (T12): what is the "previous version": the last deployed program or the last compiled one? | Last deployed. The pipeline-manager passes the previous `dataflow.json` |
| Q9 | Run-time shapes (T14: freshness, minimum group size): out of scope, a static pattern check, or generated obligations? | Out of scope until phase 3. Then a pattern check |
| Q10 | Exceptions: in the policy file (central) or on the view (local)? | In the policy file, with a reason |
| Q11 | Is the keyword `TAG` acceptable, or is a `WITH ('tags' = ...)` form preferred? | `TAG` clause |
| Q12 | Is a Rust UDF trusted as a declassifying function when a policy names it? | Yes, the policy author takes the responsibility |
| Q13 | Are materialized tables and views (ad hoc queries) in scope as sinks? | Not in version 1. `lineage.relations.materialized` lets a policy forbid them |
| Q14 | Is an external Rego engine wanted, and when? | Not before phase 4 |

## Appendix A. Research: Roc on a lineage platform

This appendix keeps the full evaluation of Roc from revision 3, with the corrections of revision 4 (section 5.9.2). Roc is not the chosen rule language (section 5.8). The evaluation ignores Roc maturity, as the user instructed. Section A.8 records the maturity risk.

A Roc application runs on a platform. The platform supplies the entry point contract, the data, a library of Roc modules, and all effects. The objections of revisions 1 and 2 (no fixpoint, no termination guarantee) judged Roc as a standalone language, with no platform.

### A.1 Facts about Roc used here

Roc 0.1.0, released 2026-11-30. Sources are in section 10.

| Fact | Status |
|---|---|
| A platform declares what the application must supply, for example `requires { main : Str -> Str }`. The required value can be a pure function | Verified in the language reference |
| A platform exposes modules written in Roc that the application imports (`exposes [...]`) | Verified |
| "Platforms have exclusive control over all I/O primitives" and "there are no escape hatches". An application cannot call other languages except through the platform | Verified. A policy file is sandboxed by construction |
| Pure functions "are not guaranteed to be total". Recursion is permitted | Verified. The host must bound run time |
| Official platform templates exist for Rust and Zig. `roc glue` generates bindings for Rust, Zig and C | Verified |
| A target can be an executable, a shared library, an archive, or `wasm32` | Verified. The three `wasm32` issues named in revision 3 are closed (section 5.9.2) |
| Top-level `expect` blocks are run by `roc test` | Verified |
| Whether `requires` can name types that the platform defines | Not verified. The sketch below assumes it |
| The samples below | Syntax follows the 0.1.0 tutorial and reference. Not compiled |

### A.2 Platform API sketch

The platform has two exposed modules. `Lineage` is the fact model of section 5.1 as typed values plus query functions. `Policy` is a library of rule combinators. It has the role of the short forms of section 5.3 (c).

```roc
platform "feldera-lineage"
    requires { rules : Graph -> List(Violation) }
    exposes [Lineage, Policy]
    packages {}
    provides { "roc_rules": rules }
```

```roc
# Lineage.roc: types

Node     : [Rel(Str), Col(Str, Str)]                 # a relation, or a column of a relation
RelKind  : [Table, View, LocalView]
EdgeKind : [Identity, Transformation, Aggregation,   # value edges (D:I, D:T, D:A)
            Filter, Join, GroupBy, Sort, Window, Conditional]   # row and condition edges
State    : [Raw, Derived, Aggregated, Influence]     # flow states of section 3.2

Relation : { name : Str, kind : RelKind, materialized : Bool, connectors : U64, columns : List(Str) }
Edge     : { src : Node, dst : Node, kind : EdgeKind, functions : List(Str) }
Flow     : { src : Node, dst : Node, state : State, functions : List(Str) }
Violation : { rule : Str, severity : [Error, Warning], at : Node,
              source : [None, Some(Node)], message : Str }

# Graph is a nominal type. The host fills it. Its methods:
#   Facts
views         : Graph -> List(Relation)
tables        : Graph -> List(Relation)
is_view       : Graph, Node -> Bool
is_table      : Graph, Node -> Bool
has_column    : Graph, Str, Str -> Bool
has_tag       : Graph, Node, Str -> Bool
tag_value     : Graph, Node, Str -> Try(Str, [NoTag])
level         : Graph, Node, Str, Str -> Try(U64, [NoTag])   # rank of the value of a tag on an ordered scale
tagged_cols   : Graph, Str -> List(Node)
tagged_rels   : Graph, Str -> List(Node)
#   One hop
reads         : Graph, Str -> List(Str)
edges_from    : Graph, Node -> List(Edge)
edges_into    : Graph, Node -> List(Edge)
#   Closure, computed by the host with the semantics of section 3
depends       : Graph, Str -> List(Str)
flows_from    : Graph, Node -> List(Flow)
flows_into    : Graph, Node -> List(Flow)    # for Rel(v): flows into v and into each column of v
#   Custom closure
reach         : Graph, List(Node), (Edge -> Bool) -> Set(Node)   # reachability over the edges that the predicate accepts
fixpoint      : Set(a), (Set(a) -> Set(a)) -> Set(a)             # least fixpoint of s -> s + step(s); bounded
#   Versions
previous      : Graph -> [None, Some(Graph)]
#   Helpers
rel_of        : Node -> Str
like          : Str, Str -> Bool             # SQL LIKE pattern
error         : Str, Node, [None, Some(Node)], Str -> Violation
warning       : Str, Node, [None, Some(Node)], Str -> Violation
fixture       : { ... } -> Graph             # builds a small graph for tests
```

```roc
# Policy.roc: combinators for the common shapes, written in Roc on top of Lineage

forbid_flow : Graph, { name : Str, from : List(Node), to : (Node -> Bool), states : List(State) } -> List(Violation)
read_only   : Graph, { name : Str, of : List(Relation), allowed : (Relation -> Bool) } -> List(Violation)
depend_on   : Graph, { name : Str, each : List(Node), on : (Node -> Bool) } -> List(Violation)
require_tag : Graph, { name : Str, on : List(Node), tag : Str } -> List(Violation)
downstream  : Graph, List(Node) -> List(Node)
```

Where each semantic part is implemented:

| Part | Where | Why |
|---|---|---|
| One-hop edges, kinds, functions | SQL compiler (`DataLineage.java`) | Needs the Calcite plan |
| `depends`, `flows` with flow states, shortest witness path | Host | Security-critical, one implementation for all rules |
| `reach` with a rule-supplied edge predicate | Platform module in Roc, or host | Custom barriers (for example, stop at relations with tag `declassified`) |
| `fixpoint` | Platform module in Roc | General monotone iteration: the combinator unions the step result with its input, so the set only grows, and the node universe is finite. A fuel argument inside the module bounds the number of rounds |
| Ordered labels | Host supplies ranks. `level` reads them | Lattice join is `max` over `level` |
| Version comparison | Host supplies `previous` | The host has the earlier `dataflow.json` |
| Source spans, flow path in messages | Host | `Violation` has only `at` and `source`. The host adds spans and the path |

### A.3 The reference rules P1 to P8 in Roc

```roc
app [rules] { pf: platform "https://.../feldera-lineage/0.1.0.tar.br" }

import pf.Lineage exposing [Graph, Node, Flow, Violation]
import pf.Policy

rules : Graph -> List(Violation)
rules = |g| [p1, p2, p3, p4, p5, p6, p7, p8].join_map(|rule| rule(g))

value_flow : Flow -> Bool
value_flow = |f| f.state != Influence

# P1 (T1, T2): each view that contains data from a pii column has an owner tag
p1 = |g| Policy.require_tag(g, {
    name: "pii_views_have_owner",
    on: Policy.downstream(g, g.tagged_cols("pii")).map(|n| Rel(Lineage.rel_of(n))),
    tag: "owner",
})

# P2 (T4, T5): no public_ view column contains a pii value, unless aggregated
p2 = |g| Policy.forbid_flow(g, {
    name: "no_raw_pii_in_public",
    from: g.tagged_cols("pii"),
    to: |n| g.is_view(n) and Lineage.like(Lineage.rel_of(n), "public\\_%"),
    states: [Raw, Derived],
})

# P3 (T3): no view column contains data with a sensitivity above the clearance of the view
exceeds : Graph, Node, Node -> Bool
exceeds = |g, src, view|
    match (g.level(src, "sensitivity", "sensitivity"), g.level(view, "clearance", "sensitivity")) {
        (Ok(s), Ok(c)) => s > c
        _ => False
    }

p3 = |g|
    g.tagged_cols("sensitivity").join_map(|src|
        g.flows_from(src)
            .keep_if(|f| f.state == Raw or f.state == Derived)
            .keep_if(|f| exceeds(g, src, Rel(Lineage.rel_of(f.dst))))
            .map(|f| Lineage.error("clearance", f.dst, Some(src), "sensitivity is above the clearance")))

# P4 (T7, T9, T10): a gold view reads, directly or indirectly, only certified tables
p4 = |g| Policy.read_only(g, {
    name: "gold_reads_certified",
    of: g.views().keep_if(|v| g.tag_value(Rel(v.name), "tier") == Ok("gold")),
    allowed: |s| s.kind != Table or g.has_tag(Rel(s.name), "certified"),
})

# P5 (T8): each cde view column traces by value to an authoritative table
p5 = |g| Policy.depend_on(g, {
    name: "cde_traces_to_authoritative",
    each: g.tagged_cols("cde").keep_if(|c| g.is_view(c)),
    on: |src| g.has_tag(Rel(Lineage.rel_of(src)), "authoritative"),
})

# P6 (T13): a view with a connector that reads a tenant_scoped table is constrained by its tenant_key
constrained_by : Graph, Str, Str -> Bool
constrained_by = |g, view, table|
    g.flows_into(Rel(view)).any(|f|
        Lineage.rel_of(f.src) == table
            and g.has_tag(f.src, "tenant_key")
            and (f.state == Raw or f.state == Influence))

p6 = |g|
    g.views().keep_if(|v| v.connectors > 0).join_map(|v|
        g.depends(v.name)
            .keep_if(|t| g.has_tag(Rel(t), "tenant_scoped"))
            .drop_if(|t| constrained_by(g, v.name, t))
            .map(|t| Lineage.error("tenant_isolation", Rel(v.name), Some(Rel(t)), "the tenant key does not constrain the view")))

# P7 (T11): no view reads more than 8 relations
p7 = |g|
    g.views()
        .keep_if(|v| g.reads(v.name).len() > 8)
        .map(|v| Lineage.warning("max_fan_in", Rel(v.name), None, "reads ${g.reads(v.name).len().to_str()} relations"))

# P8 (T12): no column of a contract view is removed
p8 = |g|
    match g.previous() {
        None => []
        Some(old) =>
            old.views()
                .keep_if(|v| old.has_tag(Rel(v.name), "contract"))
                .join_map(|v|
                    v.columns
                        .drop_if(|c| g.has_column(v.name, c))
                        .map(|c| Lineage.error("contract_columns_stay", Rel(v.name), None, "column ${c} was removed")))
    }
```

### A.4 Custom closure and a rule test

A rule with its own closure (the Atlas "blocked propagation" shape, not expressible with the fixed `flows`):

```roc
# Columns that PII reaches, where a relation with tag declassified stops the propagation
tainted : Graph -> Set(Node)
tainted = |g|
    g.reach(g.tagged_cols("pii"), |e| !g.has_tag(Rel(Lineage.rel_of(e.dst)), "declassified"))

# The same with the general combinator
tainted2 : Graph -> Set(Node)
tainted2 = |g|
    Lineage.fixpoint(Set.from_list(g.tagged_cols("pii")), |seen|
        Set.from_list(
            seen.to_list()
                .join_map(|n| g.edges_from(n))
                .drop_if(|e| g.has_tag(Rel(Lineage.rel_of(e.dst)), "declassified"))
                .map(|e| e.dst)))
```

A rule test, run by `roc test` with no pipeline and no compiler:

```roc
expect {
    g = Lineage.fixture({
        tables: [("users", ["id", "email"])],
        views: [("public_v", ["email"]), ("public_n", ["n"])],
        tags: [(Col("users", "email"), "pii")],
        edges: [
            (Col("users", "email"), Col("public_v", "email"), Identity),
            (Col("users", "email"), Col("public_n", "n"), Aggregation),
        ],
    })
    p2(g).map(|v| v.at) == [Col("public_v", "email")]
}
```

Limit of this test form, found in revision 4: the fixture graph is built by hand, so the test checks the rule and not the lineage analysis. A SQL fixture test (section 5.3) runs the real compiler and also finds lineage defects such as G1.

### A.5 Termination and safety with a platform

| Concern | With the platform |
|---|---|
| No fixpoint in the language | `depends`, `flows`, `reach` and `fixpoint` are platform functions. The reference rules P1 to P8 use no recursion |
| No termination guarantee | The language still permits recursion in application code. The platform cannot remove that. The host bounds it: the policy runs in a separate process with a time limit, or as `wasm32` with a fuel limit. The platform combinators are bounded by construction. A time-out is reported as a policy error |
| Policy code is code | The application is pure and can call only what the platform exposes. It has no file, network or process access. A tenant can supply a policy file without a risk to the host. Rego and SQL have the same property. A Rust or Python rule script does not |

### A.6 Ergonomics against the other candidates

The SQL column is corrected for revision 4 (views, output convention, literal check, fixture tests).

| Criterion | Roc on the platform | SQL over the catalog | Datalog | Fixed DDL |
|---|---|---|---|---|
| Lines for P1 to P8 | About 60, of which 4 rules are one combinator call | About 50 with helper views (about 55 in the first form, appendix C.1) | About 18 | 4 rules only |
| Types | Static. Edge kinds and states are tag unions: `f.state == Rawx` is a compile error. Tag names stay strings | Columns are checked against the catalog schema. Literals for `state` and `kind` are checked by the compiler (section 5.3). Tag names give a warning | Typed relations. Constants are strings | Checked by the grammar |
| Match on edge kinds | `match e.kind { ... }` is exhaustive. A new kind in the platform makes each rule that matches on kinds fail to compile until it handles the kind | `CASE` with no exhaustiveness check | One clause for each kind. A missing kind is silent | Not applicable |
| Reuse | Functions and modules. `value_flow`, `exceeds`, `constrained_by` above are ordinary functions. An organization can publish its own rule package | Views: helper views of the catalog and `CREATE VIEW` in the policy file. No parameters: a view cannot take an argument as a function can | Shared predicates | None |
| New short forms | A new function in a Roc library. No compiler release. Users can write their own | A view by the user for a fixed condition. A parameterized short form is a grammar change | A new predicate | A grammar change |
| Custom closure | `reach` with a predicate, or `fixpoint` | Not possible in version 1 (no recursion in policy queries). Only the closures that the catalog supplies | Native | No |
| Violation values | Typed records. Severity and message in the same place as the logic | Result column convention. `SELECT f.*` gives the path | Tuples | Fixed |
| Error messages for the rule author | Type errors that name the expected and the actual type | SQL validation errors with Feldera spans | Type and stratification errors | Parse errors with Feldera spans |
| Tests | `expect` with a hand-built fixture graph, run by `roc test`, with no pipeline | SQL fixture compiled by the real compiler. The test covers the rule and the lineage analysis | Fact files for each case | None |
| Run-time bound | By the host (time or fuel) | By construction | By construction | By construction |
| Same language as the program | No | Yes | No | Yes |
| Readable by a compliance reviewer | Combinator calls read as configuration. Custom rules are code | Medium. Short forms can be added | Low | High |

Where Roc stays ahead after the SQL improvements: parameterized reuse (functions), custom closures, exhaustive `match` when a new state is added, and user-defined short forms. Where SQL is ahead: no second language, one error channel in the compiler, and tests that cover the lineage analysis.

### A.7 How a host would run it

The lineage must leave the JVM heap in each option, because a Roc application is native code or WebAssembly. The table has the corrections of section 5.9.2.

| Option | Flow | For | Against |
|---|---|---|---|
| R1 Rust host in the pipeline-manager, native subprocess | The SQL compiler writes `dataflow.json`. The manager builds `policy.roc` against the platform (`roc build`), runs the result with the lineage on standard input, reads violations, and maps them to `SqlCompilerMessage` with spans. This happens after the SQL compilation and before the Rust compilation | Roc has an official Rust platform template and Rust glue. `crates/ir/src/lineage.rs` already has the lineage types. The manager already starts a JVM and `cargo` as subprocesses, and already compiles user code (`udf.rs`). A process boundary gives the time limit. The closure is implemented one time in Rust and can be reused by `fda` and CI | The standalone `sql-to-dbsp` CLI does not check policies. The `roc` binary must be in the manager image. One more build step (the release post reports build times below 1 s for 66,000 lines) |
| R2 `wasm32` module, run in-process | `roc build --target=wasm32`. The manager (a Rust WASM runtime) or the JVM compiler (Endive, the pure-Java runtime that was named Chicory) runs it with a fuel limit | In-process. Fuel gives a deterministic bound. Works from the JVM too. Correction: the three `wasm32` issues named in revision 3 are closed, and no open issue has the `wasm` label. `--opt=size` avoids the one fix that is in 0.1.1 | How a host passes lists and records into the module has no official document. One JSON string in and one out is the simple pattern. Not tested: no example of a Roc module in a JVM runtime was found |
| R3 Native call from the JVM compiler | The compiler loads the built policy as a C ABI library. Correction: this is a normal path, not a special one. `roc glue` with `CGlue.roc` generates the C header. JNI works on Java 19. The Java foreign function API is preview in Java 19 to 21 and final in Java 22 | One error channel in the compiler. The CLI checks too | A native crash or an endless loop takes the compiler down (no process boundary). The value layout has no stability guarantee. The glue is generated again for each Roc release. The compiler distribution gets native parts for each platform |
| R4 Subprocess from the JVM compiler | As R1, started by `CompilerMain` | The CLI checks too. Process boundary | The host is still Rust or Zig, so the compiler distribution gets native parts for each platform |

The platform host can be written in Rust. This is the common choice for Roc platforms, and it fits Feldera: the facts are already Rust types in `crates/ir`.

Components for R1:

```
 program.sql (tables, views, TAG)            policy.roc (+ tenant policy package)
      |                                            |
      v                                            |
 SQL compiler (Java)                               |
   DataLineage: one-hop edges, kinds,              |
   reads, functions, tags (G1 to G5)               |
      |                                            |
      v                                            v
 dataflow.json ------------> pipeline-manager (Rust) ----------------------+
                             | crates/ir: lineage types, closure           |
                             |   (depends, flows with states, witness)     |
                             | roc build policy.roc + lineage platform     |
                             | run policy (subprocess, time limit)         |
                             |   in:  Graph (and previous Graph)           |
                             |   out: List(Violation)                      |
                             | violation -> span + path -> SqlCompilerMessage
                             | [stop on error] else Rust compilation       |
                             +---------------------------------------------+
                                       |
                                       v
                             web console: tags, violations, path highlight
```

Code entry points for R1:

| Step | File | Change |
|---|---|---|
| One-hop facts | `sql-to-dbsp-compiler/.../frontend/calciteCompiler/DataLineage.java` | G1 to G5. Tags, `reads` and function names in `dataflow.json` |
| Types and closure | `crates/ir/src/lineage.rs` | Tags, reads. `depends`, `flows` with flow states and witness paths |
| Host and platform | New crate, for example `crates/lineage-policy/` | Rust host (reads lineage, calls `rules`, writes violations) and the Roc modules `Lineage.roc`, `Policy.roc` |
| New pipeline file | `crates/pipeline-manager/src/db/types/pipeline.rs:271` and the API | `policy_roc` next to `udf_rust`, `udf_toml` |
| Call site | `crates/pipeline-manager/src/compiler/sql_compiler.rs`, after `dataflow.json` is read (line 977) | Build and run the policy. Stop on an error |
| Messages | `crates/pipeline-manager/src/db/types/program.rs:106` | Violations as `SqlCompilerMessage`. Roc compile errors as a separate message kind for the policy file |

### A.8 Risk line

Roc 0.1.0 was released on 2026-11-30 with the statements "0.1 is not 1.0" and "not to expect stability". The syntax changed in the compiler rewrite. Value layout across the host boundary has no stability guarantee.

### A.9 The comparison of revision 3: SQL (A) against Roc (B)

Revision 3 recommended B with maturity set aside. The user decided for A in revision 4. The comparison is kept as it was, with the SQL rows corrected.

| Topic | A: SQL over the catalog | B: Roc on a lineage platform |
|---|---|---|
| Coverage of the 14 shapes | 13 | 13 |
| Short forms for common shapes | Views by the user. Statements need compiler grammar | Library functions. Users can add their own |
| Types and exhaustiveness | Catalog schema and literal check | Static types, exhaustive `match` |
| Rule tests | SQL fixtures with the real compiler | `expect`, `roc test` |
| Custom closure | Not in version 1 | `reach`, `fixpoint` |
| Run-time bound | By construction | Time limit in the host |
| New language and toolchain | No | Yes |
| Enforcement point | SQL compiler | Pipeline-manager (R1) |
| Largest technical unknown | Calcite executor inside the compiler | Roc stability and the host boundary |

Decision rule of revision 3:

| If | Then |
|---|---|
| The Roc toolchain risk is acceptable, and rules are written by a platform or governance role as a tested, shared library | B |
| No new language is acceptable | A |

Phases of revision 3 for B (not the plan):

| Phase | Scope |
|---|---|
| 0 | Common base: G1, G2, G6, `TAG`, facts in `dataflow.json`, closure in `crates/ir` |
| 1 | Lineage platform with a Rust host, `Lineage.roc`, `Policy.roc`, and `policy.roc` as a pipeline file. The pipeline-manager runs the policy with a time limit |
| 2 | `reach`, `fixpoint`, ordered tag values, tenant-level policy package |
| 3 | `previous` graph |
| 4 | Across pipelines |

## Appendix B. Research: the flow rules R1 to R3 in each language (revision 1)

Revision 1 compared the languages on three flow rules. Later revisions replaced these with the eight rules P1 to P8. The samples are kept because they show one thing that the later samples do not: transitive closure written in each language, with no `flows` relation from the compiler.

| Rule | Text |
|---|---|
| R1 | No column of a view with name `public_%` depends by value on a column with tag `pii`, unless through an aggregation |
| R2 | A column with tag `secret` reaches no view, also not by row influence, unless through `SHA256` or `MASK` |
| R3 | Each view with tag `export` reads only tables with tag `region = 'eu'` |

Assumed host relations: `edge(src, dst, kind, fn)`, `tag(node, key, value)`, `relation(id, name, kind)`, `col(id, rel)`, `scan(view, table)`. The samples are not tested.

### B.1 Narrow SQL DDL

```sql
CREATE POLICY no_raw_pii_in_public
    FORBID VALUE FLOW
    FROM COLUMNS TAGGED pii
    TO VIEWS LIKE 'public\_%' ESCAPE '\'
    UNLESS AGGREGATED;

CREATE POLICY secrets_stay_inside
    FORBID ANY FLOW
    FROM COLUMNS TAGGED secret
    TO VIEWS
    UNLESS THROUGH FUNCTION (SHA256, MASK);

CREATE POLICY export_only_eu
    REQUIRE VIEWS TAGGED export
    READ ONLY TABLES TAGGED region = 'eu';
```

Extensions in the same form:

```sql
CREATE POLICY payroll_reports SEVERITY WARNING
    FORBID VALUE FLOW
    FROM COLUMNS TAGGED confidential
    TO VIEWS LIKE 'report\_%' ESCAPE '\'
    UNLESS AGGREGATED WITH (AVG, SUM, COUNT) MIN GROUP SIZE 10
    EXCEPT VIEW report_audit REASON 'Approved by the DPO, ticket 1234';
```

Grammar sketch:

```
policy    := CREATE POLICY name [SEVERITY (ERROR | WARNING)] (forbid | require)
forbid    := FORBID (VALUE | ANY) FLOW FROM selector TO selector
             [UNLESS barrier (OR barrier)*] (EXCEPT exception)*
require   := REQUIRE selector READ ONLY selector
selector  := (COLUMNS | TABLES | VIEWS | RELATIONS) [TAGGED tag [= 'value']] [LIKE 'pattern' [ESCAPE 'c']]
barrier   := AGGREGATED [WITH '(' function (',' function)* ')'] [MIN GROUP SIZE integer]
           | THROUGH FUNCTION '(' function (',' function)* ')'
exception := (VIEW | TABLE) name REASON 'text'
```

This DDL is the origin of the short forms of section 5.3 (c).

### B.2 SQL with a recursive query

```sql
-- R1
WITH RECURSIVE r(src, dst) AS (
    SELECT e.src, e.dst FROM edge e JOIN tag t ON t.node = e.src AND t.key = 'pii'
    WHERE e.kind IN ('D:I', 'D:T')
  UNION
    SELECT r.src, e.dst FROM r JOIN edge e ON e.src = r.dst
    WHERE e.kind IN ('D:I', 'D:T'))
SELECT r.src, r.dst
FROM r JOIN col c ON c.id = r.dst JOIN relation v ON v.id = c.rel
WHERE v.kind = 'view' AND v.name LIKE 'public\_%' ESCAPE '\';

-- R2: same recursion, all edge kinds, stop at edges with fn IN ('SHA256', 'MASK').

-- R3
SELECT s.view, s.table FROM scan s
JOIN tag tv ON tv.node = s.view AND tv.key = 'export'
WHERE NOT EXISTS (SELECT 1 FROM tag t
                  WHERE t.node = s.table AND t.key = 'region' AND t.value = 'eu');
```

### B.3 Datalog (Soufflé style)

```prolog
.decl edge(s:symbol, d:symbol, k:symbol, fn:symbol)             .input edge
.decl tag(n:symbol, k:symbol, v:symbol)                         .input tag
.decl colOf(c:symbol, rel:symbol, rname:symbol, rkind:symbol)   .input colOf
.decl scan(v:symbol, t:symbol)                                  .input scan

.decl r1(s:symbol, d:symbol)
r1(s, d) :- tag(s, "pii", _), edge(s, d, k, _), (k = "D:I" ; k = "D:T").
r1(s, d) :- r1(s, m), edge(m, d, k, _), (k = "D:I" ; k = "D:T").
.decl v1(s:symbol, d:symbol)  .output v1
v1(s, d) :- r1(s, d), colOf(d, _, n, "view"), match("public_.*", n).

.decl r2(s:symbol, d:symbol)
r2(s, d) :- tag(s, "secret", _), edge(s, d, _, f), f != "SHA256", f != "MASK".
r2(s, d) :- r2(s, m), edge(m, d, _, f), f != "SHA256", f != "MASK".
.decl v2(s:symbol, d:symbol)  .output v2
v2(s, d) :- r2(s, d), colOf(d, _, _, "view").

.decl euOk(t:symbol)
euOk(t)  :- tag(t, "region", "eu").
.decl v3(v:symbol, t:symbol)  .output v3
v3(v, t) :- tag(v, "export", _), scan(v, t), !euOk(t).
```

### B.4 Rego (OPA)

Rego forbids user-written recursion. Reachability uses the built-in `graph.reachable` on an adjacency map that is filtered first.

```rego
package lineage
import rego.v1

value_adj := {s: {e.dst | some e in input.edges; e.src == s; e.kind in {"D:I", "D:T"}} |
              some x in input.edges; s := x.src}

deny contains msg if {                                   # R1
    some c in input.columns; "pii" in c.tags
    some d in graph.reachable(value_adj, {c.id})
    v := input.relations[input.col_rel[d]]
    v.kind == "view"; startswith(v.name, "public_")
    msg := sprintf("R1: %s reaches %s", [c.id, d])
}

not_sanitized := {s: {e.dst | some e in input.edges; e.src == s; not e.fn in {"SHA256", "MASK"}} |
                  some x in input.edges; s := x.src}

deny contains msg if {                                   # R2
    some c in input.columns; "secret" in c.tags
    some d in graph.reachable(not_sanitized, {c.id}); d != c.id
    input.relations[input.col_rel[d]].kind == "view"
    msg := sprintf("R2: %s reaches %s", [c.id, d])
}

deny contains msg if {                                   # R3
    some v in input.relations; "export" in v.tags
    some t in input.scans[v.id]; input.relations[t].tags.region != "eu"
    msg := sprintf("R3: %s reads %s", [v.name, t])
}
```

Note from section 5.9.1: `sprintf` is not in the Wasm module. A policy for `opa-java-wasm` returns objects.

### B.5 CEL

CEL has no recursion. The host supplies `reaches(src, dst, kinds, barriers)`. CEL only combines predicates.

```
// R1, evaluated for each (src, view)
!(src.tags.exists(t, t == "pii") && view.name.startsWith("public_")
  && view.columns.exists(c, reaches(src.id, c, ["D:I", "D:T"], [])))
// R2
!(src.tags.exists(t, t == "secret")
  && outputs.exists(c, reaches(src.id, c, ALL_KINDS, ["SHA256", "MASK"])))
// R3
!view.tags.exists(t, t == "export") || view.scans.all(t, t.tags["region"] == "eu")
```

### B.6 Cedar

Cedar decides `permit` or `forbid` for one request. The host must enumerate the pairs and put the path facts into the context.

```cedar
forbid(principal is Column, action == Action::"flowTo", resource is ViewColumn)
when { principal.tags.contains("pii") && resource.view.name like "public_*" && !context.onlyViaAggregation };

forbid(principal is Column, action == Action::"flowTo", resource is ViewColumn)
when { principal.tags.contains("secret") && !context.sanitizedBy.containsAny(["SHA256", "MASK"]) };

forbid(principal is View, action == Action::"read", resource is Table)
when { principal.tags.contains("export") && resource.region != "eu" };
```

### B.7 YAML rule data

```yaml
- id: R1
  from: {column_tag: pii}
  to: {view_like: "public_%"}
  flow: value
  unless: [aggregated]
- id: R2
  from: {column_tag: secret}
  to: {views: all}
  flow: any
  unless: [{functions: [SHA256, MASK]}]
- id: R3
  require: {view_tag: export}
  reads_only: {table_tag: {region: eu}}
```

### B.8 Roc, with one platform helper

```roc
Kind : [Identity, Transformation, Aggregation, Filter, JoinKey, GroupKey]
Edge : { src : Str, dst : Str, kind : Kind, func : Str }
Violation : { rule : Str, source : Str, sink : Str, path : List(Edge) }

rules : Lineage -> List(Violation)
rules = |g| r1(g).concat(r2(g)).concat(r3(g))

r1 = |g| {
    value_edge = |e| match e.kind { Identity => Bool.true, Transformation => Bool.true, _ => Bool.false }
    g.cols_tagged("pii").flat_map(|c|
        g.reachable_paths(c, value_edge)       # platform helper
            .keep_if(|p| g.view_of(p.sink).name.starts_with("public_"))
            .map(|p| { rule: "R1", source: c, sink: p.sink, path: p.edges }))
}

r2 = |g| {
    ok = |e| !(["SHA256", "MASK"].contains(e.func))
    g.cols_tagged("secret").flat_map(|c|
        g.reachable_paths(c, ok).keep_if(|p| g.is_view_col(p.sink))
            .map(|p| { rule: "R2", source: c, sink: p.sink, path: p.edges }))
}

r3 = |g| g.views_tagged("export").flat_map(|v|
    v.scans.drop_if(|t| g.tag(t, "region") == Ok("eu"))
        .map(|t| { rule: "R3", source: t, sink: v.name, path: [] }))
```

This sample uses older names (`Bool.true`, `flat_map`). Appendix A has the syntax of Roc 0.1.0.

### B.9 Comparison of revision 1 (for R1 to R3)

| Criterion | SQL DDL | SQL with recursion | Datalog | Rego | CEL | Cedar | YAML | Roc |
|---|---|---|---|---|---|---|---|---|
| Lines for R1 | 5 | 11 | 3 | 8 | 2 plus host function | 2 plus host context | 5 | 8 plus host helper |
| Path constraint by edge kind | Built in | `WITH RECURSIVE` | Native | Built-in on a filtered map | Host function only | No (host context) | Built in | Manual recursion or host helper |
| New rule shapes without a compiler release | No | Yes | Yes | Yes | Partly | No | No | Yes |
| Always terminates | Yes | Yes with UNION | Yes | Yes | Yes | Yes | Yes | No (general recursion) |
| Violation path in the result | Compiler builds it | Lost unless collected in an array | Needs provenance mode | Manual | Host | Host | Compiler builds it | Easy: records and lists |
| Error quality for the rule author | Best: Feldera spans | SQL errors | Good types | Weak: undefined rules give nothing | Good | Good, wrong model | Schema errors | Very good |
| Readable by a compliance reviewer | High | Low | Low | Low | Medium | Medium | High | Low |

Other candidates that the research named, with one line each:

| Candidate | Note |
|---|---|
| Regular path queries | "No path from a `pii` column to a `public_` column that avoids aggregation" is a regular path constraint. Decidable in polynomial time by a search over the product of the graph with an automaton. The flow states of section 3.2 are this automaton |
| SQL/PGQ (SQL:2023 part 16), GQL | Path patterns with edge predicates. Calcite does not support them |
| Cypher | Variable-length paths by edge type. Needs a graph database |
| Starlark | Terminating, Python-like, host functions. A JVM implementation exists |
| CUE, KCL, Pkl | Constraint or configuration languages. Awkward for graphs |
| SHACL with SPARQL property paths | Real path queries on the JVM (Jena, RDF4J). Heavy |

## Appendix C. Research: earlier forms from revisions 2 and 3

### C.1 The first SQL form of P1 to P8 (revision 2)

This form has no helper views and uses the result columns `rel`, `col`, `source_rel`, `source_col`. Section 5.3 replaces it. It is the form that the Roc comparison counted as about 55 lines.

```sql
-- P1
CREATE POLICY pii_views_have_owner AS
SELECT DISTINCT f.dst_rel AS rel, f.src_rel AS source_rel, f.src_col AS source_col
FROM lineage.flows f
JOIN lineage.tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii'
WHERE f.state <> 'INFLUENCE'
  AND NOT EXISTS (SELECT 1 FROM lineage.tags o
                  WHERE o.rel = f.dst_rel AND o.col IS NULL AND o.tag = 'owner');

-- P2
CREATE POLICY no_raw_pii_in_public AS
SELECT f.dst_rel AS rel, f.dst_col AS col, f.src_rel AS source_rel, f.src_col AS source_col
FROM lineage.flows f
JOIN lineage.tags s ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'pii'
JOIN lineage.relations v ON v.rel = f.dst_rel AND v.kind = 'view'
WHERE v.rel LIKE 'public\_%' ESCAPE '\' AND f.state IN ('RAW', 'DERIVED');

-- P3
CREATE POLICY clearance AS
SELECT f.dst_rel AS rel, f.dst_col AS col, f.src_rel AS source_rel, f.src_col AS source_col
FROM lineage.flows f
JOIN lineage.tags s        ON s.rel = f.src_rel AND s.col = f.src_col AND s.tag = 'sensitivity'
JOIN lineage.tag_values sr ON sr.tag = 'sensitivity' AND sr.value = s.value
JOIN lineage.tags c        ON c.rel = f.dst_rel AND c.col IS NULL AND c.tag = 'clearance'
JOIN lineage.tag_values cr ON cr.tag = 'sensitivity' AND cr.value = c.value
WHERE f.state IN ('RAW', 'DERIVED') AND sr.rank > cr.rank;

-- P4
CREATE POLICY gold_reads_certified AS
SELECT d.rel AS rel, d.source AS source_rel
FROM lineage.depends d
JOIN lineage.tags g      ON g.rel = d.rel AND g.col IS NULL AND g.tag = 'tier' AND g.value = 'gold'
JOIN lineage.relations t ON t.rel = d.source AND t.kind = 'table'
WHERE NOT EXISTS (SELECT 1 FROM lineage.tags c
                  WHERE c.rel = d.source AND c.col IS NULL AND c.tag = 'certified');

-- P5
CREATE POLICY cde_traces_to_authoritative AS
SELECT c.rel, c.col
FROM lineage.tags c
JOIN lineage.relations v ON v.rel = c.rel AND v.kind <> 'table'
WHERE c.tag = 'cde' AND c.col IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM lineage.flows f
                  JOIN lineage.tags a ON a.rel = f.src_rel AND a.col IS NULL AND a.tag = 'authoritative'
                  WHERE f.dst_rel = c.rel AND f.dst_col = c.col AND f.state <> 'INFLUENCE');

-- P6
CREATE POLICY tenant_isolation AS
SELECT d.rel AS rel, d.source AS source_rel
FROM lineage.depends d
JOIN lineage.relations v ON v.rel = d.rel AND v.connectors > 0
JOIN lineage.tags t      ON t.rel = d.source AND t.col IS NULL AND t.tag = 'tenant_scoped'
WHERE NOT EXISTS (SELECT 1 FROM lineage.flows f
                  JOIN lineage.tags k ON k.rel = f.src_rel AND k.col = f.src_col AND k.tag = 'tenant_key'
                  WHERE f.src_rel = d.source AND f.dst_rel = d.rel
                    AND f.state IN ('RAW', 'INFLUENCE'));

-- P7
CREATE POLICY max_fan_in SEVERITY WARNING AS
SELECT r.rel AS rel, 'reads ' || CAST(COUNT(*) AS VARCHAR) || ' relations' AS message
FROM lineage.reads r GROUP BY r.rel HAVING COUNT(*) > 8;

-- P8
CREATE POLICY contract_columns_stay AS
SELECT p.rel AS rel, 'column ' || p.col || ' was removed' AS message
FROM prev.columns p
JOIN prev.tags t ON t.rel = p.rel AND t.col IS NULL AND t.tag = 'contract'
WHERE NOT EXISTS (SELECT 1 FROM lineage.columns c WHERE c.rel = p.rel AND c.col = p.col);
```

### C.2 Roc samples of revision 2 (no `Policy` library)

Revision 2 wrote three rules directly on the fact lists. Appendix A.3 has the later form.

```roc
Violation : { rule : Str, rel : Str, col : Str, message : Str }

p3 = |g|
    g.flows
        .keep_if(|f| f.state == Raw or f.state == Derived)
        .keep_if(|f|
            match (g.tag_rank(f.src, "sensitivity"), g.rel_tag_rank(f.dst_rel, "clearance")) {
                (Ok(s), Ok(c)) => s > c
                _ => Bool.false
            })
        .map(|f| { rule: "P3", rel: f.dst_rel, col: f.dst_col, message: "exceeds clearance" })

p5 = |g|
    g.cols_tagged("cde")
        .drop_if(|c| g.flows.any(|f|
            f.dst == c and f.state != Influence and g.rel_has_tag(f.src_rel, "authoritative")))
        .map(|c| { rule: "P5", rel: c.rel, col: c.col, message: "no authoritative source" })

p7 = |g|
    g.relations
        .keep_if(|v| g.reads.count_if(|r| r.rel == v.rel) > 8)
        .map(|v| { rule: "P7", rel: v.rel, col: "", message: "reads too many relations" })

rules : Lineage -> List(Violation)
rules = |g| p3(g).concat(p5(g)).concat(p7(g))
```

Assessment of Roc in revisions 1 and 2, as a standalone language:

| For | Against |
|---|---|
| Tag unions fit edge kinds and flow states. `match` is exhaustive, so a new state forces each rule to handle it | Joins between fact lists are nested `keep_if` and `any` calls. SQL and Datalog state the same join in one line |
| Records make rich violation values easy | General recursion: a rule can loop, so the compile step needs a timeout |
| Pure functions: a rule has no side effects, and the platform controls all inputs | A native build for each policy set |
| Functions give reuse and abstraction (a rule library) | Reviewers must read code |
| The platform and application split is a clean contract: the compiler supplies `Lineage`, the application is pure and has no I/O | A general-purpose language for a job that is mostly a path query |

### C.3 Evaluation options that were considered and replaced

| Option | Revision | Description | Why it is not in section 7.2 |
|---|---|---|---|
| Fixed evaluator for the short forms only | 2 | The checker implements each short form in Java on the catalog data structures. No SQL execution | Covers 8 of 14 shapes. Each new shape is a compiler release. Short forms are not in version 1 |
| Evaluation in the pipeline-manager | 2 | The manager loads the catalog from `dataflow.json` into a Rust SQL engine and runs the queries after the SQL compilation | The policy text is parsed in two places. The standalone compiler does not check. Messages need a second path to source spans. The pipeline-manager has no SQL engine as a dependency today |
| Roc policy on a Rust host in the pipeline-manager | 3 | Appendix A.7, option R1 | Roc is not the chosen language |

### C.4 Capabilities list of revision 1

| Capability | Notes |
|---|---|
| Source and sink selectors by tag, name pattern, relation kind | `COLUMNS TAGGED pii`, `VIEWS LIKE 'public\_%'` |
| Forbid a flow. Flow scope VALUE or ANY | Section 3.3 |
| Barrier AGGREGATED with a fixed safe list | `COUNT`, `SUM`, `AVG`, `STDDEV`. No window aggregates |
| Barrier by approved function (hash, mask, UDF) | Needs G5 |
| Configurable aggregate list | Needs G3 |
| Exceptions (waivers) with a reason | |
| Allow-list rules ("reads only from") | Needs G2 |
| Group key restriction, minimum group size | Section 3.6 |
| "Must depend on" rules | Shape T8 |
| Lineage as relations, SQL assertions | Became the decided form |
| Policies across pipelines | Needs tags on connector endpoints |

All of these are expressible as queries over the catalog, when the catalog has the facts that the notes name.

## Appendix D. Findings from the SQL design proposal

Found while `design_sql.md` was written. Code references are verified on branch `data-lineage`. In the column "Consequence in `design_sql.md`", the section numbers, the rule names (R...) and the question numbers (Q...) refer to `design_sql.md`. They are not the rules R1 to R3 of appendix B or the options R1 to R4 of appendix A.7.

| # | Finding | Evidence | Consequence in `design_sql.md` |
|---|---|---|---|
| D1 | The over-approximation of the lineage is sound only for forbid rules. A require rule (a violation is the absence of a row, `NOT EXISTS` on `flows`) can be satisfied by an approximate dependency, for example the `D:T` edges of an unknown plan node. Section 3.5 calls these cases "Sound" with no direction | `unknown`, `DataLineage.java:409`. Rules P5 and P6 of section 5.3 | Section 7.1 classifies each reference rule: forbid rules sound, require rules best-effort |
| D2 | Section 5.1 says `flows.dst_col` is NULL for `INFLUENCE`. An `I:C` edge ends in a column, not in a row set | `Kind.CONDITIONAL`, `DataLineage.java:75`. `filterArg` in `aggregate`, line 485 | Decision: `INFLUENCE` with `dst_col` set for a condition on one column. `dst_col` NULL for row influence, which applies to all columns of the relation |
| D3 | The state `AGGREGATED` of version 1 needs the aggregate function inside `DataLineage`, although the `functions` column is phase 2. So a part of G3 and G4 is a version 1 prerequisite, not only G1, G2, G6 | Sections 3.4 and 11.2 | Version 1 marks the `D:A` edge of a safe aggregate. Other aggregates count as `D:T` for the state |
| D4 | G4 is smaller than section 3.4 states: window functions that copy a value (`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`) are `D:T` today. Only window aggregates (`SUM ... OVER`) are `D:A` | `windowCallKind`, `DataLineage.java:641` | G4 fix: window aggregates are not safe aggregates |
| D5 | The lineage is computed in `getDataflow`, after `getFinalCircuit`. Its input is only `declaredRelations`, so the policy pass can run at the end of `compileInput`, before circuit generation | `DBSPCompiler.java:203` and `:218`. `CompilerMain.java:181` to `:185` (`hasErrors` at `:182`) | The policy check stops the compilation through `hasErrors()` after `compileInput` |
| D6 | The policy check needs no new program status. A failed SQL compilation gives `sql_error`, and the Rust compilation starts only from `sql_compiled` | `crates/pipeline-manager/src/db/types/program.rs:346` to `:353` | Section 8 |
| D7 | The Gen-2 runtime has no Rust code generation. "Before the Rust compilation" means "before `sql_compiled`" there | `sql_compiler.rs:809`, `:991` | Section 8 |
| D8 | Places for `policy_sql` that section 7.4 does not list: the staged program (`StagedProgram`), and more API structures | `crates/pipeline-manager/src/db/types/pipeline.rs:466`. `pipeline_management.rs:355`, `:419` and later | Section 13 lists the staged program |
| D9 | The pipeline-manager also runs an IR-only SQL compilation to compute pipeline diffs. It is open if the policy check runs there | `SqlCompilationOutput::IrOnly`, `sql_compiler.rs:590`, `:1129` | Open question Q8. Default: no |
| D10 | The JSON form of a compiler message has no continuation flag, and `SqlCompilerMessage` has none. The path steps of a violation are continuation messages | `CompilerMessages.java:166`. `program.rs:106` | Open question Q9. Default: a new optional field |
| D11 | A view column cannot get an inline `TAG`: the column list of `CREATE VIEW` is a list of plain identifiers | `ddl.ftl:384` (`ParenthesizedSimpleIdentifierList`) | View columns are tagged only with the standalone `TAG view.column (...)` statement |
| D12 | Ordered labels (shape T3) do not need `CREATE TAG ... ORDERED` or `tag_values`: a policy view over `VALUES` gives the scale | Section 5.3, rule P3 | Rule R3 works in version 1. `CREATE TAG` stays in phase 2 as a declaration that catches typing errors |
| D13 | Section 4 says a tag on a relation "applies to each of its columns for column selectors", but section 5.3 defines `column_tags` as `tags` with `col IS NOT NULL` | Sections 4 and 5.3 | Decision: `column_tags` has the tags of the column plus the tags of its relation, with a column `inherited` |
| D14 | `NOT IN` is safe only on catalog columns that are never NULL. The source does not state which columns can be NULL | Rules P1 and P4 use `NOT IN` | Section 4.1 states the NULL contract: only `tags.col`, `tags.value`, `edges.dst_col`, `flows.dst_col` |
| D15 | A result row can name a source and a location that have more than one flow state. The path in the message is then ambiguous | Section 8 | Output convention: an optional `state` column selects the path. Default is the least protective state |
| D16 | Line corrections for section 2 and 7.4: `getDataflow` is at `DBSPCompiler.java:203`. `udf_toml` is at `pipeline.rs:277` and `:352`. The compiler arguments start at `sql_compiler.rs:794`. `WarnFloatingPointEquality` runs at `SqlToRelCompiler.java:2236` | Repository | Section 13 uses these lines |
| D17 | The letter case of names in the catalog is not defined. A `LIKE 'public\_%'` pattern depends on it | Not verified in the compiler options | Open question Q6 |
| D18 | A connector with a transport configuration exists only in the program. The deployment configuration starts with empty `inputs` and `outputs` and takes them from the compiled program. The API has no call that adds a Kafka, Delta Lake or other connector to a running pipeline | `generate_pipeline_config`, `crates/pipeline-manager/src/db/types/program.rs:999` to `:1018`. `local_runner.rs:914`, `:1279`. Routes of `crates/connectors/src/server.rs` | A compile-time policy check sees all declared sources and sinks. Section 7.3 |
| D19 | Three endpoints are not declared in the program: HTTP ingress into a table, HTTP egress from a table or view, and ad hoc queries. HTTP egress makes a new output endpoint for each request, and it refuses each transport other than `http_output` | `crates/connectors/src/server.rs:5278`, `:5426`, `:5480` to `:5484`, `:5514`. Not verified: which relations have an output stream for egress | A view with no connector is still an output. The policy view `outputs` of section 6 is now each view that is not `LOCAL` (before: `connectors > 0 OR materialized`). Open questions Q12, Q16 |
| D20 | The compiler parses and validates the `'connectors'` JSON, with typed classes for each transport and with a source position for each JSON pointer | `SqlToRelCompiler.java:2290`, `:2277`. `ConnectorValidator.java:188`. `Utilities.java:311` | The connector facts are extracted in the compiler. A violation is reported at the connector or at one configuration field. Sections 4.3 and 9 |
| D21 | A change of only a connector is a change of the program text, so the SQL compilation runs again. The compiler removes the connectors from the schema inside the generated Rust | `stripConnectors`, `ToRustVisitor.java:540`, used at `:716`, `:969`, `:1320`, `:1345`. Comment at `crates/feldera-types/src/config.rs:422` | The policy check runs again on each connector change. Section 8 |
| D22 | The pipeline-manager converts the JSON to typed connectors after the compiler returns. Errors for an unknown transport and for a wrong direction come from this step, not from the compiler | `generate_program_info`, `program.rs:858`. `sql_compiler.rs:1026`, `:1039` | The policy check runs on JSON that can still be refused. Both failures give `sql_error`. Section 8 |
| D23 | The compiler validator does not use the transport names of the pipeline for some transports: it accepts `clock`, `empty`, `null`. The pipeline names are `clock_input`, `empty_input`, `null_output`. `nats_output` is not in the validator | `ConnectorValidator.java:255`, `:273`, `:319`. `TransportConfig`, `config.rs:4425`. `docs.feldera.com/docs/connectors/sinks/null.md:18`, `sources/empty.md:14` | Gap G8 in section 12. An agreement test in section 10 |
| D24 | A secret reference or an environment reference is a whole string value in `transport.config` or `format.config`. A reference as a part of a string is not a reference. The pipeline resolves references when it starts. The SQL compilation does not. The compiler has no detection of references | `docs.feldera.com/docs/connectors/secret-references.md:239` to `:296`. `MaybeSecretRef::new`, `crates/feldera-types/src/secret_ref.rs:209`. No `${secret:` in the compiler sources | A value that is a reference is an unknown value in the catalog (`known = FALSE`). Gap G9. Sections 4.3 and 7.3 |
| D25 | A credential can be a literal in the program: in a credential field, in the user part of a URI, or in a free option key of Kafka or Delta Lake. The list of credential fields is in Rust only | `secret-references.md:102` (warning). `PostgresReaderConfig.java:13` (`uri`). `@JsonAnySetter` in `KafkaInputConfig.java:85`, `DeltaTableReaderConfig.java:81`. `SensitiveValues`, `crates/feldera-types/src/sensitive.rs:16` | The catalog uses an allow-list of fields and splits each URI. No raw configuration is in the catalog, in `dataflow.json` or in a message. A message for a connector shows no source line. Gap G10 |
| D26 | In SQL, a NULL for an unknown value makes `value NOT IN (...)` and `value <> x` not true, so a policy would lose the violation with no message | Three-valued logic. Checked with the reference rules on a mock catalog in SQLite | `connector_properties.value` is NOT NULL. An unknown value holds the reference text. The reference rules use the form "no property with an accepted value is a violation", which also covers an absent property. Decision: fail closed. Section 7.3 |
| D27 | `labels` and `start_after` control the start order of connectors. `paused` and the start and pause calls change the run state at run time | `config.rs:4095` to `:4120`. `docs.feldera.com/docs/connectors/index.mdx` (generic attributes). `orchestration.md` | Labels are in the catalog (`connector_labels`) but are not governance tags. `paused` is not in the catalog. Connectors get no tags (D31) |
| D28 | A connector name is unique in its relation and can contain a hyphen. A connector with no name gets `unnamed-<index>` in the pipeline-manager. The compiler only warns | `SqlToRelCompiler.java:2313` to `:2329`. `validate_connector_name`, `crates/pipeline-manager/src/db/types/utils.rs:65`. `program.rs:767` | The catalog and the lineage output use the name, or `unnamed-<index>` for a connector with no name. That name changes with the list order. Open question Q13 |
| D29 | The default of Kafka `security.protocol` is `PLAINTEXT`. Delta Lake has `aws_allow_http` and `allow_http` to permit connections with no TLS. For Postgres, Redis, NATS, Pub/Sub and Iceberg, no static rule for encryption was found | `docs.feldera.com/docs/connectors/sources/kafka.md:157`. `sources/delta.md:75`, `:163` | The property `encrypted` is defined for Kafka, Delta Lake, S3 and URL input in version 1. Open question Q14 |
| D30 | The lineage output has the fields `relations`, `columns` and `rows`. `columns` and `rows` are parallel to `relations`. An edge is a tuple `[relation index, column index, kind]`. A span is `[start line, start column, end line, end column]`. `DataLineage` gets the declared statements, so it can read the `'connectors'` property of each relation | `DataLineage.java:132` (`Relation`), `:141` (constructor), `:244` (`writeJson`). `Lineage`, `crates/ir/src/lineage.rs:14`. `DBSPCompiler.java:218`. `IHasSchema.java:47` (`getProperties`) | Decision of the user: the connector facts are a part of the lineage output. New field `connectors`, parallel to `relations`, with property tuples `[key, value, known]` and spans. The lineage catalog is filled only from this lineage data, and the web console reads the same field. Section 4.4 of `design_sql.md` |
| D31 | Decision of the user: connectors get no tags. No `TAG CONNECTOR` statement, no `connector_tags` relation, no rule that needs an annotation on a connector. Rules use the connector facts as the program states them, with the accepted values in the policy (`VALUES` lists). Tags on an external system as an entity are a separate feature, out of scope | User decision, 2026-12-18. It replaces the connector tag parts of an earlier draft of D27 and D28 | Rule R12 uses only the `region` property. Rule R15 is an allow-list of source origins (`approved_sources`). A fact that the configuration does not state gives a violation in a require rule |

## Appendix E. Findings from the Rego design proposal

Found while `design_rego.md` was written. Status marks: V = verified in the repository or in a primary source, U = not verified.

| # | Finding | Evidence | Consequence | Status |
|---|---|---|---|---|
| E1 | The generated parser treats the two comment forms differently: a line comment (`--`, `//`) is a `SKIP` token and is lost. A block comment is a `SPECIAL_TOKEN` | `SQL-compiler/target/codegen/templates/Parser.jj:9973` to `:9988` | Annotations in line comments need a separate scanner over the program text. The scanner must know string literals, quoted identifiers and block comments. Section 4, option A1 says "second parser": a lexical pass is sufficient, because the entity is found by source span | V |
| E2 | Annotations in comments can be attached by position with the spans that the lineage already has: relation name, table column name, view select item | `DataLineage.java:173` (`nameSpan`), `:183` (`columnSpans`), `:205` (`viewColumnSpans`) | No grammar change. A view column from `SELECT *` has no span (`viewColumnSpans` returns an empty list), so a form with an explicit target (`--@ view.column: tag`) is necessary too | V |
| E3 | The silent-typo risk of option A1 has two parts. A wrong marker (`-- @ pii`) can get a warning. A wrong tag name cannot be found in any annotation option, because tags are an open set | | A completeness rule in the policy ("each table column has a `class` tag", "each `sensitivity` value is in the rank table") gives a violation for a missing or wrong tag. This is shape T1 used as a guard | |
| E4 | For Rego, the catalog of section 5.1 must not use NULL. Section 5.9.4 says that the checker reads `["string", "null"]` as `string`, so `c.col == null` (sample in section 5.4) is at best not checked | Section 5.9.4 | The Rego input document splits by destination: `relation_tags` and `column_tags`, `edges` and `row_edges`, `flows` (value) and `influences` (row). Correction for the Rego sample of section 5.4, which tests `c.col == null` | U (the checker result for `== null` was not run) |
| E5 | The split of E4 also reduces the enum gap: "value flow or row influence" is the choice of an array, and a wrong array name is a schema error. Only `state` (3 values) and `kind` stay as strings | | Section 5.9.4 lists only the constants workaround | |
| E6 | Ordered tag values and allowed values need no `CREATE TAG` in a Rego design. A rank table is one object in the policy (`rank := {"public": 0, ...}`), and "the value is in the table" is one rule | | `tag_values` is not in the Rego input document | |
| E7 | When OPA runs outside the compiler, the witness path of a flow must be in the input document (or in a side file), because the policy check cannot compute it. A list of edge ids for each flow is sufficient | | `flows[].path`. It is one shortest path. A policy must not use it to prove a property of all paths | |
| E8 | The size of `flows` can be quadratic in the number of columns. With the path it is larger. Section 5.1 does not discuss size | | Measure on a large program before the format is fixed. Fallback: flows only from table columns and from tagged columns | U |
| E9 | A policy in Rego is user code that runs on the pipeline-manager host when `opa eval` is a subprocess. OPA has built-in functions for HTTP calls (`http.send`), DNS (`net.lookup_ip_addr`) and process information (`opa.runtime`) | OPA built-in reference | The policy check must give `opa` a capabilities file without these functions, plus a time limit and an output limit. Section 5.9.1 does not state this. The Wasm path has the same question for the build step only | U (that a capabilities file removes them for `opa check` and `opa eval` was not run) |
| E10 | A violation must name its rule. Rego v1 permits references in rule heads, so `deny.<rule_id> contains v if { ... }` gives an object keyed by rule id, with no `rule` field to forget. `# METADATA` with `description` gives the text for the message | OPA policy language reference | Used in `design_rego.md`. Fallback: `deny contains v` with a required `rule` field | U (not run) |
| E11 | The pipeline-manager already has a SQL compilation with no Rust compilation: `validate_program` with `SqlCompilationOutput::IrOnly` | `crates/pipeline-manager/src/compiler/sql_compiler.rs:590`, `:1087`. `api/main.rs:202` (`post_validate_program`) | It can return the policy input document of a fixture program. Policy tests then need no local SQL compiler: `fda` gets the document, `opa test` runs it | V |
| E12 | `SqlCompilerMessage` has one span and no file. The `continuation` flag exists only in the Java `CompilerMessages` | `crates/pipeline-manager/src/db/types/program.rs:106`. `CompilerMessages.java:55` | A policy check in the pipeline-manager writes the path steps into the text of one message, and adds an optional `file` field | V |
| E13 | Gap G6 (lineage only with `--dataflow`) is not a prerequisite when the input document has its own compiler option. The pipeline-manager always passes `--dataflow` | `sql_compiler.rs:803` | G6 leaves the list of prerequisites of the Rego design | V |
| E14 | The Rego helper functions of sections 5.4 and B.4 scan `input.tags` for each flow. The cost is flows times tags | | A Feldera library package builds index objects one time (`_col_tags[[rel, col]][tag]`). The policy calls `col_has_tag(rel, col, tag)`. A wrong function name is a compile error, which is one more guard | U (not measured) |
| E15 | The Rego samples of `design_rego.md` were not run. No `opa` binary is in the development environment | | A prototype must run them before phase 1 | |
| E16 | With `opa eval` as a subprocess, `sprintf` and `graph.reachable_paths` are available. The limits of section 5.9.1 apply only to the Wasm path | Section 5.9.1 | Policies can format messages. Violations are still objects, so the policy check can find locations | V (from section 5.9.1) |
| E17 | Research result for E4, E9, E10 (documentation and OPA source on `main`, not run). E10: `fruit.pineapple.colors contains x if ...` is a documented form. References with `contains` in rule heads exist since OPA 0.46. E9: "If the policies passed to OPA require built-ins not listed in the capabilities structure, an error is returned". `opa check` and `opa eval` both take `--capabilities`. With no `allow_net` key all hosts are permitted, so the file must have `allow_net: []`. `opa.runtime()` returns all environment variables under `env`. `--timeout` has no default in `opa eval` and does not limit memory. E4: `==` accepts all types, so `c.col == null` is probably not a type error, but the field type is still `string` | https://www.openpolicyagent.org/docs/policy-language , https://www.openpolicyagent.org/docs/operations.md , OPA source `cmd/eval.go`, `v1/runtime/info/info.go`, `v1/ast/compile.go` | The policy check starts `opa` with a capabilities file, an empty environment and an operating system memory limit | V (source), not run |
| E18 | `opa test` data loading: the folder named on the command line is dropped, subfolders become keys, and the name of a JSON or YAML file is not used. `fixtures/pii/input.json` under the root `tests/` is `data.fixtures.pii`. The default time limit is 5 s for each test | OPA source `v1/loader/loader.go:765` | Fixture layout `tests/fixtures/<name>/data.json` | V (source), not run |
| E19 | `opa check --format json` writes `{"errors": [{"message", "code", "location": {"file", "row", "col"}, "details"}]}` to stderr, exit code 1, at most 10 errors by default (`--max-errors`). `opa eval` prints `{}` for an undefined result and has exit code 2 for errors | OPA source `cmd/check.go`, `internal/presentation/presentation.go`, `cmd/eval.go` | A policy check can map policy errors to positions in the policy file | V (source), not run |
| E20 | A wrong key of a constant object in a library rule (`data.lib.state.rawx`) is probably reported as `undefined ref` by the type checker (`v1/ast/check.go:1731`). Not run. The enum workaround of section 5.9.4 can then use a Rego library file in place of a `data` document with its own schema | | Still to run in a prototype | U |
| E21 | Regal (v0.45.0, 2026-12-17) has no rule for input schemas. `forbidden-function-call` can block built-in functions. Section 5.9.4 marks this U | https://github.com/open-policy-agent/regal | | V |
| E22 | A persistent connector exists only in the `'connectors'` property of a table or view. `generate_program_info` builds `input_connectors` and `output_connectors` from the program schema. The pipeline configuration from the runtime configuration has empty `inputs` and `outputs`, and the program information fills them | `crates/pipeline-manager/src/db/types/program.rs:858`, `:999` to `:1019`. `crates/feldera-types/src/config.rs:1359` (`RuntimeConfig` has no connector field) | A compile-time policy check sees all declared connectors. A change of a connector is a change of the program text and starts a new compilation | V |
| E23 | Data also enters and leaves with no declared connector: the HTTP input endpoint (`/ingress/<table>`), the HTTP output endpoint (`/egress/<table or view>`, an ephemeral `http_output` connector that the request creates) and ad hoc queries. The three need the write role | `crates/pipeline-manager/src/api/rbac.rs:69`, `:73`, `:77`. `crates/connectors/src/server.rs:5427` (`output_endpoint`). `docs.feldera.com/docs/connectors/sinks/http.md` | Connector rules do not cover these paths. A policy can forbid tagged data in relations that the endpoint can read (a table, or a view that is not `LOCAL`) | V for the endpoints. U: that the output endpoint refuses a `LOCAL` view (from the SQL grammar page, not from code) |
| E24 | The connector API starts and pauses declared connectors at run time. It cannot add a connector or change a configuration | `crates/pipeline-manager/src/api/endpoints/pipeline_interaction.rs:287`, `:543`. `docs.feldera.com/docs/connectors/orchestration.md` | `paused` and `start_after` are the initial state only. A paused output connector is still a sink for a policy | V |
| E25 | A reference is a full string value that starts with `${secret:` or `${env:` and ends with `}`. A reference in a part of a string is not permitted. References are found only in `transport.config` and `format.config`, in a string at any depth, also in fields that are not credentials (topic, broker address, URI). The pipeline resolves them when it starts and at each resume. The API server does not resolve them | `crates/feldera-types/src/secret_ref.rs:211`. `crates/feldera-types/src/secret_resolver.rs:27`. `docs.feldera.com/docs/connectors/secret-references.md` | A location property is fully known or fully unknown at compile time. The value can change with no new compilation, so a policy must treat it as unknown | V |
| E26 | A credential can be inline in the `'connectors'` property (the documentation warns against it), and a URI can contain a password. The pipeline-manager replaces the property value with `[REDACTED]` in its connector error messages | `program.rs:652`, `:709`. `secret-references.md` (warning in section Diagnostics) | The policy input document must not copy the declared configuration. It has an allow-list of derived properties (scheme, host, bucket, region, resource, TLS) and counters of references. The policy check must not quote source lines of the property in messages, except the field of a derived property | V |
| E27 | The compiler parses the `'connectors'` JSON and validates each transport and format configuration with a class for each transport. It computes source positions in the string literal by a second parse of the JSON with a JSON pointer | `SqlToRelCompiler.java:2290` (`validateConnectorsProperty`), `:2252`, `:2480`. `frontend/connectors/ConnectorValidator.java:188`. `ConfigReporter.java`. `Utilities.java:311` (`jsonPointerLocation`) | The compiler can write connector facts with spans into the policy input document. No second parser in the policy check. U: positions when the SQL string has an escaped quote (`''`) | V, one part U |
| E28 | The connector name in the endpoint name is `<relation>.<name>`. A connector with no name gets `unnamed-<index>`, with the index counted for each relation. A name has only letters, digits, `_` and `-` | `program.rs:758` (`determine_connector_endpoint_names`). `crates/pipeline-manager/src/db/types/utils.rs:65` | A policy can identify a connector by relation and name. The compiler must use the same naming rule as the pipeline-manager. Superseded: an earlier revision used the name for a connector annotation (`--@ connector <relation>.<name>: tags`). Connectors have no tags now | V |
| E29 | `labels` and `start_after` of a connector control orchestration: a connector with `start_after` starts when all connectors with one of these labels are at the end of their input | `crates/feldera-types/src/config.rs:4113`, `:4122`. `docs.feldera.com/docs/connectors/index.mdx` | The lineage output and the policy input document have the labels as written, and a rule can read them. The design gives them no governance meaning: a label that is added for a policy can change the start order. Tags on connectors or on external systems are out of scope | V |
| E30 | Transport names are the snake case names of the `TransportConfig` variants (`kafka_input`, `delta_table_output`, `pub_sub_input`, `dynamodb_output`, `null_output`, `empty_input`, about 30 names). A table accepts only input variants, a view only output variants | `crates/feldera-types/src/config.rs:4424` to `:4465`. `program.rs:883`, `:935` | `input_connectors` and `output_connectors` are different arrays, so the direction is not a string. The transport name is an open string for the OPA type checker (the same enum gap as E5): the library has an object of constants | V |
| E31 | The compiler validator and the runtime types do not agree on some transport names: the validator accepts `empty`, `null`, `clock` and `adhoc`. The runtime names are `empty_input`, `null_output`, `clock_input` and `ad_hoc_input`. The documentation uses `empty_input` and `null_output` | `ConnectorValidator.java:255`, `:273`, `:319`. `config.rs:4424`. `docs.feldera.com/docs/connectors/sinks/null.md:18` | Possibly a warning "transport.name is not known" for a valid connector. The policy input document uses the name as written | U (no compilation was run) |
| E32 | Location and security fields differ for each transport: Kafka `bootstrap.servers`, `topic`, `region`, and free librdkafka options such as `security.protocol`. S3 `bucket_name`, `region`, `endpoint_url`. Delta Lake `uri` plus free object store options. Postgres `uri`, `table`, flattened TLS fields. Redis `connection_string`. NATS `connection_config.server_url`. Pub/Sub `endpoint`, `project_id`, `subscription`. DynamoDB `region`, `table`, `endpoint_url` | `crates/feldera-types/src/transport/kafka.rs:32`, `:959`. `s3.rs:15`. `delta_table.rs:138`, `:277`, `:549`. `postgres.rs:226`, `:326`, `:342`. `redis.rs:8`. `nats.rs:138`. `pubsub.rs:21`. `dynamodb.rs:74` | A policy needs normalized properties, not transport fields. The derivation table for each transport is part of the schema release. U: the region key of the object store options, the Postgres `sslmode` values, the Kafka default for `security.protocol` | V for the field names, U for the derivation |
| E33 | The list of credential fields for each transport is in the Rust types (`visit_credentials`), not in the Java compiler | `crates/feldera-types/src/transport/object_store.rs:9`. `delta_table.rs:798` | A flag "a credential field has an inline value" cannot come from the compiler without a second copy of the list. Left as an open question of `design_rego.md` | V |
| E34 | The pipeline-manager checks the connector configuration against its types (`ConnectorGenerationError`) after the SQL compiler returns, in the same function that returns the SQL compilation result | `crates/pipeline-manager/src/compiler/sql_compiler.rs:1026`, `:1039` | The policy check runs after this check, so a policy sees only connectors that the pipeline-manager accepts | V |
| E35 | The lineage output has `relations` (objects with `name`, `kind`, `columns`, `span`, `column_spans`), and `columns` and `rows` (lists parallel to `relations`, with edge tuples `[relation index, column index, kind]`). `span` and `column_spans` are omitted when empty. The `DataLineage` constructor gets each `CreateRelationStatement`, which has the `WITH` properties and their positions | `DataLineage.java:132` (record `Relation`), `:141` (constructor), `:244` (`writeJson`). `crates/ir/src/lineage.rs:14`, `:30`. `CreateRelationStatement.java:81` (`getProperties`) | Connectors go into the lineage output as a `connectors` list on the relation object, identified by (relation index, position). The policy input document and the web console read them from there. No second source of connector facts | V |
| E36 | The lineage is part of `dataflow.json`, which is in the program information that the API returns and that the web console reads | `crates/pipeline-manager/src/db/types/program.rs` (`ProgramInfo.dataflow`). `crates/ir/src/lib.rs:44` | The allow-list of E26 applies to the lineage output too: no declared configuration, no credential and no reference text in `lineage` | V |
| E37 | For Rego, connector properties as named fields of one object (`c.props.region`, `c.props.hosts`, `c.props.tls`) are better than key and value items: no join, no helper function, and the schema lists the names, so a wrong name is an `undefined ref` of the type checker (the same mechanism as for all fields of the input document). Items with a `key` string have the enum gap again | | The connector object has `props` (known values) and `unknown` (reason for each property that is not known). The same object is in the lineage output and in the policy input document | U (the check of a field of a nested object was not run) |
| E38 | In Rego, a reference to an absent object key is undefined, not an error. A rule body with an undefined expression gives no result. So `c.props.region != "eu"` is silent for an unknown property (fails open), and `not c.props.region in approved` gives a violation (fails closed). An absent key is then a correct representation of "unknown" and of "does not apply", if rules use the negated form. `every` over an undefined list is undefined too | OPA policy language reference (undefined, negation) | The reference rules use only the negated allow-list form. A fixture with a secret reference shows that a rule fails closed. The rule "no optional field" of E4 has one exception: the keys of `props` and `unknown` | U (not run) |
| E39 | An object keyed by relation and connector name (`input.sinks[rel][name]`) gives a direct lookup, but its JSON Schema needs `additionalProperties` with a schema. The research found no evidence that the OPA type checker reads it. The checker documentation names `additionalProperties` as a boolean. If it does not, no field of a connector is checked | https://www.openpolicyagent.org/docs/policy-language (schema annotations) | Connectors stay arrays of objects, which the checker reads through `items`. Lookup by relation is a library index (`sinks_of`), computed one time for each evaluation | U |

