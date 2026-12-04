# SQL Grammar

This is a short formal description of the grammar supported in a BNF
form.

- Constructs enclosed between `[]` are optional.
- `*` denotes zero or many repetitions.
- Uppercase words (`FUNCTION`) and single-quoted text (`')'`) indicate
  grammar terminals.
- Parentheses `()` are used for grouping productions together.
- The vertical bar `|` indicates choice between two constructs.

SQL [reserved keywords](#reserved-keywords) cannot be used as table and
view names.
Identifiers starting with "Feldera" (in any case combination) are used
for system objects, such as the error view, and should not be used for
user-defined objects.

```
statementList:
      statement [ ';' statement ]* [ ';' ]

statement
  :   createTableStatement
  |   declareRecursiveViewStatement
  |   createViewStatement
  |   createFunctionStatement
  |   createTypeStatement
  |   createIndexStatement
  |   createAggregateStatement
  |   latenessStatement
  |   setOptionStatement

columnDecl
  :   column generalType
```

## Creating user-defined types

```
generalType
  :   type [NOT NULL]

createTypeStatement
  :   CREATE TYPE name AS typedef

typedef
  : generalType
  | '(' name generalType [, name generalType ]* ')'
```

See [user-defined types](types.md#user-defined-types)

## Creating tables

<a id="default"></a>
```
createTableStatement
  :   CREATE TABLE name
      '(' tableElement [, tableElement ]* [ , ] ')'
      [ 'WITH' keyValueList ]

tableElement
  :   columnName generalType ( columnConstraint )*
  |   columnName
  |   tableConstraint

columnConstraint
  :   PRIMARY KEY
  |   FOREIGN KEY REFERENCES identifier '(' identifier ')'
  |   LATENESS expression
  |   DEFAULT expression

tableConstraint
  :   PRIMARY KEY parensColumnList
  |   FOREIGN KEY parensColumnList REFERENCES identifier parensColumnList

parensColumnList
  :   '(' columnName [, columnName ]* ')'

keyValueList
  : '(' keyValue ( ',' keyValue )* ')'

keyValue
  : stringLiteral '=' stringLiteral
```

The list of `tableElement`s may end with a comma.

Columns that are part of a `PRIMARY KEY` cannot have nullable types.

Columns that are part of a `FOREIGN KEY` must refer to `PRIMARY KEY`
columns in some table.  Their types must match (but `FOREIGN KEY`
columns may be nullable).

`CREATE TABLE` is used to declare tables.  Tables correspond to input
data sources.  A table declaration must list the table columns and
their types.  Here is an example:

```sql
CREATE TABLE empsalary (
    depname VARCHAR NOT NULL PRIMARY KEY,
    empno BIGINT FOREIGN KEY REFERENCES employee(empid),
    salary INT,
    enroll_date DATE
);
```

A table declaration can have an optional `WITH` clause which is used
to specify properties of the connector that provides the source data.
The properties are specified as key-value pairs, each written as a
string.  Here is an example:

```sql
CREATE TABLE empsalary (
    depname VARCHAR,
    empno BIGINT,
    salary INT,
    enroll_date DATE
) WITH (
    'materialized' = 'true'
);
```

### Table properties that impact the program semantics

#### `DEFAULT` column values

A table column can have an attached `DEFAULT` expression.  Currently
only deterministic expressions are allowed; this precludes expressions
that call the `NOW` function.

<a id="connector_metadata"></a> The `CONNECTOR_METADATA()` function
is a built-in function which returns a nullable value of a `VARIANT`
type.  This function can be used in a `DEFAULT` expression to obtain
connector-specific values.  For example, when a table is attached to a
Kafka connector, the following expression can be used to extract the
kafka topic name as a column default value:

```sql
CREATE TABLE t(
  kafka_topic VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['kafka_topic'] AS VARCHAR),
  ...
)
WITH (
   'connectors' = '[{
      "transport": {
          "name": "kafka_input",
          "config": {
              "topic": "book-fair-sales",
              "start_from": "earliest",
              "bootstrap.servers": "example.com:9092",
              "include_topic": true
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "insert_delete",
              "array": false
          }
      }
   }]'
);
```

For the available metadata properties that can be extracted, see the
documentation for each connector.  One property, `is_delete`, is reported by any
input connector configured with
[soft deletes](/connectors#soft-deletes).  A request to the
[HTTP input connector](/connectors/sources/http#connector-metadata) can
attach any properties to its records through the `connector_metadata` query
parameter.

#### Materialized tables

Unlike a database, Feldera does not normally maintain the contents of
tables; it will only store as much data as necessary to compute future
outputs.  By specifying the property `'materialized' = 'true'` or by
adding a primary key constraint to the table, a user
instructs Feldera to also maintain the complete contents of the table.
Such materialized tables can be browsed and queried at runtime.
See [Materialized Tables and Views](materialized.md) for more details.

#### Append-only tables

The `append_only` Boolean property describes tables that only support
insertions.  Updates or deletes are not allowed in such tables.

See [Streaming SQL Extensions, append-only
tables](streaming.md#append_only-tables)

#### Size hints

The property `expected_size` can be used to pass information to the
SQL compiler about the expected size of a table in steady state
operation.  The value of this property should be an integer value.

<a id="skip-unused-columns"></a>
#### Ignoring unused columns

`skip_unused_columns` is an optional Boolean property that can be
applied to tables.  Pipelines can ingest data from external persistent
sources, such as databases or data lakes, where the Feldera pipeline
is not the only consumer of the data.  In some circumstances, the
views defined may not need all the columns present in the data
sources.

When set to `true`, this option instructs the connector to avoid
reading columns from the input that are not used in any view
definitions. To be skipped, the columns must be either nullable or
have default values. This can improve ingestion performance,
especially for wide tables.  Not all connectors support this feature;
currently only the Delta table and Iceberg connectors can take
advantage of this feature.

Note: The simplest way to exclude unused columns is to omit them from
the Feldera SQL table declaration. A connector may still read an
undeclared column that its own configuration names, such as the Delta
connector's `filter`; that connector's documentation gives the exact
rule. Additionally, the SQL compiler emits warnings for declared but
unused columns—use these as a guide to optimize your schema.

Why not always skip unused columns?  When a table is materialized, the
pipeline stores internally the contents of the table ingested so far.
Pipelines can be stopped, modified, and restarted; future versions of
a pipeline may actually process columns that are unused in the current
version.

Note that changing the value of this attribute for a paused pipeline
is considered a change to the table, and will cause the entire table
to be re-ingested from scratch:
https://docs.feldera.com/pipelines/modifying/#limitation-3-table-evolution-is-not-yet-supported

Example:

```sql
CREATE TABLE t(x INT, unused INT DEFAULT 0)
WITH ('skip_unused_columns' = 'true');
```


### LATENESS

```
latenessStatement
  :   LATENESS view '.' column expression
```

See [Streaming SQL Extensions, LATENESS](streaming.md#lateness-expressions)

## Creating user-defined functions.

`CREATE FUNCTION` is used to declare [user-defined functions](udf.md).

```
createFunctionStatement
  :   CREATE FUNCTION name '(' [ columnDecl [, columnDecl ]* ] ')' RETURNS generalType
      [ AS expression ]
```

## Creating user-defined aggregates.

`CREATE AGGREGATE` is used to declare [user-defined aggregates](udf.md#user-defined-aggregates).

```
createAggregateStatement
  :   CREATE [ LINEAR ] AGGREGATE name '(' [ columnDecl [, columnDecl ]* ] ')' RETURNS generalType
```

## Creating views

`CREATE VIEW` is used to declare a view.  The optional `LOCAL`
keyword can be used to indicate that the declared view is not exposed
to the outside world as an output of the computation.  This is useful
for modularizing the SQL code, by declaring intermediate views that
are used in the implementation of other views.  A `LOCAL` view cannot
have [connectors](/connectors/) attached, since it produces no output.
The `MATERIALIZED` keyword instructs Feldera to maintain a full copy
of the view's output in addition to producing the
stream of changes.
Such materialized views can be browsed and queried at runtime.
See [Materialized Tables and Views](materialized.md) for more details.

`DECLARE RECURSIVE VIEW` is used to declare a view that can afterwards
be used in a recursive SQL query.  The syntax of this statement is
reminiscent of a table declaration, without constraints.  Recursive
queries are documented in [this section](recursion.mdx).

```
declareRecursiveViewStatement:
  :   DECLARE RECURSIVE VIEW name
      '(' columnDecl [, columnDecl ]* ')'

createViewStatement
  :   CREATE [ LOCAL | MATERIALIZED ] VIEW name
      [ '(' columnName [, columnName ]* ')' ]
      [ 'WITH' keyValueList ]
      AS query
```

<a id="setop"></a>
```
query
  :   values
  |   WITH withItem [ , withItem ]* query
  |   {
          select
      |   selectWithoutFrom
      |   selectWithExclude
      |   selectWithReplace
      |   query UNION [ ALL | DISTINCT ] query
      |   query EXCEPT [ ALL | DISTINCT ] query
      |   query MINUS [ ALL | DISTINCT ] query
      |   query INTERSECT [ ALL | DISTINCT ] query
      }
      [ ORDER BY { ALL [ ASC | DESC ] [ NULLS FIRST | NULLS LAST ] | orderItem [, orderItem]* } ]
      [ LIMIT [ start, ] { count | ALL } ]
      [ OFFSET start [ { ROW | ROWS } ] ]
      [ FETCH { FIRST | NEXT } [ count ] { ROW | ROWS } ONLY ]


withItem
  :   name
      [ '(' column [, column ]* ')' ]
      AS '(' query ')'
```

`MINUS` is equivalent to `EXCEPT`.

<a id="values"></a>
```
values
  :   { VALUES | VALUE } expression [, expression ]*

select
  :   SELECT [ hintComment ] [ ALL | DISTINCT [ ON '(' expression [ ',' expression ]* ')' ] ] { * | projectItem [, projectItem ]* [ , ] }
      FROM tableExpression
      [ WHERE booleanExpression ]
      [ GROUP BY { ALL | [ ALL | DISTINCT ] { groupItem [, groupItem ]* } } ]
      [ HAVING booleanExpression ]
      [ QUALIFY booleanExpression ]
```

The list of `projectItem`s may end with a comma.

`DISTINCT ON` is a PostgreSQL extension of the SQL standard.  It
allows you to eliminate duplicate rows based on specified expressions,
keeping the first row in each group as determined by the `ORDER BY`
clause. When using `DISTINCT ON`, the query must have an `ORDER BY`
clause, and the expressions in the `DISTINCT ON` clause must be the
first expressions of the `ORDER BY` clause, in the same order.  If two
or more rows of a group are first in this order, the query keeps only
one of them.  For example, the following query keeps the latest
version of each `id`:

```sql
SELECT DISTINCT ON (id) id, ver, v FROM raw ORDER BY id, ver DESC;
```

The position of `NULL` values in the [order](#order) decides which
row is kept.  In the query above, a row whose `ver` is `NULL` is kept
only when every row with the same `id` has a `NULL` `ver`.  With
`ORDER BY id, ver DESC NULLS FIRST`, the query keeps a row whose `ver`
is `NULL` whenever its `id` has one.

`GROUP BY ALL` without any groupItem specified groups by every
expression in the `SELECT` clause that is not an aggregate function.
For example, `SELECT deptno, SUM(sal) FROM emp GROUP BY ALL` is
equivalent to `SELECT deptno, SUM(sal) FROM emp GROUP BY deptno`.

<a id="lateral"></a>
```
tablePrimary
  :   tableName
  |   '(' TABLE tableName ')'
  |   tablePrimary [ hintComment ] '(' columnDecl [, columnDecl ]* ')'
  |   [ LATERAL ] '(' query ')'
  |   UNNEST '(' expression ')' [ WITH ORDINALITY ]
  |   TABLE '(' functionName '(' expression [, expression ]* ')' ')'
```

<a id="cube"></a>
```
groupItem:
      expression
  |   '(' ')'
  |   '(' expression [, expression ]* ')'
  |   CUBE '(' expression [, expression ]* ')'
  |   ROLLUP '(' expression [, expression ]* ')'

selectWithoutFrom
  :   SELECT [ ALL | DISTINCT ]
          { * | projectItem [, projectItem ]* [ , ] }

selectWithExclude
  :   SELECT [ tableName '.' ] '*' [ ( 'EXCLUDE' | 'EXCEPT' ) parensColumnList ]

selectWithReplace
  :   SELECT  '*' 'REPLACE' '(' expression 'AS' column [ ',' expression 'AS' column ]* ')'

```

<a id="order"></a>
```
orderItem
  :   expression [ ASC | DESC ] [ NULLS FIRST | NULLS LAST ]
```

Without `NULLS FIRST` or `NULLS LAST`, `NULL` values sort before all
other values in ascending order (`ASC`), and after all other values in
descending order (`DESC`).  This also applies to the `ORDER BY` of a
window.

`ORDER BY ALL` will order on all expressions of the `SELECT`
statement, in the order they appear.  E.g., `SELECT x, y FROM t ORDER
BY ALL` is equivalent to `SELECT x, y FROM t ORDER BY x, y`.  An
optional trailing `ASC/DESC/NULLS FIRST/NULLS LAST` applies to all
expressions.

<a id="as"></a>
```
projectItem
  :   expression [ [ AS ] columnAlias ]
  |   ROW '(' rowStarItem [, projectItem ]* ')' [ [ AS ] columnAlias ]
  |   tableAlias . '*'

rowStarItem
  :   '*'
  |   tableAlias . '*'
  |   '*' { EXCLUDE | EXCEPT } '(' column [, column ]* ')'
  |   tableAlias . '*' { EXCLUDE | EXCEPT } '(' column [, column ]* ')'
```

The following forms of `SELECT` are supported:

- `SELECT expr`: No `FROM` clause; implicitly assumes that the `SELECT` selects from a fixed table with 1 row
- `SELECT * EXCLUDE(a, b) FROM T`: select all columns of table `T` except the ones named `a` and `b`
- `SELECT * EXCEPT(a, b) FROM T`: `EXCEPT` is a synonym for `EXCLUDE`; this statement is equivalent to the previous statement
- `SELECT * REPLACE (a+b AS a) FROM T`: Select all columns of table `T` and replace column `a` with the expression `a+b`
- `SELECT ROW(T.*) FROM T`: Create a `ROW`-typed column with all columns of table `T`
- `SELECT ROW(T.* EXCLUDE(a, b)) FROM T`: Create a `ROW`-typed column with all columns of table `T` except columns `a` and `b`
- `SELECT` supports [lateral column aliasing](identifiers.md#lateral-column-aliasing), where
  an identifier defined in a `SELECT` statement can be immediately used in the same statement
  or in the associated `GROUP BY` and `HAVING` statements.

<a id="join"></a>
```
tableExpression
  :   tableReference [, tableReference ]*
  |   tableExpression [ NATURAL ] [ { LEFT | RIGHT | FULL } [ OUTER ] ] JOIN tableExpression [ joinCondition ]
  |   tableExpression [ LEFT ] ASOF JOIN tableExpression MATCH_CONDITION '(' booleanExpression ')' joinCondition
  |   tableExpression CROSS JOIN tableExpression
  |   tableExpression [ CROSS | OUTER ] APPLY tableExpression

joinCondition
  :   ON booleanExpression
  |   USING '(' column [, column ]* ')'

tableReference
  :   tablePrimary [ pivot ] [ unpivot ] [ [ AS ] alias [ '(' columnAlias [, columnAlias ]* ')' ] ]

pivot
  :   PIVOT '('
      pivotAgg [, pivotAgg ]*
      FOR pivotList
      IN '(' pivotExpr [, pivotExpr ]* ')'
      ')'

pivotAgg
  :   agg '(' [ ALL | DISTINCT ] value [, value ]* ')'
      [ [ AS ] alias ]

pivotList
  :   columnOrList

pivotExpr
  :   exprOrList [ [ AS ] alias ]

unpivot
  :   UNPIVOT [ INCLUDING NULLS | EXCLUDING NULLS ] '('
      unpivotMeasureList
      FOR unpivotAxisList
      IN '(' unpivotValue [, unpivotValue ]* ')'
      ')'

unpivotMeasureList
  :   columnOrList

unpivotAxisList
  :   columnOrList

unpivotValue
  :   column [ AS literal ]
  |   '(' column [, column ]* ')' [ AS '(' literal [, literal ]* ')' ]

columnOrList
  :   column
  |   '(' column [, column ]* ')'

exprOrList
  :   expr
  |   '(' expr [, expr ]* ')'
```

Beware that in the SQL `UNION`, `EXCEPT`, and `INTERSECT` statements
the column names are *not* used to reorder columns.

In `orderItem`, if expression is a positive integer n, it denotes the
nth item in the `SELECT` clause.

## SQL hints

A hint is an instruction to the optimizer.  When writing SQL, you may
know information about the data unknown to the optimizer.  Hints
enable you to make decisions normally made by the optimizer.

We support hints in two locations:

- Query Hint: right after the `SELECT` keyword;
- Table Hint: right after the referenced table or view name.

```
SELECT /*+ broadcast(S), shard(T) */
FROM
  T /*+ size(5) */
JOIN
  S
```

The syntax of hints is:

```
hintComment
  :   '/*+' hint [, hint ]* '*/'

hint:
      hintName
  |   hintName '(' optionKey '=' optionVal [, optionKey '=' optionVal ]* ')'
  |   hintName '(' hintOption [, hintOption ]* ')'

optionKey
  :   simpleIdentifier
  |   stringLiteral

optionVal
  :   simpleIdentifier
  |   stringLiteral

hintOption
   :  simpleIdentifier
   |  numericLiteral
   |  stringLiteral
```

### Supported hints and their impact on query implementation

:::warning

These hints are considered experimental, and they may change

:::

- `broadcast(`*table*`)`: Indicates that the following `JOIN` should be implemented using
  a broadcast-join strategy by broadcasting the input with alias *table*
- `shard(`*table*`)`: Indicates that the following `JOIN` should be implemented using
  a hash-join strategy by sharding the input with alias *table*
- `balance(`*table*`)`: Indicates that the following `JOIN` should be implemented using
  a balanced strategy by hashing on all fields of the input with alias *table*

Note: specifying hints may inhibit some compiler optimizations.

## Creating indexes

Feldera supports the `CREATE INDEX` SQL statement with the following
syntax:

```
createIndexStatement
   : CREATE INDEX identifier ON identifier parensColumnList ';'
```

For the purpose of incremental view maintenance Feldera automatically
creates all required indexes by analyzing the query defining the view.
The SQL `CREATE INDEX` statement is used for a different purpose in
Feldera than in standard databases; the statement is used to specify
*unique keys* for output views.  Consider the following SQL program
fragment:

```sql
CREATE VIEW v AS SELECT id, ... FROM ...;

CREATE INDEX v_index ON v(id);
```

The `CREATE INDEX` statement creates an index named `v_index` over the
view `V`, treating column `id` as a primary key.  The index does *not*
enforce uniqueness of the unique columns at runtime.  This information
can be used by some output connectors, which can refer to `v_index` to
[provide more efficient updates](../connectors/unique_keys.md).
Indexes only have effect for views that are not `LOCAL`.

A view can have multiple indexes.

### Aggregate queries

An aggregate query is a query that contains a `GROUP BY` or a `HAVING`
clause, or aggregate functions in the `SELECT` clause. In the
`SELECT`, `HAVING` and `ORDER` BY clauses of an aggregate query, all
expressions must be constant within the current group (that is,
grouping constants as defined by the `GROUP BY` clause, or constants),
or aggregate functions, or a combination of constants and aggregate
functions. Aggregate and grouping functions may only appear in an
aggregate query, and only in a `SELECT`, `HAVING` or `ORDER BY`
clause.  Aggregate functions are described in [this
section](aggregates.md#standard-aggregate-operations).

## Sub-queries

A scalar sub-query is a sub-query used as an expression. If the
sub-query returns no rows, the value is `NULL`; if it returns more
than one row, it is an error.

`IN`, `EXISTS`, and `UNIQUE` sub-queries, quantified comparisons
(`value <OP> ANY (query)`, and the same with `SOME` or `ALL`), and
scalar sub-queries can occur in any place where an expression can
occur (such as the `SELECT` clause, `WHERE` clause, `ON` clause of a
`JOIN`, or as an argument to an aggregate function).  The [comparison
operations](comparisons.md#any) describe the results of quantified
comparisons and `UNIQUE`.  `IN` and quantified comparisons [reject
`ROW` values](comparisons.md#comparing-row-values) on the left, such
as `(a, b) IN (SELECT x, y FROM t)`.

All these sub-queries and `ARRAY` sub-queries may be correlated; that
is, they may refer to tables in the `FROM` clause of an enclosing query.

`GROUP BY DISTINCT` removes duplicate grouping sets (for example,
`GROUP BY DISTINCT GROUPING SETS ((a), (a, b), (a))` is equivalent to
`GROUP BY GROUPING SETS ((a), (a, b))`); `GROUP BY ALL` is equivalent
to `GROUP BY`.

### Grouping functions

<table>
  <tr>
    <th>Function</th>
    <th>Description</th>
  </tr>
  <tr>
     <td><code>GROUPING(</code>expression [, expression ]*<code>)</code></td>
     <td>Returns a bit vector of the grouping expressions</td>
  </tr>
  <tr>
     <td><code>GROUPING_ID(</code>expression [, expression ]*<code>)</code></td>
     <td>Synonym for <code>GROUPING</code></td>
  </tr>
</table>

Example using `GROUPING`:

```sql
SELECT deptno, job, COUNT(*) AS c, GROUPING(deptno) AS d,
  GROUPING(job) j, GROUPING(deptno, job) AS x
FROM emp
GROUP BY CUBE(deptno, job);
+--------+-----------+----+---+---+---+
| deptno | job       | c  | d | j | x |
+--------+-----------+----+---+---+---+
|     10 | clerk     |  1 | 0 | 0 | 0 |
|     10 | manager   |  1 | 0 | 0 | 0 |
|     10 | president |  1 | 0 | 0 | 0 |
|     10 |           |  3 | 0 | 1 | 1 |
|     20 | analyst   |  2 | 0 | 0 | 0 |
|     20 | clerk     |  2 | 0 | 0 | 0 |
|     20 | manager   |  1 | 0 | 0 | 0 |
|     20 |           |  5 | 0 | 1 | 1 |
|     30 | clerk     |  1 | 0 | 0 | 0 |
|     30 | manager   |  1 | 0 | 0 | 0 |
|     30 | salesman  |  4 | 0 | 0 | 0 |
|     30 |           |  6 | 0 | 1 | 1 |
|        | analyst   |  2 | 1 | 0 | 2 |
|        | clerk     |  4 | 1 | 0 | 2 |
|        | manager   |  3 | 1 | 0 | 2 |
|        | president |  1 | 1 | 0 | 2 |
|        | salesman  |  4 | 1 | 0 | 2 |
|        |           | 14 | 1 | 1 | 3 |
+--------+-----------+----+---+---+---+
```

## Window aggregates

One type of expression that can appear in a `SELECT` statement is a
window aggregate.  The grammar for window aggregates is:

```
windowedAggregateCall
  : agg '(' [ ALL | DISTINCT ] value [, value ]* ')'
      [ RESPECT NULLS | IGNORE NULLS ]
      OVER windowSpec
  | agg '(' '*' ')'
      OVER windowSpec

windowSpec
  :   '('
      [ windowName ]
      [ PARTITION BY expression [, expression ]* ]
      [ ORDER BY orderItem [, orderItem ]* ]
      [
          ( RANGE | ROWS ) BETWEEN windowRange AND windowRange
      ]
      ')'

windowRange
  :   CURRENT ROW
  |   ( UNBOUNDED | expression ) ( PRECEDING | FOLLOWING )
```

Where `agg` is a window aggregate function as described in the [section
on aggregation](aggregates.md#window-aggregate-functions).

Window aggregates generally do not support `DISTINCT` qualifiers, e.g.:
`SELECT COUNT(DISTINCT x) OVER (PARTITION BY p ORDER BY ts RANGE BETWEEN
INTERVAL 1 HOUR PRECEDING AND CURRENT ROW)` is rejected.
However, for the following aggregate functions the result is the same with or
without the `DISTINCT` qualifier, and thus the compiler accepts them
in even in a window with `DISTINCT`: `MIN`, `MAX`, `BIT_AND`, `BIT_OR`, `EVERY`,
`SOME`, `BOOL_AND`, `BOOL_OR`, `LOGICAL_AND`, and `LOGICAL_OR`.

Currently we require window ranges to have constant values.  This
precludes ranges such as `INTERVAL 1 YEAR`, which have variable sizes.
The window bounds must be non-negative constant values.

The `QUALIFY` clause is applicable only to window aggregates, and it
filters the result produced by the window aggregate.

## Table functions

Table functions are invoked using the syntax `TABLE(function(arguments))`.

See [Table functions](table.md#table-functions-1)

## `ASOF` joins

An `ASOF JOIN` operation combines rows from two tables based on
timestamp values.  For each row in the left table, the join
finds at most a single row in the right table that has the "closest"
timestamp value. The matched row on the right side is the closest
match whose timestamp column is compared using the comparison operator in
the `MATCH_CONDITION` clause.  Currently, only `>=` is supported.
The comparison is performed using SQL semantics, which returns `false`
when comparing `NULL` values with any other values.  Thus a `NULL`
timestamp in the left table will not match any timestamps in the right table.

Currently, only the `LEFT` form of the `ASOF JOIN` is supported.  In this case,
when there is no match for a row in the left table, the columns from
the right table are null-padded.

```sql
SELECT *
FROM left_table LEFT asof JOIN right_table
match_condition ( left_table.timecol >= right_table.timecol )
ON left_table.col = right_table.col
```

## Lambda expressions

Lambda expressions are a class of expressions that represent functions.
The grammar for lambda expressions is given by:

```
lambdaExpression:
      parameters '->' expression

parameters:
      '(' [ identifier [, identifier ]* ] ')'
  |   identifier
```

Lambda expressions can be used as arguments for higher-order functions.
Here is an example:

```sql
SELECT ARRAY_EXISTS(ARRAY[1, -12, 3], x -> x > 0)
```

The body of a lambda expression can refer to its parameters, to the
parameters of the lambda expressions that contain it, and to the
columns of the queries that contain it:

```sql
SELECT TRANSFORM(T.a, e -> e + T.x) FROM T
```

A lambda expression in a subquery can refer to the columns of the
enclosing queries:

```sql
SELECT T.x, (SELECT COUNT(*) FROM S WHERE ARRAY_EXISTS(S.b, e -> e = T.x)) FROM T
```

A lambda parameter hides a column with the same name.  To refer to
the column, use a qualified name, such as `T.x` in `x -> x * T.x`.

The body of a lambda expression cannot contain:

- a subquery
- an aggregate function, such as `SUM`
- a [grouping function](#grouping-functions), such as `GROUPING`
- a window aggregate, which uses `OVER`

An aggregate function can compute an argument of a higher-order
function, as in `TRANSFORM(ARRAY_AGG(x), e -> e * 2)`.

In an `ORDER BY` clause, the body of a lambda expression can refer
only to lambda parameters.  To use a column, give it as an argument
of the higher-order function, as in `ORDER BY ARRAY_EXISTS(T.a, e -> e = 2)`.
See [CALCITE-7941](https://issues.apache.org/jira/browse/CALCITE-7941).

## Setting options

```
setOptionStatement:
   SET identifier '=' ( ON | OFF | literal )
```

The SQL statement `SET VARIABLE = value;` can be used to control
various options that influence the processing of the program.  The
`value` can be either a SQL literal, or one of the identifiers `ON` or
`OFF`.  The case of the variable names is ignored.

These options apply globally across the entire SQL program,
irrespective of their position in the SQL program.

### Supported options

- `FELDERA_WARNINGS_ARE_ERRORS` - setting this option will convert all
  warnings into errors

- `FELDERA_IGNORE_WARNING_<name>` - for every type of warning there is
  a corresponding variable which can silence it.  The variable name is
  obtained by converting the warning name by replacing all spaces with
  underscores.  Example `SET FELDERA_IGNORE_WARNING_UNUSED_COLUMN = ON`.

### Experimental options

In addition, various "temporary" variables may be introduced (and
subsequently removed) to enable or disable compiler features that are
still considered experimental.  Possible example: `SET
FELDERA_USE_MULTI_JOINS = OFF`.

Currently the following options are available:

`ENFORCE_POSITIVE_INPUTS` if set to `TRUE`, the compiler inserts a
runtime check after every input table that has no primary key.  At
each step, the check verifies that no record in the accumulated
integral has a negative weight (i.e., the table has not received more
deletions for a key than insertions).  A violation causes the pipeline
to panic.  This option is intended for debugging pipelines that
produce unexpected results due to invalid input data.  Note: this
setting is expensive, and will trigger a full backfill for the
affected tables.

`FELDERA_AVOID_STAR_JOINS` if set to true the compiler will not
generate code using the new feature of "star joins", which are a
simple form of multi-joins.  We expect that option will be removed in
the near future.

`FELDERA_DISABLE_OPTIMIZATIONS` is a string containing a comma-separated list
of compiler passes.  The compiler does not run the passes in the list.
Use this option to work around a compiler bug, or to find which
optimization causes a problem.  Example:
`SET FELDERA_DISABLE_OPTIMIZATIONS = 'FuseExpensiveMaps,RemoveUselessLeftJoins';`.
The names are case-sensitive.  For a name that is not the name of a
compiler pass, the compiler gives a warning with the list of all the
pass names.

:::warning
Incorrect use of this option can produce unexpected results.  The
compiler does not check if a pass in the list is necessary: without a
necessary pass, the compilation can fail, or the pipeline can compute
incorrect results.  The names and the order of the compiler passes
are not stable: a new release can change, remove, or reorder them
without notice.  After a change of this option, the pipeline can fail
to restart from a checkpoint, or it may need to
[bootstrap](/pipelines/modifying#bootstrapping).
:::

If `FELDERA_FLAT_VARIANT` is set to `OFF`, the pipeline reverts to the
previous runtime representation for values of type
[`VARIANT`](/sql/json/#the-variant-type).
The previous representation will be
removed in a future release.  A user-defined
function that takes or returns a `VARIANT` must be written against the
representation the option selects; see
[`feldera_sqllib::SqlVariant`](/sql/udf).

The storage formats of the two representations are not compatible.
A pipeline that starts with the other representation does not find its
checkpointed state; it reports the tables and views this affects and waits
for approval before rebuilding them.

To continue running a pipeline created with the legacy format
from an old checkpoint, add the setting `SET FELDERA_FLAT_VARIANT = OFF;`
to the SQL program before restarting.  This will enable the program to correctly
read the old checkpoint representation.  Add it before the pipeline runs with
the new representation: once the pipeline checkpoints, the old checkpoint is
superseded, and setting the option no longer recovers that state.


`FELDERA_LAZY_UPSERT` if set to `ON`, the pipeline uses an optimized
implementation for tables with a primary key.  This implementation
does not support partial updates (JSON
[`update` events](/formats/json#the-insertdelete-format)).  Do not
enable this option if you need partial updates.  The default is `OFF`.
A change of this option can make the pipeline re-ingest its input data
(see [Bootstrapping](/pipelines/modifying#bootstrapping)).

`FELDERA_SMALL_STRING` if set to `ON`, the pipeline stores a string
of 15 bytes or less inline, without a shared reference count.  This
can decrease CPU and memory use when most strings are short (for
example codes, flags, or short IDs) and joins copy them into many
rows.  A longer string uses 16 bytes in place of 8, so a pipeline
with mostly long strings can be slower and use more memory.  The
default is `OFF`.  The storage format does not change, so a change
of this option does not affect checkpoints.

`FELDERA_WINDOW_SHARING_THRESHOLD` how windows formed by temporal
filters share inputs.  Two temporal filters that share an input keep
a single copy of the data.  This settings is the number of temporal
filters that are required to share a source in order to enable sharing.
The default is 10; setting the option to 0
disables the optimization.  This option is currently experimental.

## Reserved keywords

A reserved keyword can name a table, view, column, function, or alias
only when it is written as a [quoted identifier](identifiers.md), as in
`"select"`.  The following words are reserved:

| Initial | Reserved keywords |
|---|---|
| A | `ANY`, `ASOF` |
| C | `CALL`, `CASE`, `CREATE`, `CROSS`, `CURRENT`, `CURSOR` |
| D | `DATE`, `DATEADD`, `DATEDIFF`, `DATEPART`, `DATETIME`, `DATE_PART`, `DEFAULT`, `DEFINE`, `DELETE`, `DESCRIBE`, `DISTINCT`, `DROP` |
| E | `END-EXEC`, `EXCEPT`, `EXPLAIN` |
| F | `FETCH`, `FOREIGN`, `FRIDAY`, `FROM`, `FULL` |
| G | `GROUP`, `GROUPING` |
| H | `HAVING` |
| I | `IN`, `INDEX`, `INNER`, `INSERT`, `INTERSECT`, `INTERVAL`, `INTO` |
| J | `JOIN` |
| L | `LATENESS`, `LATERAL`, `LEFT`, `LIMIT` |
| M | `MATCH_CONDITION`, `MATCH_RECOGNIZE`, `MATERIALIZED`, `MEASURE`, `MERGE`, `MINUS`, `MONDAY` |
| N | `NATURAL`, `NEW`, `NEXT`, `NULL` |
| O | `OFFSET`, `ON`, `ORDER`, `ORDINAL`, `OUTER`, `OVER` |
| P | `PARTITION`, `PATTERN`, `PRIMARY` |
| Q | `QUALIFY` |
| R | `RANGE`, `REMOVE`, `RIGHT`, `ROLLUP`, `ROW`, `ROWS` |
| S | `SAFE_CAST`, `SAFE_OFFSET`, `SAFE_ORDINAL`, `SATURDAY`, `SELECT`, `SEMI`, `SET`, `SKIP`, `SOME`, `STREAM`, `SUNDAY` |
| T | `TABLE`, `TABLESAMPLE`, `THEN`, `THURSDAY`, `TIME`, `TIMESTAMP`, `TRY_CAST`, `TUESDAY` |
| U | `UNION`, `UNNEST`, `UNSIGNED`, `UPDATE`, `USING`, `UUID` |
| V | `VALUES`, `VARIANT` |
| W | `WEDNESDAY`, `WHEN`, `WHERE`, `WINDOW`, `WITH` |

Feldera reserves far fewer words than the SQL standard does; `AND`,
`CAST`, `COUNT`, `SUM`, `VARCHAR`, and several hundred other standard
keywords are legal unquoted identifiers.  A few of these words are
still unusable as unquoted column references:

- `ALL`, `EXISTS`, `NOT`, and `UNIQUE` begin an expression, so the
  parser rejects them where it expects an identifier.

- `FALSE`, `TRUE`, and `UNKNOWN` are literals, and `CURRENT_CATALOG`,
  `CURRENT_DATE`, `CURRENT_PATH`, `CURRENT_ROLE`, `CURRENT_SCHEMA`,
  `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `CURRENT_USER`, `LOCALTIME`,
  `LOCALTIMESTAMP`, `SESSION_USER`, `SYSTEM_USER`, and `USER` are
  functions that SQL calls without parentheses.  A column can carry
  such a name, but a bare reference to it is the literal or the
  function call.  Qualify the column with the name of its table, as in
  `t.user`, or quote it, as in `"user"`.

  Feldera does not support any of the functions in this list.
  Each such name is therefore unusable on its own, although none of them
  is a reserved keyword.  For the date and time functions use
  [`NOW()`](datetime.md#now), as in `CAST(NOW() AS DATE)` for `CURRENT_DATE`.

### Names of predefined objects

A table cannot take the name of a predefined function:
`CREATE TABLE abs(...)`, `CREATE TABLE now(...)`,
and `CREATE TABLE user(...)` are rejected.  Quoting the name does not
help; `CREATE TABLE "abs"(...)` is rejected too.  Choose a different name.
