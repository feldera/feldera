# Comparison Operations

The following operations can take operands with multiple data types
but always return a Boolean value (sometimes nullable):
<table>
  <caption>Comparison Operations</caption>
  <tr>
    <th>Operation</th>
    <th>Definition</th>
    <th>Observation</th>
  </tr>
  <tr>
    <td><a id="eq"></a><code>=</code></td>
    <td>equality test</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="ne"></a><code>&lt;&gt;</code></td>
    <td>inequality test</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="neq"></a><code>!=</code></td>
    <td>inequality test, same as above</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="gt"></a><code>&gt;</code></td>
    <td>greater than</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a></td>
  </tr>
  <tr>
    <td><a id="lt"></a><code>&lt;</code></td>
    <td>less than</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a></td>
  </tr>
  <tr>
    <td><a id="gte"></a><code>&gt;=</code></td>
    <td>greater or equal</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a></td>
  </tr>
  <tr>
    <td><a id="lte"></a><code>&lt;=</code></td>
    <td>less or equal</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a></td>
  </tr>
  <tr>
    <td><a id="isnull"></a><code>IS NULL</code></td>
    <td>true if operand is <code>NULL</code></td>
    <td><a href="#row-is-null">differs from the SQL standard</a> for <code>ROW</code> values</td>
  </tr>
  <tr>
    <td><a id="isnotnull"></a><code>IS NOT NULL</code></td>
    <td>true if operand is not <code>NULL</code></td>
    <td><a href="#row-is-null">differs from the SQL standard</a> for <code>ROW</code> values</td>
  </tr>
  <tr>
    <td><a id="nne"></a><code>&lt;=&gt;</code></td>
    <td>equality check that treats <code>NULL</code> values as equal</td>
    <td>result is not nullable; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="distinct"></a><code>IS DISTINCT FROM</code></td>
    <td>check if two values are not equal, treating <code>NULL</code> as equal</td>
    <td>result is not nullable; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="notdistinct"></a><code>IS NOT DISTINCT FROM</code></td>
    <td>check if two values are the same, treating <code>NULL</code> values as equal</td>
    <td>result is not nullable; <a href="#comparing-floating-point-values">warns</a> for floating point values</td>
  </tr>
  <tr>
    <td><a id="between"></a><code>BETWEEN [ASYMMETRIC] ... AND ...</code></td>
    <td><code>x BETWEEN a AND b</code> is the same as <code>a &lt;= x AND x &lt;= b</code></td>
    <td>inclusive at both endpoints</td>
  </tr>
  <tr>
    <td><a id="notbetween"></a><code>NOT BETWEEN [ASYMMETRIC] ... AND ...</code></td>
    <td>The <code>NOT</code> of the previous operator</td>
    <td>not inclusive at either endpoint</td>
  </tr>
  <tr>
    <td><a id="symmetric-between"></a><code>BETWEEN SYMMETRIC ... AND ...</code></td>
    <td><code>x BETWEEN SYMMETRIC a AND b</code> is the same as <code>(a &lt;= x AND x &lt;= b) OR (b &lt;= x AND x &lt;= a)</code></td>
    <td>inclusive at both endpoints; order of endpoints does not matter</td>
  </tr>
  <tr>
    <td><a id="symmetric-notbetween"></a><code>NOT BETWEEN SYMMETRIC ... AND ...</code></td>
    <td>The <code>NOT</code> of the previous operator</td>
    <td>not inclusive at either endpoint</td>
  </tr>
  <tr>
    <td><a id="in"></a><code>... [NOT] IN ...</code></td>
    <td>checks whether value appears/does not appear in a list or set</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a></td>
  </tr>
  <tr>
    <td><a id="any"></a><code>value &lt;OP&gt; ANY (query)</code></td>
    <td><code>true</code> if the comparison holds for some row of the query; <code>NULL</code> if it holds for no row and some comparison is <code>NULL</code>; <code>false</code> otherwise, also when the query has no rows.  <code>&lt;OP&gt;</code> is one of <code>=</code>, <code>&lt;&gt;</code>, <code>&lt;</code>, <code>&lt;=</code>, <code>&gt;</code>, and <code>&gt;=</code>; the query can be a <code>VALUES</code> list.  In place of the query, an array gives one row for each element; the result is <code>NULL</code> if the array is <code>NULL</code></td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; examples: <code>10 &lt;= ANY (VALUES 10, 20, 30)</code> is <code>true</code>, <code>3 = ANY (ARRAY[1, 2, NULL])</code> is <code>NULL</code></td>
  </tr>
  <tr>
    <td><a id="some"></a><code>value &lt;OP&gt; SOME (query)</code></td>
    <td>A synonym for <code>ANY</code></td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; example: <code>10 &lt;= SOME (VALUES 10, 20, 30)</code> is <code>true</code></td>
  </tr>
  <tr>
    <td><a id="all"></a><code>value &lt;OP&gt; ALL (query)</code></td>
    <td><code>true</code> if the comparison holds for every row of the query, also when the query has no rows; <code>NULL</code> if it fails for no row and some comparison is <code>NULL</code>; <code>false</code> otherwise.  As for <code>ANY</code>, the query can be an array</td>
    <td>rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>; examples: <code>10 &lt;= ALL (VALUES 10, 20, 30)</code> is <code>true</code>, <code>3 &gt; ALL (ARRAY[1, 2])</code> is <code>true</code></td>
  </tr>
  <tr>
    <td><a id="exists"></a><code>EXISTS query</code></td>
    <td>check whether query results have at least one row</td>
    <td></td>
  </tr>
  <tr>
    <td><a id="unique"></a><code>UNIQUE query</code></td>
    <td><code>true</code> unless two rows of the query have no <code>NULL</code> column and are not distinct, compared column by column with <a href="#notdistinct"><code>IS NOT DISTINCT FROM</code></a></td>
    <td>a row with a <code>NULL</code> column is never a duplicate; a <code>ROW</code> value with <code>NULL</code> fields <a href="#row-is-null">is not <code>NULL</code></a></td>
  </tr>
</table>

## Comparing numbers of different types {#comparing-numbers}

To compare two numbers of different types, the compiler converts them
to a common type:

| Types of the operands | Common type |
|-----------------------|-------------|
| two signed integer types | the wider type |
| a signed and an unsigned integer type | the smallest signed type that holds all the values of both types; `DECIMAL(20, 0)` for `BIGINT UNSIGNED` |
| `DECIMAL(p1, s1)` and `DECIMAL(p2, s2)` | `DECIMAL(p, s)`, where `s` is the larger of `s1` and `s2`, and `p` leaves enough digits before the decimal point for both types |
| `DECIMAL` and a signed integer type | the same rule; the integer type counts as a `DECIMAL` with scale 0 |
| `REAL` or `DOUBLE`, and a signed integer type or `DECIMAL` | the floating point type |
| `REAL` and `DOUBLE` | `DOUBLE` |

The conversion to a `DECIMAL` type does not round, so the comparison is
exact: the `DECIMAL(5, 0)` value `4` is less than the `DECIMAL(5, 2)`
value `4.75`.  The conversion to a floating point type can round, so
two different numbers can compare as equal.

A `DECIMAL` type has at most 38 digits.  When the common type needs
more, it is `DECIMAL(38, s)`.  A value that has more than `38 - s`
digits before the decimal point does not fit in this type, and the
comparison causes a run time error.  For example:

```sql
CREATE TABLE prices(total DECIMAL, price DECIMAL(10, 2));
CREATE VIEW v AS SELECT * FROM prices WHERE total = price;
```

The type of `total` is `DECIMAL(38, 0)`, so both columns are converted to
`DECIMAL(38, 2)`, and a `total` with more than 36 digits causes an error.
A smaller precision for `total`, such as `DECIMAL(30, 0)`, avoids it.

These rules apply to `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT]
DISTINCT FROM`, `IN`, comparisons with `SOME` or `ANY`, `CASE x WHEN v`,
and the shared columns of `NATURAL JOIN` and `JOIN ... USING`.  They also
apply to the numbers inside `ARRAY`, `MAP`, and `ROW` values.

## Comparing floating point values {#comparing-floating-point-values}

Floating point arithmetic rounds its results, so two computations of
the same quantity can produce `REAL` or `DOUBLE` values that differ in
their last bits: `0.1e0 + 0.2e0 = 0.3e0` is `false`.  Testing floating point
values for equality, or grouping by such columns, gives results that
depend on how the values were computed rather than on the quantities
they represent.

The compiler therefore emits the warning `Floating point equality` when
one of the constructs listed below compares floating point values for
equality, including values nested inside `ROW`, `ARRAY`, and `MAP`
values:

| Construct | What is compared |
|-----------|------------------|
| `=`, `<>`, `!=`, `<=>`, `IS [NOT] DISTINCT FROM`, `NULLIF` | the two operands |
| `IN`, `NOT IN`, `=` or `<>` with `SOME`, `ANY`, or `ALL`, `CASE x WHEN v` | the value and each candidate |
| `GROUP BY`, `PARTITION BY`, `DISTINCT ON` | the grouping keys |
| `DISTINCT`, `UNION`, `INTERSECT [ALL]`, `EXCEPT [ALL]`, `UNIQUE` | whole rows |
| `COUNT(DISTINCT x)` and other `DISTINCT` aggregates, `MODE` | the aggregated values |
| `NATURAL JOIN`, `JOIN ... USING` | the shared columns |
| `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST` | the `ORDER BY` keys, to detect ties |
| `PIVOT` | the `FOR` columns and the pivot values |
| `ARRAY_CONTAINS`, `ARRAY_POSITION`, `ARRAY_REMOVE`, `ARRAY_DISTINCT`, `ARRAY_EXCEPT`, `ARRAY_UNION`, `ARRAY_INTERSECT`, `ARRAYS_OVERLAP` | the array elements |
| `map[key]`, `MAP_CONTAINS_KEY` | the map keys |
| `PRIMARY KEY`, `CREATE INDEX` | the key columns |

The analysis inspects declared types only, so it does not report a
`VARIANT` value that holds a floating point number at run time.

To avoid the problem, store quantities that are compared or grouped as
`DECIMAL` values, or convert them before comparing: `ROUND(x, 2) =
ROUND(y, 2)` still compares floating point values, whereas `CAST(x AS
DECIMAL(10, 2)) = CAST(y AS DECIMAL(10, 2))` compares exact values.  A
comparison with a tolerance, such as `ABS(x - y) < 1e-9`, is an
ordering comparison and produces no warning either.

The statement `SET FELDERA_IGNORE_WARNING_FLOATING_POINT_EQUALITY = ON`
silences the warning for the whole program; see the
[compiler options](/sql/grammar#supported-options).

## Comparing complex values

Comparison operations (`=`, `<>`, `!=`, `<`, `>`, `<=`, `>=`, `<=>`,
`IS NULL`, `IS NOT NULL`) are defined on all data types, even generic
and recursive data types (including `ARRAY`, `MAP`, `ROW`, `VARIANT`,
user-defined types).  The exceptions are that `=`, `<>`, `!=`, `<`,
`>`, `<=`, and `>=` are [rejected on `ROW` values](#comparing-row-values),
and that `<`, `>`, `<=`, and `>=` are [rejected on `ARRAY` and `MAP`
values that contain `ROW` values](#comparing-array-and-map-values).

Equality needs no notion of order.  Two `ARRAY` values are equal when
they have the same length and equal elements at each index; two `MAP`
values are equal when they have exactly the same keys, each with an
equal value.

The ordering comparisons `<`, `<=`, `>` and `>=` do need one, and they
are lexicographic on the structure of the type: the two values are
walked in parallel, and the result is decided by the first position
where they differ.  Which positions are walked, and in what order,
depends on the type:

- the fields of a `ROW`, in the order they are declared;
- the elements of an `ARRAY`, by increasing index;
- the entries of a `MAP`, by increasing key; each entry contributes
  its key first and then its value.  A map has no order of its own, so
  the order in which a literal writes its entries never matters:
  `MAP['b', 1, 'a', 2]` and `MAP['a', 2, 'b', 1]` are the same value.

A `NULL` is smaller than any other value at the position where it
occurs, whatever the `NULLS FIRST` or `NULLS LAST` clause of an
enclosing `ORDER BY` says; that clause orders the rows, not the
insides of a value.  For example, `ARRAY[NULL] < ARRAY[1]` is `true`.
This affects fields, array elements, map values, and
[`NULL` map keys](map.md#null-map-keys), which are deprecated.

`ORDER BY`, including the `ORDER BY` of a window, and `SORT_ARRAY`
sort values in the same order, and `MIN`, `MAX`, `ARG_MIN`, `ARG_MAX`,
`ARRAY_MIN`, and `ARRAY_MAX` choose values in the same order.  These
accept `ROW` values: for example, `MIN` over `ROW(1, NULL)` and
`ROW(1, 2)` is `ROW(1, NULL)`.

### Comparing `ARRAY` and `MAP` values

For `ARRAY` and `MAP` values `=` is equivalent to `IS NOT DISTINCT
FROM`, and `<>` is equivalent to `IS DISTINCT FROM`: two `NULL`
elements compare as equal instead of producing `NULL`.  For example,
`ARRAY[1, NULL] = ARRAY[1, NULL]` is `true`, whereas the three-valued
logic of the SQL standard would give `NULL`.  Comparing two non-`NULL`
arrays or maps therefore never produces `NULL`.

The equivalence covers the elements, not the operands themselves.
When one operand is a `NULL` array or a `NULL` map, `=` produces
`NULL` as any other comparison does, while `IS NOT DISTINCT FROM`
produces `false`.

Elements, keys, and values that are [`ROW` values](#comparing-row-values)
are compared using `IS NOT DISTINCT FROM` as well, so `=`, `<>`, and
`!=` are accepted on arrays and maps that contain `ROW` values.
The ordering comparisons are rejected on `ROW` values, so `<`, `<=`,
`>`, `>=`, `BETWEEN`, `GREATEST`, `LEAST`, `GREATEST_IGNORE_NULLS`,
and `LEAST_IGNORE_NULLS` are also rejected on arrays and maps that
contain `ROW` values at any depth, such as values of type
`ROW(x INT) ARRAY`, `ROW(x INT) ARRAY ARRAY`, `MAP<VARCHAR, ROW(x INT)>`,
or `MAP<ROW(x INT), INT>`.

### Comparing `ROW` values {#comparing-row-values}

Feldera rejects `=`, `<>`, `!=`, `<`, `<=`, `>`, and `>=` between
`ROW` values, and `IN`, `NOT IN`, and comparisons with `SOME`, `ANY`,
or `ALL` with a `ROW` value on the left.

The reason is that the standard meaning of these operators on `ROW`
values surprises most users.  The standard compares the fields
under three-valued logic.  For `=` and `<>`, the fields are compared
pairwise: `=` is `false` as soon as one pair of fields differs, `true`
when every pair is equal, and `NULL` otherwise.  For `<`, `<=`, `>`,
and `>=`, the fields are compared in order, and the first pair that is
not known to be equal decides the result; when that pair contains a
`NULL`, the result is `NULL`.  A `NULL` field therefore does not
simply make the whole comparison `NULL`:

<table>
  <tr>
    <th>Comparison</th>
    <th>Standard result</th>
    <th>Why</th>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) = ROW(2, NULL)</code></td>
    <td><code>false</code></td>
    <td>the first fields differ, so the rest does not matter</td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) = ROW(1, NULL)</code></td>
    <td><code>NULL</code></td>
    <td>the first fields are equal, the second pair is unknown</td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) &lt;&gt; ROW(2, NULL)</code></td>
    <td><code>true</code></td>
    <td>one pair differs, so the two rows are known to differ</td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) &lt; ROW(2, NULL)</code></td>
    <td><code>true</code></td>
    <td>the first fields decide</td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) &lt; ROW(1, 2)</code></td>
    <td><code>NULL</code></td>
    <td>the first fields are equal, the second pair is unknown</td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL) &lt;= ROW(1, NULL)</code></td>
    <td><code>NULL</code></td>
    <td>the first fields are equal, the second pair is unknown</td>
  </tr>
</table>

Two different values thus compare as `false`, while two identical ones
compare as `NULL`: a `ROW` value is not equal to itself, and not `<=`
itself, once any field is `NULL`.  A query that gets this wrong
silently drops or keeps the wrong rows, because `WHERE` treats `NULL`
as `false`.  Rejecting the comparison forces the choice to be
explicit.

Write [`IS NOT DISTINCT FROM`](#notdistinct) in place of `=`, and [`IS
DISTINCT FROM`](#distinct) in place of `<>` and `!=`.  Both treat
`NULL` values as equal and always produce a Boolean, never `NULL`.
[`<=>`](#nne) is a shorthand for `IS NOT DISTINCT FROM`, and is
accepted as well:

```sql
CREATE TYPE point AS (x INT, y INT);
CREATE TABLE T(p point, q point);
-- Rejected:
--   CREATE VIEW v AS SELECT p = q, p <> q FROM T;
CREATE VIEW v AS SELECT p IS NOT DISTINCT FROM q, p IS DISTINCT FROM q FROM T;
CREATE VIEW w AS SELECT p <=> q FROM T;
```

No operator replaces `<`, `<=`, `>`, and `>=`; compare the fields
instead:

```sql
CREATE TYPE point AS (x INT, y INT);
CREATE TABLE T(p point, q point);
-- Rejected:
--   CREATE VIEW v AS SELECT p < q FROM T;
CREATE VIEW v AS SELECT T.p.x < T.q.x OR (T.p.x = T.q.x AND T.p.y < T.q.y) FROM T;
```

A user-defined type declared with `CREATE TYPE ... AS (...)` is a
`ROW` type (see [user-defined types](types.md#user-defined-types)), so
the restriction applies to values of such types as well.

A program can also compare `ROW` values without writing one of these
operators.  The compiler rejects each of the following forms; the last
column gives the accepted rewrite:

<table>
  <tr>
    <th>Rejected</th>
    <th>Why</th>
    <th>Write instead</th>
  </tr>
  <tr>
    <td><code>r = s</code></td>
    <td>explicit equality</td>
    <td><code>r IS NOT DISTINCT FROM s</code>, or <code>r &lt;=&gt; s</code></td>
  </tr>
  <tr>
    <td><code>r &lt;&gt; s</code>, <code>r != s</code></td>
    <td>explicit inequality</td>
    <td><code>r IS DISTINCT FROM s</code></td>
  </tr>
  <tr>
    <td><code>l JOIN r ON l.p = r.p</code></td>
    <td>the join condition is an equality test</td>
    <td><code>l JOIN r ON l.p IS NOT DISTINCT FROM r.p</code></td>
  </tr>
  <tr>
    <td><code>l NATURAL JOIN r</code>, <code>l JOIN r USING (p)</code></td>
    <td>equality on the shared <code>ROW</code> columns is implied</td>
    <td>an explicit <code>ON ... IS NOT DISTINCT FROM ...</code> condition</td>
  </tr>
  <tr>
    <td><code>r IN (v1, v2)</code></td>
    <td>expands to <code>r = v1 OR r = v2</code></td>
    <td><code>r IS NOT DISTINCT FROM v1 OR r IS NOT DISTINCT FROM v2</code></td>
  </tr>
  <tr>
    <td><code>r IN (SELECT p FROM s)</code></td>
    <td>expands to an equality test</td>
    <td><code>EXISTS (SELECT 1 FROM s WHERE s.p IS NOT DISTINCT FROM r)</code></td>
  </tr>
  <tr>
    <td><code>r NOT IN (SELECT p FROM s)</code></td>
    <td>expands to an equality test</td>
    <td><code>NOT EXISTS (SELECT 1 FROM s WHERE s.p IS NOT DISTINCT FROM r)</code></td>
  </tr>
  <tr>
    <td><code>(a, b) IN (SELECT x, y FROM s)</code></td>
    <td>a row constructor builds a <code>ROW</code> value</td>
    <td><code>EXISTS (SELECT 1 FROM s WHERE (a, b) IS NOT DISTINCT FROM (s.x, s.y))</code></td>
  </tr>
  <tr>
    <td><code>r &lt; SOME (SELECT p FROM s)</code>, and the same with <code>ANY</code> or another comparison</td>
    <td>quantified comparisons do not support <code>ROW</code> values</td>
    <td><code>EXISTS (SELECT 1 FROM s WHERE c)</code>, where <code>c</code> compares the fields of <code>r</code> and <code>s.p</code>; for <code>=</code> and <code>&lt;&gt;</code> use <code>IS [NOT] DISTINCT FROM</code></td>
  </tr>
  <tr>
    <td><code>r &lt; ALL (SELECT p FROM s)</code>, and the same with another comparison</td>
    <td>quantified comparisons do not support <code>ROW</code> values</td>
    <td><code>NOT EXISTS (SELECT 1 FROM s WHERE (c) IS NOT TRUE)</code>, where <code>c</code> compares the fields of <code>r</code> and <code>s.p</code>; for <code>=</code> and <code>&lt;&gt;</code> use <code>IS [NOT] DISTINCT FROM</code></td>
  </tr>
  <tr>
    <td><code>CASE r WHEN v THEN a ELSE b END</code></td>
    <td>expands to <code>r = v</code></td>
    <td><code>CASE WHEN r IS NOT DISTINCT FROM v THEN a ELSE b END</code></td>
  </tr>
  <tr>
    <td><code>NULLIF(r, v)</code></td>
    <td>returns <code>NULL</code> when <code>r = v</code></td>
    <td><code>CASE WHEN r IS NOT DISTINCT FROM v THEN NULL ELSE r END</code></td>
  </tr>
  <tr>
    <td><code>r &lt; s</code>, <code>r &lt;= s</code>, <code>r &gt; s</code>, <code>r &gt;= s</code></td>
    <td>explicit ordering comparison</td>
    <td>compare the fields: <code>r.x &lt; s.x OR (r.x = s.x AND r.y &lt; s.y)</code></td>
  </tr>
  <tr>
    <td><code>r BETWEEN a AND b</code></td>
    <td>expands to <code>r &gt;= a AND r &lt;= b</code></td>
    <td>compare the fields of <code>r</code> with those of <code>a</code> and <code>b</code></td>
  </tr>
  <tr>
    <td><code>GREATEST(r, s)</code>, <code>LEAST(r, s)</code>, <code>GREATEST_IGNORE_NULLS(r, s)</code>, <code>LEAST_IGNORE_NULLS(r, s)</code></td>
    <td>the result is chosen by comparing the arguments</td>
    <td>a <code>CASE</code> expression that compares the fields</td>
  </tr>
  <tr>
    <td><code>a &lt; b</code> where <code>a</code> and <code>b</code> are arrays or maps that contain <code>ROW</code> values</td>
    <td>the <code>ROW</code> values inside are ordered</td>
    <td>compare the fields of the elements</td>
  </tr>
  <tr>
    <td><code>(a, b) = (c, d)</code>, <code>(a, b) &lt;&gt; (c, d)</code>, <code>(a, b) &lt; (c, d)</code></td>
    <td>a row constructor builds a <code>ROW</code> value</td>
    <td><code>(a, b) IS [NOT] DISTINCT FROM (c, d)</code>, <code>a &lt; c OR (a = c AND b &lt; d)</code></td>
  </tr>
</table>

A join on `ROW` values matches two rows when their fields are pairwise
not distinct, so two `NULL` fields match, and so do two `NULL` rows:

```sql
CREATE TYPE point AS (x INT, y INT);
CREATE TABLE l(p point);
CREATE TABLE r(p point);
-- Rejected: SELECT * FROM l JOIN r ON l.p = r.p;
CREATE VIEW v AS SELECT * FROM l JOIN r ON l.p IS NOT DISTINCT FROM r.p;
```

An `IN` subquery becomes a join.  SQL has no `IS NOT DISTINCT FROM
ANY`, so rewrite the subquery as a correlated `EXISTS`:

```sql
-- Rejected: SELECT * FROM l WHERE l.p IN (SELECT p FROM r);
CREATE VIEW w AS SELECT * FROM l
WHERE EXISTS (SELECT 1 FROM r WHERE r.p IS NOT DISTINCT FROM l.p);
```

The following remain legal on `ROW` values:

- `IS [NOT] DISTINCT FROM`, `<=>`, and `IS [NOT] NULL`, which
  [differs from the SQL standard](#row-is-null);
- constructs that group values rather than compare them, because they
  use distinctness and not equality: `GROUP BY`, `SELECT DISTINCT`,
  `PARTITION BY`, `UNION`, `INTERSECT`, `EXCEPT`, and `UNIQUE`;
- constructs that sort or choose values in the order described in
  [comparing complex values](#comparing-complex-values): `ORDER BY`,
  `MIN`, `MAX`, `ARG_MIN`, `ARG_MAX`, `SORT_ARRAY`, `ARRAY_MIN`, and
  `ARRAY_MAX`;
- `=`, `<>`, and `!=` between `ARRAY` or `MAP` values that contain
  `ROW` values, which [compare the `ROW` values using `IS NOT DISTINCT
  FROM`](#comparing-array-and-map-values).

The restriction covers row constructors, such as `(a, b)` in
`(a, b) = (c, d)` or in `(a, b) IN (SELECT x, y FROM s)`: a row
constructor builds a `ROW` value like any other.  Compare the fields,
`a = c AND b = d` or `a < c OR (a = c AND b < d)`, if that is what you
mean.

<a id="row-is-null"></a>`IS NULL` and `IS NOT NULL` on `ROW` values do not follow the SQL
standard.  In Feldera, `r IS NULL` is `true` only when the `ROW` value
`r` is itself `NULL`, whatever its fields hold, and `r IS NOT NULL` is
always the negation of `r IS NULL`.  A row constructor such as `(a, b)`
is never `NULL`.  The standard looks at the fields instead: `r IS NULL`
is `true` when every field is `NULL`, and `r IS NOT NULL` is `true` when
no field is `NULL`, so a `ROW` value with some `NULL` fields is neither.

<table>
  <tr>
    <th><code>r</code></th>
    <th>Feldera <code>r IS NULL</code></th>
    <th>Feldera <code>r IS NOT NULL</code></th>
    <th>Standard <code>r IS NULL</code></th>
    <th>Standard <code>r IS NOT NULL</code></th>
  </tr>
  <tr>
    <td><code>NULL</code></td>
    <td><code>true</code></td>
    <td><code>false</code></td>
    <td><code>true</code></td>
    <td><code>false</code></td>
  </tr>
  <tr>
    <td><code>ROW(NULL, NULL)</code></td>
    <td><code>false</code></td>
    <td><code>true</code></td>
    <td><code>true</code></td>
    <td><code>false</code></td>
  </tr>
  <tr>
    <td><code>ROW(1, NULL)</code></td>
    <td><code>false</code></td>
    <td><code>true</code></td>
    <td><code>false</code></td>
    <td><code>false</code></td>
  </tr>
  <tr>
    <td><code>ROW(1, 2)</code></td>
    <td><code>false</code></td>
    <td><code>true</code></td>
    <td><code>false</code></td>
    <td><code>true</code></td>
  </tr>
</table>

To test the fields as the standard does, write the condition on the
fields, such as `r.a IS NULL AND r.b IS NULL`.  The same rule decides
which rows [`UNIQUE`](#unique) treats as having a `NULL` column.

## Other conditional operators

<table>
  <tr>
    <td><a id="case"></a><code>CASE value WHEN value1 [, value11 ]* THEN result1 [ WHEN valueN [, valueN1 ]* THEN resultN ]* [ ELSE resultZ ] END</code></td>
    <td>Simple case expression: returns the result corresponding to the first valueN that matches value.</td>
  </tr>
  <tr>
    <td><code>CASE WHEN condition1 THEN result1 [ WHEN conditionN THEN resultN ]* [ ELSE resultZ ] END</code></td>
    <td>Searched case: returns result corresponding to first condition that evaluates to 'true'.</td>
  </tr>
  <tr>
    <td><a id="coalesce"></a><code>COALESCE(value0, value1 [, valueN ]*)</code></td>
    <td>Returns the first non-null value. For example, <code>COALESCE(NULL, 5)</code> returns 5.</td>
  </tr>
  <tr>
    <td><a id="greatest"></a><code>GREATEST( expr [, expr ]* )</code></td>
    <td>The largest of a number of expressions; if any argument is <code>NULL</code>, the result is <code>NULL</code>.  Rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>.</td>
  </tr>
  <tr>
    <td><a id="greatest_ignore_nulls"></a><code>GREATEST_IGNORE_NULLS( expr [, expr ]* )</code></td>
    <td>The largest of a number of expressions; only if all arguments are <code>NULL</code>, the result is <code>NULL</code>; otherwise <code>NULL</code> values are ignored.  Rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>.</td>
  </tr>
  <tr>
    <td><a id="if"></a><code>IF( condition, ifTrue, ifFalse )</code></td>
    <td>Returns ifTrue if the condition evaluates to 'true', returns ifFalse otherwise.</td>
  </tr>
  <tr>
    <td><a id="ifnull"></a><code>IFNULL( left, right )</code></td>
    <td>Equivalent to <code>COALESCE(left, right)</code>.</td>
  </tr>
  <tr>
    <td><a id="least"></a><code>LEAST( expr [, expr ]* )</code></td>
    <td>The smallest of a number of expressions; if any argument is <code>NULL</code>, the result is <code>NULL</code>.  Rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>.</td>
  </tr>
  <tr>
    <td><a id="least_ignore_nulls"></a><code>LEAST_IGNORE_NULLS( expr [, expr ]* )</code></td>
    <td>The smallest of a number of expressions; only if all arguments are <code>NULL</code>, the result is <code>NULL</code>; otherwise <code>NULL</code> values are ignored.  Rejected for <a href="#comparing-row-values"><code>ROW</code> values</a>.</td>
  </tr>
  <tr>
    <td><a id="nullif"></a><code>NULLIF(value0, value1)</code></td>
    <td>Returns `NULL` if value0 and value1 are the same. For example, <code>NULLIF(5, 5)</code> returns NULL; <code>NULLIF(5, 0)</code> returns 5.</td>
  </tr>
</table>
