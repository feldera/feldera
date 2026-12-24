# Map Operations

A MAP type can be created using the syntax `MAP<type, type>`.
For example `MAP<VARCHAR, INT>` is a map from strings to integers.

`MAP` keys of type `NULL` or `MAP` are not supported.

In `CREATE TABLE` and `CREATE TYPE` declarations there is no way to
specify the nullability of the values of a `MAP`.  The compiler will
always assume that map keys are *not* nullable, while values
*are* nullable:

```sql
CREATE TABLE t(m MAP<VARCHAR, INT>);
```

Table `T` will have a single column `m` whose values are nullable
maps, the map's keys are non-nullable `VARCHAR` values, while the
map's values are nullable `INT` values.

## Map literals

A `MAP` constructor has the syntax `MAP[`key `,` value ( `,` key `,` value )* `]`.
A `MAP` constructor whose keys and values are all constants is a map
literal.  Here is an example: `SELECT MAP['hi',2]`.

## NULL map keys

A map key cannot be `NULL`.  The compiler rejects a map literal with a
`NULL` key.  A `MAP` constructor whose key is `NULL` at runtime, such as
`MAP[k, 1]` when column `k` is `NULL`, causes a runtime error.  The same
applies to a [`MAP(sub-query)`](aggregates.md#map) that returns a `NULL`
key.

## Comparison Operations on Maps

Comparison operations (`=`, `<>`, `!=`, `>`, `<`, `>=`, `<=`) can be applied to maps and work as follows:

1. The keys are first sorted **lexicographically**.
2. If the keys are not equal, the result is determined by their lexicographical order.
3. If the keys are equal, their corresponding values are compared next.
4. If the values are also equal, the comparison moves to the next key-value pair until a difference is found.

#### Examples:

1. Given a table `T` with columns `c1 = MAP['v', 11, 'q', 66]` and `c2 = MAP['v', 22]`:
   - `SELECT c1 FROM T WHERE c1 < c2;` returns:
     -  `MAP['q', 66, 'v', 11]`

2. Given two maps where previously compared key-value pairs are equal, such as:
   - `MAP['f', 1, 'v', 0]` and `MAP['f', 1]`
   - The map with more elements, `MAP['f', 1, 'v', 0]`, is considered larger.

On maps, `=` is equivalent to `IS NOT DISTINCT FROM` and `<>` is
equivalent to `IS DISTINCT FROM`: two `NULL` values compare as equal,
so `MAP['x', NULL] = MAP['x', NULL]` is `true`.  A `NULL` value is
smaller than any other value.  `>`, `<`, `>=`, and `<=` are rejected
on maps whose keys or values contain `ROW` values.  See [comparing complex
values](comparisons.md#comparing-complex-values).


## Predefined functions on map values

| Function               | Description                                                                                           | Example                                                              |
|------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------|
| _map_`[`_key_`]`       | Returns the element in the map with the specified key. If there is no such key, the result is `NULL`.  | `MAP['x', 4, 'y', 3]['x']` => 4 |
| <a id="cardinality"></a>`CARDINALITY`(map)     | Returns the number of key-value pairs in the map.                                                      | `CARDINALITY(MAP['x', 4])` => 1 |
| <a id="map_concat"></a>`MAP_CONCAT`(map1, map2) | Returns a map with the elements in both maps; keys in the second map win. Returns `NULL` if any argument is `NULL` | `MAP_CONCAT(MAP['x', 4], MAP['y', 2])` => `MAP['x', 4, 'y', 2]` |
| <a id="map_contains_key"></a>`MAP_CONTAINS_KEY`(map, key) | Returns true when the map has an item with the specified key; `NULL` if any argument is `NULL`.  | `MAP_CONTAINS_KEY(MAP['x', 4], 'x')` => `true` |
| <a id="map_keys"></a>`MAP_KEYS`(map) | Returns a sorted ARRAY of the appropriate type with all the keys of the MAP.  | `MAP_KEYS(MAP['x', 4, 'y', 5])` => `['x', 'y']` |
| <a id="map_values"></a>`MAP_VALUES`(map) | Returns an ARRAY of the appropriate type with all the values of the MAP sorted by the order of the keys.  | `MAP_VALUES(MAP['x', 4, 'y', 5])` => `[4, 5]` |

## The `UNNEST` Operator

The `UNNEST` operator takes a `MAP` and returns a table with a row for
each key-value pair in the `MAP`.  If the input is a
map with 5 key-value pairs, the output is a table with 5 rows, each
row holding one key-value pair of the map.

When the `UNNEST` operator is used in self-joins as follows, an alias needs
to be used to name the key and value fields (`zips(city, zip)` in the example):

```sql
CREATE TABLE data(zipcodes MAP<VARCHAR, INT>, country VARCHAR);

CREATE VIEW v AS SELECT data.country, city, zip
FROM data CROSS JOIN UNNEST(data.zipcodes) AS zips(city, zip);
```

`UNNEST` applied to a `NULL` value returns an empty table.
