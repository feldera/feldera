# Floating Point Operations

We support standard IEEE 754 floating point types.

`double` is a 64-bit standard FP value.  Accepted synonyms are
`float8` and `float64`.

`float` is a 32-bit standard FP value.  Accepted synonyms are
`float4`, and `float32`.

Floating point values include special values, such as `NaN` (not a
number), `Infinity`, and `-Infinity`.  An alternative spelling for
`-Infinity` is `-inf`, and an alternative spelling for `Infinity` is
`inf`, and an alternative spelling for 'NaN' is 'nan'.  When written
as SQL literals, these values have to be surrounded by simple quotes:
`'inf'`.  Please note that these strings are case-insensitive; spaces
surrounding the value are ignored, but spaces inside it are not.

Infinity plus any finite value equals Infinity, as does Infinity plus
Infinity.  Infinity minus `Infinity` yields `NaN`.

`NaN` (not a number) value is used to represent undefined results.
An operation with a `NaN` input yields `NaN`.  The only exception
is when the operation's output does not depend on the `NaN` value:
an example is `NaN` raised to the zero power yields one.

Unlike IEEE 754, which leaves `NaN` unordered, Feldera SQL orders all
floating point values, both when sorting and when comparing them with
`=`, `<`, `>`, and the other comparison operators.  This is the same
order as in PostgreSQL:

- `-Infinity` is smaller than every other value.
- `NaN` is greater than every other value, including `Infinity`.
- All `NaN` values are equal to each other: `NaN = NaN` is `true`.
- `-0e0` and `0e0` are equal.

Rounding makes floating point values unreliable operands for equality
tests, `GROUP BY`, and `DISTINCT`; the compiler warns about such uses.
See [comparing floating point values](/sql/comparisons#comparing-floating-point-values).

The legal operations are `+` (plus, unary and binary), `-` (minus,
unary and binary), `*` (multiplication), `/` (division), `%`
(modulus).

Modulus happens as follows:
For: ``mod = x % y``
- if ``x >= 0`` and ``y > 0`` then: ``x - (floor(x / y) * y)``
- if ``x >= 0`` and ``y < 0`` then: ``x % abs(y)``
- if ``x < 0`` and ``y > 0`` then: ``- abs(x) % y``
- if ``x < 0`` and ``y < 0`` then: ``- abs(x) % abs(y)``

Division by zero returns Infinity (or `NaN` in case of `0e0 / 0e0`).
Modulus by zero returns `NaN`.

`MOD(x, y)` is the same as `x % y`.

The result of a modulus can be very different from the expected decimal
result, because the operands are approximations.  For example, the
`DOUBLE` value closest to 0.1 is slightly larger than 0.1, so
`1e0 % 1e-1` is `0.09999999999999995` and not 0.  Use `DECIMAL` operands
for an exact result: `1.0 % 0.1` is 0.

Casting a string to a floating-point value produces a runtime error
when parsing fails.  `SAFE_CAST` returns `NULL` instead.

Casting a value that is out of the supported range to a floating
point type will produce a value that is `inf` or `-inf`.

Casting a floating-point value to a string produces the shortest
string that parses back to the exact same value.  Such a string uses
up to 9 significant digits for `REAL` and up to 17 for `DOUBLE`.

Please note that numeric values with a decimal point have the
`decimal` type by default.  To write a floating-point literal you have
to include the `e` for exponent using the following grammar:

digits`.`digits[`e`[`+-`]digits]

[digits]`.`digits[`e`[`+-`]digits]

Alternatively, you can use an explicit cast:

```sql
REAL '1.23'  -- string style
1.23::REAL   -- PostgreSQL style
```

## Differences from IEEE 754

Feldera has only one zero and only one `NaN` value.  An operation
whose IEEE 754 result is a negative zero produces `0e0`: for example
`-x` when `x` is zero, `0e0 * -1e0`, or `CAST('-0' AS DOUBLE)`.
Some results differ from the results that IEEE 754 specifies:

- `1e0 / -0e0` is `Infinity`; IEEE 754 specifies `-Infinity`.
- `POWER(-0e0, -1e0)` is `Infinity`; IEEE 754 specifies `-Infinity`.
- `ATAN2(0e0, -0e0)` is `0`; IEEE 754 specifies pi.
- A zero converted to a string never has a minus sign.

## Predefined functions on Floating-point Values

<table>
  <tr>
    <th>Function</th>
    <th>Types</th>
    <th>Description</th>
  </tr>
  <tr>
    <td><a id="abs"></a><code>ABS(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>absolute value</td>
  </tr>
  <tr>
    <td><a id="acos"></a><code>ACOS(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The arccosine of the value, returned as radians. The returned value is in the range <code>[0, pi]</code> or <code>NaN</code> if the value is outside the range of <code>[-1, 1]</code>. <code>acos</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="acosh"></a><code>ACOSH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic arccosine of the value, returned as radians. <code>acosh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="asin"></a><code>ASIN(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The arcsine of the value, returned as radians. The returned value is in the range <code>[-pi/2, pi/2]</code> or <code>NaN</code> if the value is outside the range of <code>[-1, 1]</code>. <code>asin</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="asinh"></a><code>ASINH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic arcsine of the value, returned as radians. <code>asinh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="atan"></a><code>ATAN(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The arctangent of the value, returned as radians. The returned value is in the range <code>[-pi/2, pi/2]</code>. <code>atan</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="atan2"></a><code>ATAN2(y, x)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The arctangent of <code>y/x</code>, returned as radians. <code>atan2</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="atanh"></a><code>ATANH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic arctangent of the value, returned as radians. <code>atanh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="cbrt"></a><code>CBRT(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>Calculates the cube root of the given value. <code>cbrt</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="ceil"></a><code>CEIL(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Ceiling function: nearest integer value greater than or equal to argument (result is a floating point value)</td>
  </tr>
  <tr>
    <td><a id="cos"></a><code>COS(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The cosine of value as radians. <code>cos</code> only supports argument of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="cosh"></a><code>COSH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic cosine of the value as radians. <code>cosh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="csc"></a><code>CSC(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The cosecant of the value as radians. <code>csc</code> only supports arguments of type double, so all other types are cast to double. Returns a double. For undefined values of <code>csc</code> (like <code>csc(pi)</code>) a fixed arbitrary value may be returned.</td>
  </tr>
  <tr>
    <td><a id="csch"></a><code>CSCH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic cosecant of the value as radians. <code>csch</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="cot"></a><code>COT(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The cotangent of the value as radians. <code>cot</code> only supports arguments of type double, so all other types are cast to double. Returns a double. For undefined values of <code>cot</code> (like <code>cot(pi)</code>) a fixed arbitrary value may be returned.</td>
  </tr>
  <tr>
    <td><a id="coth"></a><code>COTH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic cotangent of the value as radians. <code>coth</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="degrees"></a><code>DEGREES(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>Converts the given value in radians to degrees. <code>degrees</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="div_null"></a><code>DIV_NULL(numerator, denominator)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Like division, but returns `NULL` when result is Infinite or NaN.</td>
  </tr>
  <tr>
    <td><a id="exp"></a><code>EXP(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>Returns e raised to the power of value (exponential).</td>
  </tr>
  <tr>
    <td><a id="finite_or_null"></a><code>FINITE_OR_NULL(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Returns the argument; returns `NULL` if the argument is `NULL`, `NaN` or `Infinity` (plus or minus)</td>
  </tr>
  <tr>
    <td><a id="floor"></a><code>FLOOR(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Floor function: nearest integer value less than or equal to argument (result is a floating point value)</td>
  </tr>
  <tr>
    <td><a id="haversine_km"></a><code>HAVERSINE_KM(lat1, lon1, lat2, lon2)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The great-circle distance in kilometers between the points (<code>lat1</code>, <code>lon1</code>) and (<code>lat2</code>, <code>lon2</code>). All arguments are in degrees. A value outside the range [-90, 90] for a latitude or [-180, 180] for a longitude wraps around the sphere: for example, the point (100, 0) is the same as the point (80, 180). The function uses the haversine formula on a sphere with a radius of 6371 km, the mean radius of the Earth. <code>haversine_km</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="is_inf"></a><code>IS_INF(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Returns true if the value is infinite.</td>
  </tr>
  <tr>
    <td><a id="is_nan"></a><code>IS_NAN(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Returns true if the value is NaN.</td>
  </tr>
  <tr>
    <td><a id="ln"></a><code>LN(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The natural logarithm of value. Returns `-inf` for 0. Produces a runtime error for negative numbers.</td>
  </tr>
  <tr>
    <td><a id="log"></a><code>LOG(value [, base])</code></td>
    <td><code>DOUBLE</code></td>
    <td>The logarithm of value to base, or base e if it is not present.  Produces a runtime error for negative values of either value or base. Returns `-inf` when value is 0, and 0 when base is 0.</td>
  </tr>
  <tr>
    <td><a id="log10"></a><code>LOG10(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The logarithm base 10 of value. Returns `-inf` for 0. Produces a runtime error for negative numbers.</td>
  </tr>
  <tr>
    <td><a id="pi"></a><code>PI</code></td>
    <td><code>DOUBLE</code></td>
    <td>Returns the approximate value of <code>PI</code> as double. Note that <code>()</code> is not allowed. Example: <code>SELECT PI;</code></td>
  </tr>
  <tr>
    <td><a id="power"></a><code>POWER(BASE, EXPONENT)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The power function, raising <code>BASE</code> to the power <code>EXPONENT</code>.  The exponent can have type `DOUBLE` or `INTEGER`.</td>
  </tr>
  <tr>
    <td><a id="radians"></a><code>RADIANS(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>Converts the given value in degrees to radians. <code>radians</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="round"></a><code>ROUND(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Rounds to the nearest integer; the result has the same type as the input. Ties (values ending in .5) round away from zero.</td>
  </tr>
  <tr>
    <td><a id="round2"></a><code>ROUND(value, digits)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>where <code>digits</code> is an integer value. Round the value to the specified number of <em>decimal</em> digits after the decimal point; the result has the same type as the input.</td>
  </tr>
  <tr>
    <td><a id="sec"></a><code>SEC(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The secant of the value as radians. <code>sec</code> only supports arguments of type double, so all other types are cast to double. Returns a double. For undefined values of <code>sec</code> (like <code>sec(pi / 2)</code>) a fixed arbitrary value may be returned.</td>
  </tr>
  <tr>
    <td><a id="sech"></a><code>SECH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic secant of the value as radians. <code>sech</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="sin"></a><code>SIN(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The sine of value as radians. <code>sin</code> only supports argument of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="sinh"></a><code>SINH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic sine of the value as radians. <code>sinh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="sqrt"></a><code>SQRT(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>Square root of value. Produces NaN for a negative value.</td>
  </tr>
  <tr>
    <td><a id="tan"></a><code>TAN(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The tangent of the value as radians. <code>tan</code> only supports arguments of type double, so all other types are cast to double. Returns a double. For undefined values of <code>tan</code> (like <code>tan(pi / 2)</code>) a fixed arbitrary value may be returned.</td>
  </tr>
  <tr>
    <td><a id="tanh"></a><code>TANH(value)</code></td>
    <td><code>DOUBLE</code></td>
    <td>The hyperbolic tangent of the value as radians. <code>tanh</code> only supports arguments of type double, so all other types are cast to double. Returns a double.</td>
  </tr>
  <tr>
    <td><a id="trunc"></a><code>TRUNC(value, digits)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Same as <code>TRUNCATE</code>.</td>
  </tr>
  <tr>
    <td><a id="truncate"></a><code>TRUNCATE(value)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>Returns the integer portion of the number. This is true truncation, no rounding is performed.</td>
  </tr>
  <tr>
    <td><a id="truncate2"></a><code>TRUNCATE(value, digits)</code></td>
    <td><code>REAL</code>, <code>DOUBLE</code></td>
    <td>where <code>digits</code> is an integer value. Truncates the value to the specified number of <em>decimal</em> digits after the decimal point.</td>
  </tr>
</table>
