# Date- and Time-Related Operations

## Time units

The following are legal time units:

| Time unit         | Meaning                                                                                                                                                                                                                                                                                                    |
|-------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| <a id="millennium"></a>`MILLENNIUM`      | A thousand years                                                                                                                                                                                                                                                                                           |
| <a id="century"></a>`CENTURY`         | A hundred years; when extracted, the century number, e.g., 20 for the year 2000 and 21 for the year 2001                                                                                                                                                                                                   |
| <a id="decade"></a>`DECADE`          | Ten years; when extracted, the year divided by 10, e.g., 199 for the year 1994                                                                                                                                                                                                                             |
| <a id="year"></a>`YEAR`            | One year; can be positive or negative                                                                                                                                                                                                                                                                      |
| <a id="quarter"></a>`QUARTER`         | 1/4 of a year; a number between 1 and 4                                                                                                                                                                                                                                                                    |
| <a id="month"></a>`MONTH`           | One month; a number between 1 and 12                                                                                                                                                                                                                                                                       |
| <a id="week"></a>`WEEK`            | Seven days. The definition of "week" follows ISO 8601: the year's first week is the week containing the first Thursday of the year; equivalently, the week containing the 4th of January, which is also the week that begins between the 29th of December and the 4th of January. The week number is thus a value between 1 and 53. |
| <a id="doy"></a>`DOY`             | Day of year, a number between 1 and 366                                                                                                                                                                                                                                                                    |
| <a id="dow"></a>`DOW`             | Day of week, with Sunday being 1 and Saturday being 7                                                                                                                                                                                                                                                      |
| <a id="isodow"></a>`ISODOW`          | ISO day of the week, with Monday 1 and Sunday 7                                                                                                                                                                                                                                                            |
| <a id="day"></a>`DAY`             | A day within a month, a number between 1 and 31                                                                                                                                                                                                                                                            |
| <a id="hour"></a>`HOUR`            | An hour within a day, a number between 0 and 23                                                                                                                                                                                                                                                            |
| <a id="minute"></a>`MINUTE`          | A minute within an hour, a number between 0 and 59                                                                                                                                                                                                                                                         |
| <a id="second"></a>`SECOND`          | A second within a minute, a number between 0 and 59                                                                                                                                                                                                                                                        |
| <a id="millisecond"></a>`MILLISECOND`     | A millisecond within a *minute*, including the number of seconds multiplied by 1000, a number between 0 and 59,999                                                                                                                                                                                         |
| <a id="microsecond"></a>`MICROSECOND`     | A microsecond within a *minute*, including the number of seconds multiplied by 1,000,000, a number between 0 and 59,999,999                                                                                                                                                                                |
| <a id="nanosecond"></a>`NANOSECOND`       | A nanosecond within a *minute*, including the number of seconds multiplied by 1,000,000,000, a number between 0 and 59,999,999,999                                                                                                                                                                         |
| <a id="epoch"></a>`EPOCH`           | Number of seconds from Unix epoch, i.e., 1970/01/01.                                                                                                                                                                                                                                                       |
| <a id="sql_tsi_year"></a>`SQL_TSI_YEAR`    | Same as `YEAR`                                                                                                                                                                                                                                                                                             |
| <a id="sql_tsi_quarter"></a>`SQL_TSI_QUARTER` | Same as `QUARTER`                                                                                                                                                                                                                                                                                          |
| <a id="sql_tsi_month"></a>`SQL_TSI_MONTH`   | Same as `MONTH`                                                                                                                                                                                                                                                                                            |
| <a id="sql_tsi_week"></a>`SQL_TSI_WEEK`    | Same as `WEEK`                                                                                                                                                                                                                                                                                             |
| <a id="sql_tsi_hour"></a>`SQL_TSI_HOUR`    | Same as `HOUR`                                                                                                                                                                                                                                                                                             |
| <a id="sql_tsi_day"></a>`SQL_TSI_DAY`     | Same as `DAY`                                                                                                                                                                                                                                                                                              |
| <a id="sql_tsi_minute"></a>`SQL_TSI_MINUTE`  | Same as `MINUTE`                                                                                                                                                                                                                                                                                           |
| <a id="sql_tsi_second"></a>`SQL_TSI_SECOND`  | Same as `SECOND`                                                                                                                                                                                                                                                                                           |

## Dates

The date type represents a Gregorian calendar date, independent of
time zone.  This extends to dates before the Gregorian calendar was
introduced, effectively meaning that the dates use a <a href="https://en.wikipedia.org/wiki/Proleptic_Gregorian_calendar">Proleptic calendar</a>.

The legal dates are `0001-01-01` to `9999-12-31`.  A computation whose
result is outside this range stops the pipeline with an error.  An input
value outside this range is a parse error.

### Date literals

`DATE` literals have the form `DATE 'YYYY-MM-DD'`.  Trailing spaces
are not allowed.

Date literals can only represent 4-digit year positive values.
Values BC or values greater than 10,000 years are not supported.

### Date operations

The following operations are available on dates:

| Function | Arguments | Result | Description                                                                                                           | Example |
|----------|-----------|--------|-----------------------------------------------------------------------------------------------------------------------|---------|
| <a id="date_ceil"></a>`CEIL(date TO *unit*)` | `*unit*` is a time unit | `DATE` | Round date up to the specified unit                                                                                   | `CEIL('2020-01-10' TO MONTH)` => `2020-02-01` |
| <a id="date_trunc"></a> `DATE_TRUNC(date, *unit*)` | `*unit*` is a time unit, as described above, between `MILLENNIUM` and `DAY` | `DATE` | Rounds down the date to the specified time unit.                                                                      | `DATE_TRUNC('2020-01-10', MONTH)` => `2020-01-01`. |
| <a id="date_extract"></a>`EXTRACT(*unit* FROM date)` | `*unit*` is a time unit, as described above | `BIGINT` | Extracts the specified time unit from the date.  `DATE_PART` is a synonym for `EXTRACT`.                              | `EXTRACT(DECADE FROM DATE '1994-12-25')` => `199` |
| <a id="date_floor"></a>`FLOOR(date TO *unit*)` | `*unit*` is a time unit | `DATE` | Round date down to the specified unit                                                                                 | `FLOOR('2020-01-10' TO MONTH)` => `2020-01-01` |
| <a id="make_date"></a>`MAKE_DATE(year, month, day)` | Three integer arguments | `DATE` | Creates a `DATE` from a year, month, and day; returns `NULL` if the result is not a valid date. | `MAKE_DATE(2020, 2, 1)` => `2020-02-01` |
| <a id="date_timestampdiff"></a>`TIMESTAMPDIFF(*unit*, left, right)` | *unit*, `DATE`, `DATE` | `INTEGER` | Computes the difference (right - left) between two dates values and expresses the result in the specified time units. | `TIMESTAMPDIFF(HOUR, '2020-01-01', '2020-01-02')` => `24` |

The following abbreviations can be used as well:

| Abbreviation | Same as | Notes |
|--------------|---------|-------|
| <a id="date_year"></a>`YEAR(date)` | `EXTRACT(YEAR FROM date)` | |
| <a id="date_month"></a>`MONTH(date)` | `EXTRACT(MONTH FROM date)` | |
| <a id="date_dayofmonth"></a>`DAYOFMONTH(date)` | `EXTRACT(DAY FROM date)` | |
| <a id="date_dayofweek"></a>`DAYOFWEEK(date)` | `EXTRACT(DOW FROM date)` | |
| <a id="date_hour"></a>`HOUR(date)` | `EXTRACT(HOUR FROM date)` | For dates it always returns 0, since dates have no time component. |
| <a id="date_minute"></a>`MINUTE(date)` | `EXTRACT(MINUTE FROM date)` | For dates it always returns 0, since dates have no time component. |
| <a id="date_second"></a>`SECOND(date)` | `EXTRACT(SECOND FROM date)` | For dates it always returns 0, since dates have no time component. |

Values of type `DATE` can be compared using `=`, `<>`, `!=`, `<`, `>`,
`<=`, `>=`, `<=>`, `BETWEEN`; the result is a Boolean.

## Times

A time represents the time of day, a value between 0 and 24 hours
(excluding the latter).  An input value outside this range is a parse
error.  Time values are stored to a precision of
nanoseconds -- 9 subsecond digits.  Leap seconds are not supported:
when a string is converted to a `TIME`, by a cast, by `PARSE_TIME`, or
when reading input data, a time with 60 seconds is read as the last
nanosecond before the next minute.  For example, `'12:30:60'` is
`12:30:59.999999999`.
The specified scale for the `TIME` data type is ignored, and it is
always assumed to be `TIME(9)`.

### Time literals

`TIME` literals have the form `TIME 'HH:MM:SS.FFF'`, where the
fractional part is optional, and can have between 0 and 9 digits.  An
example is: '23:59:59.132'.  The hours must be between 0 and 23, the
minutes between 0 and 59, and the seconds between 0 and 59.  Exactly
two digits must be used for hours, minutes, and seconds.  Spaces are
not allowed between quotes.

### Time operations

| Function | Arguments | Result | Description | Example |
|----------|-----------|--------|-------------|---------|
|<a id="time_ceil"></a> `CEIL(time TO *unit*)` | `*unit*` is a time unit between `HOUR` and `MICROSECOND` | `TIME` | It rounds a time upward to the start of the next unit boundary unless the value is already exactly on that boundary. | `CEIL('17:01:00' TO HOUR)` => `18:00:00` |
|<a id="time_floor"></a>`FLOOR(time TO *unit*)` | `*unit*` is a time unit between `HOUR` and `MICROSECOND` | `TIME` | It rounds a time downward to the start of the specified unit boundary unless the value is already exactly on that boundary. | `FLOOR('17:23:59' TO MINUTE)` => `17:23:00` |
|<a id="time_extract"></a>`EXTRACT(*unit* FROM time)` | `*unit*` is a time unit from `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND` | `BIGINT` | Extracts the specified part | `EXTRACT(HOUR FROM '17:23:59')` => `17` |
| <a id="make_time"></a>`MAKE_TIME(hour, minute, second)` | Any numeric type; last argument can be fractional | `TIME` | Creates a `TIME` from a hour, minute, second; returns `NULL` if the `TIME` is invalid. | `MAKE_TIME(20, 1, 1)` => `20:01:01` |
|<a id="time_trunc"></a>`TIME_TRUNC(time, *unit*)` | `*unit*` is a time unit, as described above, between `HOUR` and `SECOND` | `TIME` |  Rounds down the time to the specified time unit | `TIME_TRUNC('12:34:56.78', MINUTE)` => `12:34:00` |
|<a id="timestamp_timestampdiff"></a>`TIMESTAMPDIFF(*unit*, left, right)` | *unit* is a time unit of a `WEEK` or shorter | `INT` | Computes the difference (right - left) between two time values and expresses the result in the specified time units. | |

 The following abbreviations can be used as well:

| Abbreviation | Same as |
|--------------|---------|
|<a id="time_hour"></a>`HOUR(time)` | `EXTRACT(HOUR FROM time)` |
|<a id="time_minute"></a>`MINUTE(time)` | `EXTRACT(MINUTE FROM time)` |
|<a id="time_second"></a>`SECOND(time)` | `EXTRACT(SECOND FROM time)` |

Values of type `TIME` can be compared using `=`, `<>`, `!=`, `<`, `>`,
`<=`, `>=`, `<=>`, `BETWEEN`; the result is a Boolean.

## Timestamps with time zone

The `TIMESTAMP WITH TIME ZONE` data type represents values composed of
a `DATE` (as described above) and a `TIME` at a specific time zone.
The runtime representation normalizes the timestamp to be in the UTC
timezone and discards the timezone.  Thus, there are no operations
that can retrieve the timezone at runtime.

`TIMESTAMP`s `WITH TIME ZONE` are represented with a precision of
microseconds (6 digits for fractions of second).  The specified scale
for the `TIMESTAMP WITH TIME ZONE` data type is ignored, and it is
always assumed to be `TIMESTAMP WITH TIME ZONE(6)`.

### Timestamp literals with time zone

`TIMESTAMP WITH TIME ZONE` literals have the form `TIMESTAMP WITH TIME
ZONE 'YYYY-MM-DD HH:MM:SS.FFFFFF zone'`, where the fractional part is
optional.  The "zone" must be a legal IANA time zone or a legal fixed
offset like +05:00.  Trailing spaces are not allowed.

Timestamp literals can only represent 4-digit year positive values.
Values BC or values greater than 10,000 years are not supported.

## Timestamps

The `TIMESTAMP` data type represents values composed of a `DATE` (as
described above) and a `TIME`.  `TIMESTAMP`s are represented with a
precision of microseconds (6 digits for fractions of second).  The
specified scale for the `TIMESTAMP` data type is ignored, and it is
always assumed to be `TIMESTAMP(6)`.

The legal timestamps are `0001-01-01 00:00:00` to `9999-12-31
23:59:59.999999` (in UTC for `TIMESTAMP WITH TIME ZONE`).  Values
outside this range behave as for [dates](#dates).  Leap seconds are
handled as for [times](#times), to microsecond precision: for example,
`'2024-12-31 23:59:60'` is `2024-12-31 23:59:59.999999`.

### Timestamp literals

`TIMESTAMP` literals have the form `TIMESTAMP 'YYYY-MM-DD
HH:MM:SS.FFFFFF'`, where the fractional part is optional.  Trailing
spaces are not allowed.

Timestamp literals can only represent 4-digit year positive values.
Values BC or values greater than 10,000 years are not supported.

### Operations on timestamps and timestamps with time zones

In general any operation that is available on a `TIMESTAMP` value can
also be applied on a `TIMESTAMP WITH TIME ZONE` value.

A cast from a numeric value to a `TIMESTAMP` interprets the numeric
value as a number of milliseconds since the Unix epoch; a fraction of a
millisecond is rounded to the nearest microsecond.  Conversely, a cast
from a `TIMESTAMP` to a numeric value retrieves the number of
milliseconds since the Unix epoch from the timestamp; a cast to an
integer or floating point type rounds down to whole milliseconds.

<table>
  <tr>
    <th>Operation</th>
    <th>Arguments</th>
    <th>Result</th>
    <th>Description</th>
    <th>Examples</th>
  </tr>
  <tr>
    <td><a id="timestamp_ceil"></a><code>CEIL</code>(timestamp TO <em>unit</em>)</td>
    <td><em>unit</em> is a time unit</td>
    <td><code>TIMESTAMP</code></td>
    <td>Rounds a timestamp upward to the start of the next unit boundary unless the value is already exactly on that boundary.</td>
    <td><code>CEIL('2024-05-04 17:23:01' TO MINUTE)</code> => <code>2024-05-04 17:24:00</code></td>
  </tr>
  <tr>
    <td><a id="convert_timezone"></a><code>CONVERT_TIMEZONE</code>(tz1, tz2, timestamp).</td>
    <td></td>
    <td><code>TIMESTAMP</code></td>
    <td>Converts the value of a timestamp from timezone tz1 to timezone tz2. The timezones are specified as <code>CHAR</code> values.  If the conversion fails, or if a timezone cannot be parsed as as IANA timezone or as a fixed offset timezone (e.g, <code>+08:00</code>), the result is <code>NULL</code>. For a <code>TIMESTAMP WITH TIME ZONE</code> value the function converts its value in the UTC time zone, so tz1 should be <code>'UTC'</code>.</td>
    <td><code>CONVERT_TIMEZONE('America/New_York', 'America/Los_Angeles', TIMESTAMP '2008-03-05 12:25:29')</code> => <code>2008-03-05 09:25:29</code></td>
  </tr>
  <tr>
    <td><a id="timestamp_extract"></a><code>EXTRACT</code>(<em>unit</em> FROM timestamp)</td>
    <td><em>unit</em> is a time unit, as described above</td>
    <td><code>BIGINT</code></td>
    <td>Extract the specified unit from timestamp</td>
    <td><code>EXTRACT(HOUR FROM '2024-05-04 17:23:59')</code> => <code>17</code></td>
  </tr>
  <tr>
    <td><a id="timestamp_floor"></a><code>FLOOR</code>(timestamp TO <em>unit</em>)</td>
    <td><em>unit</em> is a time unit</td>
    <td><code>TIMESTAMP</code></td>
    <td>Rounds a timestamp downward to the start of the specified unit boundary unless the value is already exactly on that boundary.</td>
    <td><code>FLOOR('2024-05-04 17:23:59' TO MONTH)</code> => <code>2024-05-01 00:00:00</code></td>
  </tr>
  <tr>
    <td><a id="make_timestamp"></a><code>MAKE_TIMESTAMP</code>(year, month, day, hour, minute, second)</td>
    <td>Five integers and any numeric type for seconds.</td>
    <td><code>TIMESTAMP</code></td>
    <td>Creates a <code>TIMESTAMP</code> from parts; returns <code>NULL</code> if the result is not a valid timestamp.</td>
    <td><code>MAKE_TIMESTAMP(2020, 1, 1, 10, 0, 0.5)</code> => <code>2020-01-01 10:00:00.5</code></td>
  </tr>
  <tr>
    <td><a id="timestamp_trunc"></a><code>TIMESTAMP_TRUNC</code>(timestamp, <em>unit</em>)</td>
    <td><em>unit</em> is a time unit, as described above, between <code>MILLENNIUM</code> and <code>SECOND</code></td>
    <td><code>TIMESTAMP</code></td>
    <td>Rounds down the timestamp to the specified time unit</td>
    <td><code>TIMESTAMP_TRUNC('2020-01-10 10:00:00', MONTH)</code> => <code>2020-01-01 00:00:00</code></td>
  </tr>
  <tr>
    <td><a id="timestampadd"></a><code>TIMESTAMPADD</code>(<em>unit</em>, integer, timestamp)</td>
    <td></td>
    <td>Adding anything to a <code>TIMESTAMP</code> value produces <code>TIMESTAMP</code> result; Adding an interval of hours, minutes, or seconds to a <code>DATE</code> produces a <code>TIMESTAMP</code> result; Adding an interval of days, months, or longer to a <code>DATE</code> produces a <code>DATE</code> result; Adding an interval of hours, minutes, or seconds to a <code>TIME</code> produces a <code>TIME</code> result. </td>
     <td>Adds an interval in the specified unit to a timestamp or date/time literal. The added value can be negative.</td>
     <td></td>
   </tr>
  <tr>
    <td><a id="timestamp_timestampdiff"></a><code>TIMESTAMPDIFF</code>(<em>unit</em>, left, right)</td>
    <td><em>unit</em> is a time unit, as described above</td>
    <td><code>INTEGER</code></td>
    <td>Computes the difference (right - left) between two timestamps and expresses the result in the specified time units.  One month is considered elapsed when the calendar
month has increased and the calendar day and time is greater than or equal to the start. Weeks, quarters, and years follow from that.</td>
    <td></td>
  </tr>
</table>

The following abbreviations can be used as well:

| Abbreviation | Same as |
|--------------|---------|
|<a id="timestamp_year"></a>`YEAR(timestamp)` | `EXTRACT(YEAR FROM timestamp)` |
|<a id="timestamp_month"></a>`MONTH(timestamp)` | `EXTRACT(MONTH FROM timestamp)` |
|<a id="timestamp_dayofmonth"></a>`DAYOFMONTH(timestamp)` | `EXTRACT(DAY FROM timestamp)` |
|<a id="timestamp_dayofweek"></a>`DAYOFWEEK(timestamp)` | `EXTRACT(DOW FROM timestamp)` |
|<a id="timestamp_hour"></a>`HOUR(timestamp)` | `EXTRACT(HOUR FROM timestamp)` |
|<a id="timestamp_minute"></a>`MINUTE(timestamp)` | `EXTRACT(MINUTE FROM timestamp)` |
|<a id="timestamp_second"></a>`SECOND(timestamp)` | `EXTRACT(SECOND FROM timestamp)` |

`DATEDIFF(`*unit*`, left, right)` computes the same result as
`TIMESTAMPDIFF` for two `DATE` values, for units of an `HOUR` or longer.
For units of a `DAY` or longer the arguments can also be `TIMESTAMP`
values, which are converted to `DATE`, so their time is ignored.

Values of type `TIMESTAMP` can be compared using `=`, `<>`, `!=`, `<`,
`>`, `<=`, `>=`, `<=>`, `BETWEEN`; the result is a Boolean.

To create a timestamp using the Unix EPOCH in seconds as a base, you
can use the `TIMESTAMPADD` function.  The following code creates a
CREATE_TIMESTAMP function which creates a `TIMESTAMP` given a number of
seconds:

```sql
CREATE FUNCTION create_timestamp(SECONDS BIGINT) RETURNS TIMESTAMP AS
TIMESTAMPADD(SECOND, SECONDS, DATE '1970-01-01');
```

## Time intervals

### The interval types

Note that currently one cannot specify a type of `INTERVAL` for a
table column.  Interval types can be generated by queries though, so
they can appear in the computed views.

There are two kinds of intervals: short (from `DAY` to `SECOND`), and
long (`YEAR` to `MONTH`).  Short intervals are represented with a
precision of microseconds.  Long intervals are represented with a
precision of an integer number of months.  A short interval can be at
most about 106 million days (about 292,000 years), positive or
negative.  A long interval can be at most about 179 million years,
positive or negative.

As the SQL standard specifies, an interval value holds whole numbers
in every field except `SECOND`: an `INTERVAL YEAR` holds a whole number of years, and an `INTERVAL DAY
TO HOUR` holds whole days and hours.  An operation that produces an
interval truncates the value toward zero to the last field of the
result type:

- a cast between interval types: `CAST(INTERVAL '19' MONTH AS INTERVAL
  YEAR)` is `INTERVAL '1' YEAR`, and `CAST(INTERVAL '-25' HOUR AS
  INTERVAL DAY)` is `INTERVAL '-1' DAY`;
- the product or the quotient of an interval and a number, which has
  the type of the interval: `INTERVAL '1' YEAR * 1.5` is `INTERVAL '1'
  YEAR`, and `INTERVAL '1' DAY / 2` is `INTERVAL '0' DAY`;
- the difference of two dates, times or timestamps, which has the type
  of its qualifier, and counts the boundaries of its last field between
  the two values: `(DATE '2021-01-01' - DATE '2020-12-31') YEAR` is
  `INTERVAL '1' YEAR`, and `(TIMESTAMP '2020-01-02 01:00:00' - TIMESTAMP
  '2020-01-01 23:00:00') DAY` is `INTERVAL '1' DAY`.  `TIMESTAMPDIFF`
  counts the elapsed units instead: `TIMESTAMPDIFF(YEAR, DATE
  '2020-12-31', DATE '2021-01-01')` is 0;
- a cast of a number: `CAST(-1.5 AS INTERVAL DAY)` is `INTERVAL '-1'
  DAY`.

Seconds can have fractions, with the standard's default precision of
microseconds: `INTERVAL '1' SECOND * 1.5` is `INTERVAL '1.5' SECOND`.

### Interval literals

Interval literals (constant values) can be written using the following
verbose syntax:

```
INTERVAL 'string' timeUnit [ TO timeUnit]
```

`timeUnit` is one of `second`, `minute`, `hour`, `day`, `month`,
`year`, or plurals of these units.  Only the following combinations
are supported:

| Type                        | Example literal                            |
|-----------------------------|--------------------------------------------|
| `INTERVAL YEAR`             | `INTERVAL '20' YEAR`                       |
| `INTERVAL YEAR TO MONTH`    | `INTERVAL '20-07' YEAR TO MONTH`           |
| `INTERVAL MONTH`            | `INTERVAL '10' MONTH`                      |
| `INTERVAL DAY`              | `INTERVAL '10' DAY`                        |
| `INTERVAL DAY TO HOUR`      | `INTERVAL '10 10' DAY TO HOUR`             |
| `INTERVAL DAY TO MINUTE`    | `INTERVAL '10 10:30' DAY TO MINUTE`        |
| `INTERVAL DAY TO SECOND`    | `INTERVAL '10 10:30:40.999' DAY TO SECOND` |
| `INTERVAL HOUR`             | `INTERVAL '12' HOUR`                       |
| `INTERVAL HOUR TO MINUTE`   | `INTERVAL '12:10' HOUR TO MINUTE`          |
| `INTERVAL HOUR TO SECOND`   | `INTERVAL '12:10:59' HOUR TO SECOND`       |
| `INTERVAL MINUTE`           | `INTERVAL '10' MINUTE`                     |
| `INTERVAL MINUTE TO SECOND` | `INTERVAL '80:01.001' MINUTE TO SECOND`    |
| `INTERVAL SECOND`           | `INTERVAL '80.001' SECOND`                 |

A leading negative sign applies to all fields; for example the
negative sign in the interval literal `INTERVAL '-1 2:03:04' DAYS TO
SECONDS` applies to both the days and hour/minute/second parts.

To specify an interval value with more than 2 digits you must specify
an increased precision for the corresponding type, e.g.:
`INTERVAL '100' HOUR(3)`

`EXTRACT(unit FROM interval)` extracts the specified value from an `INTERVAL`.
Short intervals support EXTRACT of values between DAYS and MILLISECONDS.
Long intervals support EXTRACT of values between MILLENNIUM and MONTHS.

## Other date/time/timestamp/time interval operations

The following arithmetic operations are supported:

| Operation                         | Result Type        | Explanation                                                      |
|-----------------------------------|--------------------|------------------------------------------------------------------|
| _date_ `+` _interval_             | `DATE`             | Add an interval to a date                                        |
| (_date_ `-` _date_) UNIT          | `INTERVAL`         | Compute the difference between two dates as a short interval. E.g. `(d1 - d2) SECONDS` |
| (_date_ `-` _date_) UNIT          | `INTERVAL`         | Compute the difference between two dates as a long interval. E.g. `(d1 - d2) MONTHS`   |
| (_time_ `-` _time_) UNIT          | `INTERVAL`         | Compute the difference between two times as a short interval. E.g. `(t1 - t2) HOURS`    |
| _interval_ `+` _interval_         | `INTERVAL`         | Add two intervals; both must have the same type                  |
| _timestamp_ `+` _interval_        | `TIMESTAMP`        | Add an interval to a timestamp                                   |
| _time_ `+` _interval_             | `TIME`             | Add an interval to a time. Performs wrapping addition.           |
| `-` _interval_                    | `INTERVAL`         | Negate an interval                                               |
| _date_ `-` _interval_             | `DATE`             | Subtract an interval from a date                                 |
| _time_ `-` _interval_             | `TIME`             | Subtract an interval from a time. Performs wrapping subtraction. |
| _timestamp_ `-` _interval_        | `TIMESTAMP`        | Subtract an interval from a timestamp                            |
| (_timestamp_ `-` _timestamp_) UNIT | `INTERVAL`        | Compute the difference between two timestamps as a short interval. E.g. `(ts1 - ts2) HOURS TO MINUTES` |
| (_timestamp_ `-` _timestamp_) UNIT | `INTERVAL`        | Compute the difference between two timestamps as a long interval. E.g. `(ts1 - ts2) YEARS TO MONTHS`   |
| _interval_ `-` _interval_         | `INTERVAL`         | Subtract two intervals                                           |
| _interval_ `*` _double_           | `INTERVAL`         | Multiply an interval by a scalar                                 |
| _interval_ `/` _double_           | `INTERVAL`         | Divide an interval by a scalar                                   |

An interval computation whose result is too large for the interval
type stops the pipeline with an error.  This includes multiplication
by a `NaN` or infinite `DOUBLE`.

Arithmetic involving a `TIME` value always produces a (positive)
`TIME` value, between `00:00:00` (inclusive) and `24:00:00`
(exclusive).  One can think of the computation as being performed in
nanoseconds, and then performing a modulo operation with the number of
nanoseconds in a day.  For this reason, adding or subtracting a long
interval from a `TIME` value is supported, but always leaves the
`TIME` value unchanged (since long intervals always consist of a whole
number of days).

Arithmetic between a `DATE` and an `INTERVAL` first converts the
interval to a whole number days (rounding down) and then performs the
computation on whole days.

<a id="date_sub"></a> `DATE_SUB` is a synonym for `DATE` - `INTERVAL`.
<a id="date_add"></a> `DATE_ADD` is a synonym for `DATE` + `INTERVAL`.
<a id="abs"></a>`ABS`(interval) computes the absolute value of an
interval.

## Period predicate DATE/TIME/TIMESTAMP operators

A time period is defined as a pair: `(Start, End)`, where `Start` and `End` are expressions that evaluate to `DATE`, `TIME`, or `TIMESTAMP` values. They can either be DATETIME literals, columns, or expressions that return a DATETIME value.

The `END` value can also be an `INTERVAL`, in which case the time period is defined as `(Start, Interval)`. The `INTERVAL` must be type-compatible with the `Start` value. Both positive and negative intervals are supported.

**Examples:**
- Literal value:`(DATE '2020-06-21', DATE '2020-06-22')`
- Literal value with interval: `(DATE '2020-06-21', INTERVAL '1' DAY)`

The `Start` and `End` values may be provided in any order. If `Start` > `End`, the period is interpreted as `(End, Start)`. This ensures if `END` is the smaller `TIME/DATE/TIMESTAMP`, or an `INTERVAL` with a negative duration, it is treated as the beginning of the range.

We support the following time period predicate operators:

| Operation                | Semantics                           | Example                                                                                                     |
| ------------------------ | ----------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| <a id="contains"></a>(start1, end1) `CONTAINS` (value)   | start1 &le; value AND value &le; end1   | `(DATE '2020-06-24', DATE '2020-06-22') CONTAINS DATE '2020-06-21'` => `FALSE`                              |
| (start1, end1) `CONTAINS` (start2, end2)               | start1 &le; start2 AND end1 &ge; end2   | `(DATE '2020-06-21', DATE '2020-06-25') CONTAINS (DATE '2020-06-22', DATE '2020-06-23')` => `TRUE`          |
| <a id="overlaps"></a> (start1, end1) `OVERLAPS` (start2, end2) | start1 &le; end2 AND end1 &ge; start2 | `(DATE '2020-06-21', DATE '2020-06-23') OVERLAPS (DATE '2020-06-22', DATE '2020-06-24')` => TRUE          |
| <a id="equals"></a>  (start1, end1) `EQUALS` (start2, end2)    | start1 = start2 AND end1 = end2   | `(DATE '2020-06-21', DATE '2020-06-23') EQUALS (DATE '2020-06-21', DATE '2020-06-23')` => TRUE            |
| <a id="precedes"></a> (start1, end1) `PRECEDES` (start2, end2) | end1 &le; start2                    | `(DATE '2020-06-21', DATE '2020-06-22') PRECEDES (DATE '2020-06-24', DATE '2020-06-25')` => TRUE          |
| <a id="immediately-precedes"></a> (start1, end1) `IMMEDIATELY PRECEDES` (start2, end2) | end1 = start2 | `(DATE '2020-06-21', DATE '2020-06-22') IMMEDIATELY PRECEDES (DATE '2020-06-22', DATE '2020-06-23')` => TRUE |
| <a id="succeeds"></a> (start1, end1) `SUCCEEDS` (start2, end2)  | start1 &ge; end2                    | `(DATE '2020-06-24', DATE '2020-06-25') SUCCEEDS (DATE '2020-06-21', DATE '2020-06-22')` => TRUE          |
| <a id="immediately-succeeds"></a> (start1, end1) `IMMEDIATELY SUCCEEDS` (start2, end2) | start1 = end2 | `(DATE '2020-06-24', DATE '2020-06-25') IMMEDIATELY SUCCEEDS (DATE '2020-06-23', DATE '2020-06-24')` => TRUE |

## Timezones

`DATE`, `TIME` and `TIMESTAMP` have no time zone.

## `NOW`

The `NOW()` function returns the current date and time as a
`TIMESTAMP` value.  More precisely, it returns the date and time
when the current **step** of the pipeline was triggered.  A step
is triggered when the pipeline receives one or more new inputs or after a
user-configurable period of time if no new inputs arrive.
When executing a step, the pipeline incrementally updates all its views.
In particular, views that depend on the value of `NOW()` are updated
using the new current time.  The value of `NOW()` remains constant
within a step.  The value returned by the `NOW()` function
is a `TIMESTAMP WITHOUT TIMEZONE` returning the current time in the UTC
timezone, and thus is guaranteed to always be increasing.

By default, in the absence of new inputs, a step is triggered every
second.  This behavior is controlled by the
`clock_resolution` pipeline configuration setting.

### Clock timezone offset

To make `NOW()` return local time in a fixed timezone instead of UTC,
set the `clock_timezone_offset` pipeline configuration setting to an
ISO-8601 UTC offset, for example:

```json
{
  "clock_timezone_offset": "+05:30"
}
```

The pipeline adds the offset to every value that `NOW()` returns.  The
offset is constant: it does not track daylight-saving-time changes of
any geographic timezone.  The `NOW()` clock is required to always be monotone.

The offset becomes part of the pipeline's checkpointed state, so it
cannot be changed once the pipeline has run: editing
`clock_timezone_offset` is rejected while the pipeline's storage is in
use, and a pipeline that resumes from a checkpoint keeps the offset it
was first started with.  To change the offset, clear the pipeline's
storage and start from scratch.

| Operation     | Description         | Example                        |
|---------------|---------------------|--------------------------------|
| `NOW`         | Returns a timestamp | `NOW()` => 2024-07-10 00:00:00 |

:::warning

Programs that use `NOW()` can be very inefficient.  For example, a
program such as `SELECT T.x + NOW() FROM T` has to scan the
entire table T at every step.  Use this function judiciously.

:::

Note however that a specific class of `WHERE` and `HAVING` expressions
that use `NOW()` can be implemented very efficiently.  These are the
so-called "temporal filters".  Here is an example:

```sql
SELECT * FROM t WHERE t.ts >= NOW() - INTERVAL 1 DAYS;
```

In general, a temporal filter will involve inequality or equality
comparisons between an expression and a monotone function of the NOW
result.  A conjunction of such terms is also accepted if all terms
involve the same expression (e.g.: `T.ts >= NOW() - INTERVAL 1 DAYS
AND T.ts <= NOW() + INTERVAL 1 DAYS`).

Such conditions are also recognized when they guard the argument of an
aggregate, either in a `CASE` expression or in a `FILTER` clause.  Both
of the following views count the rows from the last day, and both are
implemented with a temporal filter:

```sql
SELECT COUNT(CASE WHEN t.ts >= NOW() - INTERVAL 1 DAYS THEN 1 END) FROM t;
SELECT COUNT(*) FILTER (WHERE t.ts >= NOW() - INTERVAL 1 DAYS) FROM t;
```

## Date parsing and formatting

We support the following functions for formatting and parsing date-like values:

| Operation                                       | Arguments                | Result    | Example                              |
|-------------------------------------------------|--------------------------|-----------|--------------------------------------|
| <a id="format_date"></a>     `FORMAT_DATE`      | string_format, date      | string    | `FORMAT_DATE('%Y-%m', DATE '2020-10-10')` => `2020-10` |
| <a id="format_timestamp"></a>`FORMAT_TIMESTAMP` | string_format, timestamp | string    | `FORMAT_TIMESTAMP('%Y-%m %H,%M,%S', TIMESTAMP '2020-10-10 10:00:00')` => `2020-10 10,00,00` |
| <a id="format_time"></a>     `FORMAT_TIME`      | string_format, time      | string    | `FORMAT_TIME('%H-%M-%S', TIME '10:00:00')` => `10-00-00` |
| <a id="parse_date"></a>      `PARSE_DATE`       | string_format, string    | DATE      | `PARSE_DATE(' %Y-%m-%d', '   2020-10-01')` => `2020-10-01` |
| <a id="parse_time"></a>      `PARSE_TIME`       | string_format, string    | TIME      | `PARSE_TIME('%H:%M', '10:10')` => `10:10:00` |
| <a id="parse_timestamp"></a> `PARSE_TIMESTAMP`  | string_format, string    | TIMESTAMP | `PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', '2020-10-01 00:00:00')` => `2020-10-01 00:00:00` |

`FORMAT_TIMESTAMP` writes a `TIMESTAMP WITH TIME ZONE` value in the UTC time zone.

If the string cannot be parsed according to the specified format:

- a runtime error is produced if the format is incorrect for producing
  a value of the required type
- the result is `NULL` if string cannot be parsed according to the format

For the parsing functions the format string must have enough elements
to obtain all elements required for building the result.  For example,
`PARSE_TIME('%I:%M:%S', '10:00:00')` will produce a runtime error,
since the `%I` element does not have enough information to infer
whether the hour is AM or PM (an extra `%p` element is needed).

The format string recognizes the following format specifiers; this
definition follows the Rust `strftime` spec:
https://docs.rs/chrono/latest/chrono/format/strftime/index.html

## Date Specifiers

|Spec. | Example | Description |
|------|---------|-------------|
| %Y   |2001     |The full proleptic Gregorian year, zero-padded to 4 digits. Legal years are 1 to 9999. |
| %C   |20       |The proleptic Gregorian year divided by 100, zero-padded to 2 digits. |
| %y   |01       |The proleptic Gregorian year modulo 100, zero-padded to 2 digits. |
| %m   |07       |Month number (01–12), zero-padded to 2 digits. |
| %b   |Jul      |Abbreviated month name. Always 3 letters. |
| %B   |July     |Full month name. Also accepts corresponding abbreviation in parsing. |
| %h   |Jul      |Same as %b. |
| %d   |08       |Day number (01–31), zero-padded to 2 digits. |
| %e   | 8       |Same as %d but space-padded. Same as %_d. |
| %a   |Sun      |Abbreviated weekday name. Always 3 letters. |
| %A   |Sunday   |Full weekday name. Also accepts corresponding abbreviation in parsing. |
| %w   |0        |Sunday = 0, Monday = 1, …, Saturday = 6. |
| %u   |7        |Monday = 1, Tuesday = 2, …, Sunday = 7. (ISO 8601) |
| %U   |28       |Week number starting with Sunday (00–53), zero-padded to 2 digits. |
| %W   |27       |Same as %U, but week 1 starts with the first Monday in that year instead. |
| %G   |2001     |Same as %Y but uses the year number in ISO 8601 week date. |
| %g   |01       |Same as %y but uses the year number in ISO 8601 week date. |
| %V   |27       |Same as %U but uses the week number in ISO 8601 week date (01–53). |
| %j   |189      |Day of the year (001–366), zero-padded to 3 digits. |
| %D   |07/08/01 |      Month-day-year format. Same as %m/%d/%y. |
| %F   |2001-07-08|     Year-month-day format (ISO 8601). Same as %Y-%m-%d. |
| %v   |8-Jul-2001|    Day-month-year format. Same as %e-%b-%Y. |

## Time Specifiers

|Spec. | Example | Description |
|------|---------|-------------|
| %H   |00       |Hour number (00–23), zero-padded to 2 digits. |
| %k   | 0       |Same as %H but space-padded. Same as %_H. |
| %I   |12       |Hour number in 12-hour clocks (01–12), zero-padded to 2 digits. |
| %l   |12       |Same as %I but space-padded. Same as %_I. |
| %P   |am       |am or pm in 12-hour clocks. |
| %p   |AM       |AM or PM in 12-hour clocks. |
| %M   |34       |Minute number (00–59), zero-padded to 2 digits. |
| %S   |60       |Second number (00–60), zero-padded to 2 digits. |
| %f   |26490000 |Number of nanoseconds since last whole second.  |
| %.f  |.026490  |Decimal fraction of a second. Consumes the leading dot. |
| %.3f |.026     |Decimal fraction of a second with a fixed length of 3. |
| %.6f |.026490  |Decimal fraction of a second with a fixed length of 6. |
| %.9f |.026490000|Decimal fraction of a second with a fixed length of 9. |
| %3f  |026      |Decimal fraction of a second like %.3f but without the leading dot. |
| %6f  |026490   |Decimal fraction of a second like %.6f but without the leading dot. |
| %9f  |026490000|Decimal fraction of a second like %.9f but without the leading dot. |
| %R   |00:34    |Hour-minute format. Same as %H:%M. |
| %T   |00:34:60 |Hour-minute-second format. Same as %H:%M:%S. |

## Time Zone Specifiers

These are currently unused

|Spec. | Example | Description |
|------|---------|-------------|
| %Z   |ACST     |Local time zone name. Skips all non-whitespace characters during parsing. Identical to %:z when formatting. |
| %z   |+0930    |Offset from the local time to UTC (with UTC being +0000). |
| %:z  |+09:30   |Same as %z but with a colon. |
| %::z |+09:30:00|Offset from the local time to UTC with seconds. |
| %:::z|+09      |Offset from the local time to UTC without minutes. |
| %#z  |+09      |Parsing only: Same as %z but allows minutes to be missing or present. |

## Timestamp Specifiers

|Spec. | Example | Description |
|------|---------|-------------|
| %+   |2001-07-08T00:34:60.026490+09:30 |      ISO 8601 / RFC 3339 date & time format. |
| %s   |994518299|      UNIX timestamp, the number of seconds since 1970-01-01 00:00 UTC. |

## Special Specifiers

|Spec. | Example | Description |
|------|---------|-------------|
| %t   |         |Literal tab (\t). |
| %n   |         |Literal newline (\n). |
| %%   |         |Literal percent sign. |

It is possible to override the default padding behavior of numeric specifiers %?. This is not allowed for other specifiers.
|Modifier |      Description |
|---------|------------------|
|%-?      |Suppresses any padding including spaces and zeroes. (e.g. %j = 012, %-j = 12) |
|%_?      |Uses spaces as a padding. (e.g. %j = 012, %_j =  12) |
|%0?      |Uses zeroes as a padding. (e.g. %e =  9, %0e = 09) |
