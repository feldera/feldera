/*
 * Copyright 2022 VMware, Inc.
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.InputOutputChange;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI64Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPShortIntervalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLongIntervalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimestampLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeShortInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeLongInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.junit.Test;

import java.util.Map;

public class TimeTests extends SqlIoTest {
    public DBSPCompiler compileQuery(String query) {
        DBSPCompiler compiler = this.testCompiler();
        String ddl = "CREATE TABLE T (\n" +
                "COL1 TIMESTAMP NOT NULL" +
                ")";
        compiler.submitStatementForCompilation(ddl);
        compiler.submitStatementForCompilation(query);
        return compiler;
    }

    public void testQuery(String query, DBSPExpression... fields) {
        // T contains a date with timestamp '100'.
        query = "CREATE VIEW V AS " + query;
        DBSPCompiler compiler = this.compileQuery(query);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPZSetExpression expectedOutput = new DBSPZSetExpression(new DBSPTupleExpression(fields));
        InputOutputChange change = new InputOutputChange(this.createInput("T"), new Change("V", expectedOutput));
        ccs.addChange(change);
    }

    public Change createInput(String name) {
        return new Change(name, new DBSPZSetExpression(new DBSPTupleExpression(DBSPTimestampLiteral.fromMilliseconds(100))));
    }

    @Test
    public void issue1843() {
        String sql = """
                create table credit_card_transactions(transaction_time timestamp);
                create table my_timer(t timestamp);
                create view recent_transactions as
                SELECT * FROM credit_card_transactions
                WHERE transaction_time >= (SELECT t FROM my_timer) - INTERVAL 1 DAY;""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue1844() {
        String sql = """
                create table credit_card_transactions(transaction_time timestamp);
                create table my_timer(id int NOT NULL primary key, t timestamp);

                create view recent_transactions as
                SELECT * FROM credit_card_transactions
                WHERE transaction_time >= (SELECT DATE_SUB(t, INTERVAL 1 DAY) FROM my_timer);""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void testInterval() {
        // microseconds per second
        final long UPS = 1_000_000;
        this.testQuery("SELECT INTERVAL '20' YEAR",
                DBSPLongIntervalLiteral.fromMonths(DBSPTypeLongInterval.Units.YEARS, 240));
        this.testQuery("SELECT INTERVAL '20-7' YEAR TO MONTH",
                DBSPLongIntervalLiteral.fromMonths(DBSPTypeLongInterval.Units.YEARS_TO_MONTHS, 247));
        this.testQuery("SELECT INTERVAL '10' MONTH",
                DBSPLongIntervalLiteral.fromMonths(DBSPTypeLongInterval.Units.MONTHS, 10));
        this.testQuery("SELECT INTERVAL '10' DAY",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.DAYS,
                        10L * 86400 * UPS, false));
        this.testQuery("SELECT INTERVAL '10 10' DAY TO HOUR",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.DAYS_TO_HOURS,
                        10L * 86400 * UPS + 10L * 3600 * UPS, false));
        this.testQuery("SELECT INTERVAL '10 10:30' DAY TO MINUTE",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.DAYS_TO_MINUTES,
                        10L * 86400 * UPS + 10 * 3600 * UPS + 30 * 60 * UPS, false));
        this.testQuery("SELECT INTERVAL '10 10:30:40.999' DAY TO SECOND",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.DAYS_TO_SECONDS,
                        10L * 86400 * UPS + 10 * 3600 * UPS + 30 * 60 * UPS + 40999 * 1000, false));
        this.testQuery("SELECT INTERVAL '12' HOUR",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.HOURS,
                        12L * 3600 * UPS, false));
        this.testQuery("SELECT INTERVAL '12:10' HOUR TO MINUTE",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.HOURS_TO_MINUTES,
                        12L * 3600 * UPS + 10 * 60 * UPS, false));
        this.testQuery("SELECT INTERVAL '12:10:59' HOUR TO SECOND",
                DBSPShortIntervalLiteral.fromMicroseconds(DBSPTypeShortInterval.Units.HOURS_TO_SECONDS,
                        12L * 3600 * UPS + 10 * 60 * UPS + 59 * UPS, false));
        this.testQuery("SELECT INTERVAL '10' MINUTE",
                DBSPShortIntervalLiteral.fromMicroseconds(
                        DBSPTypeShortInterval.Units.MINUTES, 10L * 60 * UPS, false));
        this.testQuery("SELECT INTERVAL '80:01.001' MINUTE TO SECOND",
                DBSPShortIntervalLiteral.fromMicroseconds(
                        DBSPTypeShortInterval.Units.MINUTES_TO_SECONDS, 80L * 60 * UPS + 1_001_000, false));
        this.testQuery("SELECT INTERVAL '80.001' SECOND",
                DBSPShortIntervalLiteral.fromMicroseconds(
                        DBSPTypeShortInterval.Units.SECONDS, 80_001_000, false));
        this.testQuery("SELECT INTERVAL '100' HOUR(3)",
                DBSPShortIntervalLiteral.fromMicroseconds(
                        DBSPTypeShortInterval.Units.HOURS, 100L * 3600 * UPS, false));
        this.testQuery("SELECT INTERVAL '-1 2:03:04' DAYS TO SECONDS",
                DBSPShortIntervalLiteral.fromMicroseconds(
                        DBSPTypeShortInterval.Units.DAYS_TO_SECONDS,
                        -(86400L * UPS + 2 * 3600 * UPS + 3 * 60 * UPS + 4000_000), false));
    }

    @Test
    public void maxTest() {
        String query = "SELECT MAX(COL1) FROM T";
        this.testQuery(query, DBSPTimestampLiteral.fromMicroseconds(
                CalciteObject.EMPTY, DBSPTypeTimestamp.NULLABLE_INSTANCE, 100_000L));
    }

    @Test
    public void timestampTableTest() {
        String query = "SELECT COL1 FROM T";
        this.testQuery(query, DBSPTimestampLiteral.fromMilliseconds(100));
    }

    @Test
    public void castTimestampToString() {
        String query = "SELECT CAST(T.COL1 AS STRING) FROM T";
        this.testQuery(query, new DBSPStringLiteral("1970-01-01 00:00:00.100000"));
    }

    @Test
    public void castTimestampToStringToTimestamp() {
        String query = "SELECT CAST(CAST(T.COL1 AS STRING) AS Timestamp) FROM T";
        this.testQuery(query, DBSPTimestampLiteral.fromMilliseconds(100));
    }

    @Test
    public void secondTest() {
        String query = "SELECT SECOND(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(0));
    }

    @Test
    public void minuteTest() {
        String query = "SELECT MINUTE(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(0));
    }

    @Test
    public void hourTest() {
        String query = "SELECT HOUR(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(0));
    }

    @Test
    public void dayTest() {
        String query = "SELECT DAYOFMONTH(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(1));
    }

    @Test
    public void dayOfWeekTest() {
        String query = "SELECT DAYOFWEEK(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(5));
    }

    @Test
    public void monthTest() {
        String query = "SELECT MONTH(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(1));
    }

    @Test
    public void yearTest() {
        String query = "SELECT YEAR(T.COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(1970));
    }

    @Test
    public void dowTest() {
        String query = "SELECT extract (ISODOW from COL1) FROM T";
        this.testQuery(query, new DBSPI64Literal(4));
        // We know that the next date was a Thursday
        query = "SELECT extract (ISODOW from TIMESTAMP '2022-12-15')";
        this.testQuery(query, new DBSPI64Literal(4));
    }

    @Test
    public void timestampAddTableTest() {
        String query =
                "SELECT TIMESTAMPADD(SECOND, 10, COL1), " +
                " TIMESTAMPADD(HOUR, 1, COL1), " +
                " TIMESTAMPADD(MINUTE, 10, COL1) FROM T";
        this.testQuery(query,
                        DBSPTimestampLiteral.fromMicroseconds(10100000L),
                        DBSPTimestampLiteral.fromMicroseconds(3600100000L),
                        DBSPTimestampLiteral.fromMicroseconds(600100000L));
    }

    /** TIMESTAMPADD of a fraction of a second to a DATE is a TIMESTAMP */
    @Test
    public void issue8696() {
        // Validated on MySQL
        var ccs = this.getCCS("""
                CREATE TABLE T (d DATE, n INT, t TIME);
                CREATE VIEW c AS SELECT TIMESTAMPADD(MILLISECOND, n, d) AS ms,
                       TIMESTAMPADD(MICROSECOND, n, d) AS us,
                       TIMESTAMPADD(MICROSECOND, -1, d) AS neg FROM T;
                CREATE VIEW l AS SELECT TIMESTAMPADD(MILLISECOND, 1500, DATE '2024-02-29') AS ms,
                       TIMESTAMPADD(MICROSECOND, 1500, DATE '2024-02-29') AS us,
                       TIMESTAMPADD(MICROSECOND, -1, DATE '2024-02-29') AS neg;
                -- Types that do not change
                CREATE VIEW o AS SELECT TIMESTAMPADD(DAY, 1, d) AS d,
                       TIMESTAMPADD(MILLISECOND, n, t) AS t FROM T;""");
        ccs.stepMultiView("INSERT INTO T VALUES ('2024-02-29', 1500, '10:00:00'), (NULL, 1, NULL);", Map.of("c", """
                 ms | us | neg | weight
                ------------------------
                 2024-02-29 00:00:01.5 | 2024-02-29 00:00:00.0015 | 2024-02-28 23:59:59.999999 | 1
                 | | | 1""", "l", """
                 ms | us | neg | weight
                ------------------------
                 2024-02-29 00:00:01.5 | 2024-02-29 00:00:00.0015 | 2024-02-28 23:59:59.999999 | 1""", "o", """
                 d | t | weight
                ----------------
                 2024-03-01 | 10:00:01.5 | 1
                 | | 1"""));
    }

    /** {fn TIMESTAMPADD(...)} is the same function as TIMESTAMPADD(...) */
    @Test
    public void jdbcTimestampAdd() {
        // Validated on Postgres, using DATE + INTERVAL
        var ccs = this.getCCS("""
                CREATE TABLE T (d DATE, n INT);
                CREATE VIEW v AS SELECT {fn TIMESTAMPADD(DAY, n, d)} AS d,
                       {fn TIMESTAMPADD(HOUR, n, d)} AS h,
                       {fn TIMESTAMPADD(MILLISECOND, n, {fn TIMESTAMPADD(DAY, 1, d)})} AS ms FROM T;""");
        ccs.step("INSERT INTO T VALUES ('2024-02-28', 1), (NULL, 1);", """
                 d | h | ms | weight
                ---------------------
                 2024-02-29 | 2024-02-28 01:00:00 | 2024-02-29 00:00:00.001 | 1
                 | | | 1""");
    }

    @Test
    public void timestampParse() {
        String query = "SELECT TIMESTAMP '2020-04-30 12:25:13.45'";
        this.testQuery(query, DBSPTimestampLiteral.fromMicroseconds(1588249513450000L));
    }

    @Test
    public void timestampParseIllegal() {
        String query = "SELECT DATE '1997-02-29'";
        this.queryFailingInCompilation(query, "Illegal DATE literal");
    }

    @Test
    public void timestampDiffTest() {
        String query =
                "SELECT timestampdiff(MONTH, TIMESTAMP'2021-02-28 12:00:00', TIMESTAMP'2021-03-28 11:59:59'), " +
                "timestampdiff(MONTH, TIMESTAMP'2021-02-28 12:00:00', TIMESTAMP'2021-03-28 12:00:00'), " +
                "timestampdiff(YEAR, DATE'2021-01-01', DATE'1900-03-28')";
        this.testQuery(query,
                new DBSPI32Literal(0), new DBSPI32Literal(1), new DBSPI32Literal(-120)
                );
    }

    @Test
    public void testMakeTime() {
        this.qst("""
                SELECT MAKE_TIME(1, 2, 3);
                 r
                ---
                 01:02:03
                (1 row)
                
                SELECT MAKE_TIME(1, 2, CAST(3 AS UNSIGNED));
                 r
                ---
                 01:02:03
                (1 row)
                
                SELECT MAKE_TIME(-1, 2, 3);
                 r
                ---
                NULL
                (1 row)
                
                SELECT MAKE_TIME(1, 2, 3.5);
                 r
                ---
                 01:02:03.5
                (1 row)
                
                SELECT MAKE_TIME(CAST(1 AS TINYINT UNSIGNED), 2, 3.5);
                 r
                ---
                 01:02:03.5
                (1 row)
                
                SELECT MAKE_TIME(1, 2, NULL);
                 r
                ---
                NULL
                (1 row)

                SELECT MAKE_TIME(1, 2, 35e-1);
                 r
                ---
                 01:02:03.5
                (1 row)""");
        this.statementsFailingInCompilation("CREATE VIEW V AS SELECT MAKE_TIME(1.2, 2, 3);",
                "Cannot apply 'make_time' to arguments of type 'make_time(<DECIMAL(2, 1)>, <INTEGER>, <INTEGER>)'." +
                        " Supported form(s): MAKE_TIME(<INTEGER>, <INTEGER>, <NUMERIC>)");
    }

    @Test
    public void makeTimeWithManySecondDigits() {
        var ccs = this.getCCS("""
                CREATE TABLE T(s DECIMAL(38, 35));
                CREATE VIEW V AS SELECT MAKE_TIME(1, 2, s) AS t FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES (3.12345678901234567890123456789012345);", """
                 t
                ---
                 01:02:03.123456789""");
    }

    @Test
    public void issue8651() {
        // Validated on Postgres, which gives the time 24:00:00 for the last row
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, h INT, m INT, s DOUBLE);
                CREATE VIEW V AS SELECT
                  id, MAKE_TIME(h, m, s) AS t, MAKE_TIMESTAMP(2024, 5, 6, h, m, s) AS ts
                FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                  (1, 6, 30, 45.678), (2, 6, 30, 19.87), (3, 6, 30, 45.99999999999),
                  (4, 6, 30, 59.99999999999), (5, 23, 59, 59.99999999999);""", """
                 id | t                  | ts
                ----------------------------------------------------
                 1  | 06:30:45.678       | 2024-05-06 06:30:45.678
                 2  | 06:30:19.87        | 2024-05-06 06:30:19.87
                 3  | 06:30:46           | 2024-05-06 06:30:46
                 4  | 06:31:00           | 2024-05-06 06:31:00
                 5  | 23:59:59.999999999 | 2024-05-07 00:00:00""");
    }
}
