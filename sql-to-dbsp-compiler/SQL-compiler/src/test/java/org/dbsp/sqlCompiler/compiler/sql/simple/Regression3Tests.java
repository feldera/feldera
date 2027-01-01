package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceTableOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuit;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPHandleErrorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPStaticExpression;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Map;

public class Regression3Tests extends SqlIoTest {
    @Test
    public void withSuggestion() {
        this.statementsFailingInCompilation("WITH V AS (SELECT 1) SELECT * FROM V;",
                "Raw 'SELECT' statements are not supported; did you forget to CREATE VIEW?");
    }

    @Test
    public void issue6400() {
        String sql = """
                CREATE TABLE t(b BOOLEAN);
                CREATE VIEW V AS SELECT b = 't' FROM T;""";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        TestUtil.assertMessagesContain(compiler, """
                Suspicious argument: String 't' cannot be interpreted as a BOOLEAN
                    1|CREATE TABLE t(b BOOLEAN);
                    2|CREATE VIEW V AS SELECT b = 't' FROM T;
                                                  ^^^""");
    }

    @Test
    public void issue6342() {
        this.getCC("""
                CREATE TABLE dept_nested (
                  employees ROW(
                      detail ROW(
                          skills ROW(
                              desc VARCHAR
                          ) ARRAY
                      )
                  ) ARRAY
                );
                create view v as select * from dept_nested order by employees[1].detail.skills[2+3].desc""");

        this.getCC("""
                CREATE TABLE T (
                  id INT,
                  col ROW(field1 VARCHAR, field2 INT)
                );

                CREATE VIEW V AS
                SELECT id FROM T t ORDER BY (t.col).field2;""");
    }

    @Test
    public void issue5398() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT, y INT, z INT);
                CREATE TABLE S(a INT, b INT);
                CREATE LOCAL VIEW V AS SELECT ROW(T.* EXCLUDE(x), ROW(S.* EXCLUDE(a))) AS R FROM T, S;
                CREATE VIEW W AS SELECT R[1], R[2], R[3][1] FROM V;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES(0, 1, 2); INSERT INTO S VALUES(3, 4);""", """
                 y | z | b
                -----------
                 1 | 2 | 4""");
    }

    @Test
    public void issue5806() {
        // Temporal filters and joins can be swapped by Calcite optimizer
        var cc = this.getCC("""
                CREATE TABLE T(x INT, ts TIMESTAMP);
                CREATE TABLE S(x INT);
                CREATE VIEW W AS WITH V AS (SELECT * FROM T JOIN S ON T.x = S.x)
                SELECT * FROM V WHERE ts > NOW() - INTERVAL 1 DAY;""");
        cc.visit(new CircuitVisitor(cc.compiler) {
            boolean waterlineFound = false;
            boolean joinFound = false;

            @Override
            public void postorder(DBSPWaterlineOperator window) {
                // If the optimization works the waterline will be before the join
                Assert.assertFalse(this.joinFound);
                waterlineFound = true;
            }

            @Override
            public void postorder(DBSPStreamJoinOperator window) {
                // If the optimization works the waterline will be before the join
                Assert.assertTrue(waterlineFound);
                joinFound = true;
            }
        });
    }

    @Test
    public void issue5806a() {
        // Temporal filters and joins can be swapped by Calcite optimizer; test for LEFT JOIN
        var cc = this.getCC("""
                CREATE TABLE T(x INT, ts TIMESTAMP);
                CREATE TABLE S(x INT);
                CREATE VIEW W AS WITH V AS (SELECT * FROM T LEFT JOIN S ON T.x = S.x)
                SELECT * FROM V WHERE ts > TIMESTAMP '2020-01-01 10:00:00';""");
        cc.visit(new CircuitVisitor(cc.compiler) {
            boolean waterlineFound = false;
            boolean joinFound = false;

            @Override
            public void postorder(DBSPWaterlineOperator window) {
                // If the optimization works the waterline will be before the join
                Assert.assertFalse(this.joinFound);
                waterlineFound = true;
            }

            @Override
            public void postorder(DBSPStreamJoinOperator window) {
                // If the optimization works the waterline will be before the join
                Assert.assertTrue(waterlineFound);
                joinFound = true;
            }
        });
    }

    @Test
    public void testReplace() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT, y INT);
                CREATE VIEW V AS SELECT * REPLACE(x+y AS y) FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1, 2)", """
                 x | y
                -------
                 1 | 3""");
    }

    @Test
    public void issue5858() {
        this.getCC("""
                CREATE TABLE purchase (
                ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                amount BIGINT
                ) WITH (
                'append_only' = 'true'
                );
                CREATE MATERIALIZED VIEW v1
                WITH ('emit_final' = 'a_ts')
                AS
                SELECT
                a.ts AS a_ts,
                a.amount + b.amount AS total
                FROM purchase a
                JOIN purchase b
                ON a.ts = b.ts;

                CREATE MATERIALIZED VIEW v2
                WITH ('emit_final' = 'a_ts')
                AS
                SELECT
                a.ts AS a_ts,
                a.amount + b.amount AS total
                FROM purchase a
                JOIN purchase b
                ON a.ts = b.ts + INTERVAL '0' SECOND;""");
    }

    @Test
    public void issue457_bool() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq BOOL
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: increasing seq
                  (1, 1, 10, FALSE),
                  (2, 1, 20, FALSE),
                  (3, 1, -5, TRUE),
                  -- Customer 2: out‑of‑order seq
                  (4, 2, 7,  TRUE),
                  (5, 2, 0,  FALSE),
                  (6, 2, 3,  FALSE),
                  -- Customer 3: single row partition
                  (7, 3, 100, FALSE),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  FALSE),
                  (9, 4, 2,  FALSE),
                  (10,4, 3,  TRUE),
                  -- Null seq
                  (11,1, 3, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1               | 3
                 1               | 33
                 1               | 33
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 3
                 4               | 3
                 4               | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1               | 30
                 1               | 30
                 1               | 25
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 3
                 4               | 3
                 4               | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue457_interval_short_nullable() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  d1 TIMESTAMP,
                  d2 TIMESTAMP
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY (d1 - d2) HOURS) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing
                   (1, 1, 10, TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (2, 1, 20, TIMESTAMP '2020-01-01 12:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (3, 1, -5, TIMESTAMP '2020-01-01 16:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 2: out‑of‑order
                   (4, 2, 7,  TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (5, 2, 0,  TIMESTAMP '2020-01-01 8:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (6, 2, 3,  TIMESTAMP '2020-01-01 3:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 3: single row partition
                   (7, 3, 100, TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 4: duplicate values
                   (8, 4, 1,  TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (9, 4, 2,  TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (10,4, 3,  TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Null seq
                   (11,1, 3, NULL, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1               | 3
                 1               | 13
                 1               | 33
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 6
                 4               | 6
                 4               | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("HOURS", "HOURS NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("HOURS", "HOURS NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1               | 10
                 1               | 30
                 1               | 25
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 6
                 4               | 6
                 4               | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue457_interval_long() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  d1 TIMESTAMP,
                  d2 TIMESTAMP
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY (d1 - d2) MONTHS) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing
                   (1, 1, 10, TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (2, 1, 20, TIMESTAMP '2023-01-01 12:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (3, 1, -5, TIMESTAMP '2027-01-01 16:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 2: out‑of‑order
                   (4, 2, 7,  TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (5, 2, 0,  TIMESTAMP '2019-01-01 8:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (6, 2, 3,  TIMESTAMP '2013-01-01 3:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 3: single row partition
                   (7, 3, 100, TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Customer 4: duplicate values
                   (8, 4, 1,  TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (9, 4, 2,  TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   (10,4, 3,  TIMESTAMP '2021-01-01 10:00:00', TIMESTAMP '2020-01-01 09:00:00'),
                   -- Null seq
                   (11,1, 3, NULL, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1               | 3
                 1               | 13
                 1               | 33
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 6
                 4               | 6
                 4               | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("MONTHS", "MONTHS NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("MONTHS", "MONTHS NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1               | 10
                 1               | 30
                 1               | 25
                 1               | 28
                 2               | 3
                 2               | 3
                 2               | 10
                 3               | 100
                 4               | 6
                 4               | 6
                 4               | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue457_interval_short() {
        // Test that programs sorting on non-nullable intervals and booleans compile
        String root = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  d1 TIMESTAMP NOT NULL,
                  d2 TIMESTAMP NOT NULL
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                """;
        this.getCCS(root + "SUM(amount) OVER (PARTITION BY customer_id ORDER BY (d1 - d2) MONTHS) AS previous FROM T;");
        this.getCCS(root + "SUM(amount) OVER (PARTITION BY customer_id ORDER BY (d1 - d2) SECONDS) AS previous FROM T;");
        this.getCCS("""
                 CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq BOOL NOT NULL
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous FROM T;""");
    }

    @Test
    public void issue6397() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE T(d DOUBLE);
                CREATE VIEW V AS SELECT d, LAG(d) OVER(ORDER BY d) FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES (CAST('-Infinity' AS DOUBLE)), (0), (CAST('Infinity' AS DOUBLE));", """
                 d | lag
                ---------
                 -Infinity | NULL
                 0         | -Infinity
                 Infinity  | 0""");
    }

    @Test
    public void issue457_binary_nullable() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq BINARY(1)
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST;
        // replacing BINARY(1) with BYTEA
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing
                   (1, 1, 10, x'01'),
                   (2, 1, 20, x'02'),
                   (3, 1, -5, x'03'),
                   -- Customer 2: out‑of‑order
                   (4, 2, 7,  x'02'),
                   (5, 2, 0,  x'01'),
                   (6, 2, 3,  x'03'),
                   -- Customer 3: single row partition
                   (7, 3, 100, x'03'),
                   -- Customer 4: duplicate values
                   (8, 4, 1,  x'01'),
                   (9, 4, 2,  x'01'),
                   (10,4, 3,  x'02'),
                   -- Null seq
                   (11,1, 3, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1               | 3
                 1               | 13
                 1               | 33
                 1               | 28
                 2               | 0
                 2               | 7
                 2               | 10
                 3               | 100
                 4               | 3
                 4               | 3
                 4               | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1               | 10
                 1               | 30
                 1               | 25
                 1               | 28
                 2               | 0
                 2               | 7
                 2               | 10
                 3               | 100
                 4               | 3
                 4               | 3
                 4               | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue457_binary() {
        // Like the previous, but BINARY not nullable
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq BINARY(1) NOT NULL
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST;
        // replacing BINARY(1) with BYTEA
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing
                   (1, 1, 10, x'01'),
                   (2, 1, 20, x'02'),
                   (3, 1, -5, x'03'),
                   -- Customer 2: out‑of‑order
                   (4, 2, 7,  x'02'),
                   (5, 2, 0,  x'01'),
                   (6, 2, 3,  x'03'),
                   -- Customer 3: single row partition
                   (7, 3, 100, x'03'),
                   -- Customer 4: duplicate values
                   (8, 4, 1,  x'01'),
                   (9, 4, 2,  x'01'),
                   (10,4, 3,  x'02');
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1           | 10
                 1           | 30
                 1           | 25
                 2           | 0
                 2           | 7
                 2           | 10
                 3           | 100
                 4           | 3
                 4           | 3
                 4           | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1            | 10
                 1            | 30
                 1            | 25
                 2            | 0
                 2            | 7
                 2            | 10
                 3            | 100
                 4            | 3
                 4            | 3
                 4            | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue457_unsupported_binary() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq BINARY(16)
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""", "Not yet implemented: OVER currently cannot sort on columns with type 'BINARY(16)'");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq VARBINARY
                );

                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""", "Not yet implemented: OVER currently cannot sort on columns with type 'VARBINARY'");
    }

    @Test
    public void issue6352() {
        this.qst("""
                 SELECT SAFE_CAST('true' AS BOOL);
                 r
                ---
                 t
                (1 row)

                SELECT SAFE_CAST('false' AS BOOL);
                 r
                ---
                 f
                (1 row)

                SELECT SAFE_CAST('blah' AS BOOL);
                 r
                ---
                NULL
                (1 row)

                SELECT SAFE_CAST('t' AS BOOL);
                 r
                ---
                NULL
                (1 row)""");

        this.qst("""
                 SELECT SAFE_CAST('0.0' AS DOUBLE);
                 r
                ---
                 0
                (1 row)

                SELECT SAFE_CAST('false' AS DOUBLE);
                 r
                ---
                NULL
                (1 row)

                SELECT SAFE_CAST(NULL AS DOUBLE);
                 r
                ---
                NULL
                (1 row)""");

        this.qst("""
                 SELECT SAFE_CAST('0.0' AS REAL);
                 r
                ---
                 0
                (1 row)

                SELECT SAFE_CAST('false' AS REAL);
                 r
                ---
                NULL
                (1 row)

                SELECT SAFE_CAST('Infinity' AS REAL);
                 r
                ---
                 Infinity
                (1 row)

                SELECT SAFE_CAST(NULL AS REAL);
                 r
                ---
                NULL
                (1 row)""");

        this.qf("SELECT CAST('blah' AS DOUBLE)",
                "Parse error during conversion of 'blah' to DOUBLE: invalid float literal");
        this.qf("SELECT CAST('blah' AS BOOLEAN)",
                "Cannot convert string 'blah' to BOOLEAN");
    }

    @Test
    public void issue3636() {
        this.getCC("""
                CREATE TABLE T (
                  id INT,
                  col ROW(field1 VARCHAR, field2 INT)
                );
                CREATE VIEW W AS SELECT col.field2 FROM T;""");

        this.getCC("""
                CREATE TABLE t (
                    id VARCHAR,
                    r ROW(b VARCHAR)
                );
                CREATE VIEW V AS SELECT id, t.r.b, r.b FROM t;""");

        this.getCC("""
                CREATE TABLE T(
                  b VARCHAR,
                  r ROW (b VARCHAR)
                );

                CREATE VIEW Z AS SELECT b, r.b, t.b FROM T;""");
    }

    /** ENFORCE_POSITIVE_INPUTS catches a delete of an absent row in a non-incremental circuit. */
    @Test
    public void testEnforcePositiveInputs() {
        String sql = """
                SET ENFORCE_POSITIVE_INPUTS = TRUE;
                CREATE TABLE T(x INT NOT NULL);
                CREATE VIEW V AS SELECT x FROM T;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        this.runtimeFail(compiler, "REMOVE FROM T VALUES (1);",
                "Table t: negative weight found");
    }

    /** The Rust code spells the non-ASCII characters of a table name with Rust escapes */
    @Test
    public void testEnforcePositiveInputsNonAsciiName() {
        String sql = """
                SET ENFORCE_POSITIVE_INPUTS = TRUE;
                CREATE TABLE "é🐍"(x INT NOT NULL);
                CREATE VIEW V AS SELECT x FROM "é🐍";""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        this.runtimeFail(compiler, "REMOVE FROM \"é🐍\" VALUES (1);",
                "Table é🐍: negative weight found");
    }

    @Test
    public void issue6453() {
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, arr ROW(name VARCHAR, score INT) ARRAY);
                CREATE MATERIALIZED VIEW v AS
                SELECT id, TRANSFORM(arr, x -> x.name) AS names FROM t;""");
        String insert = """
                INSERT INTO t VALUES
                  -- Simple single-element array
                  (1, ARRAY[
                        ROW('alice', 10)
                      ]),
                
                  -- Multi-element array
                  (2, ARRAY[
                        ROW('bob', 5),
                        ROW('carol', 7),
                        ROW('dave', 3)
                      ]),
                
                  -- Empty array; direct casts of ARRAY[] do not work
                  (3, ARRAY_REMOVE(ARRAY[NULL], NULL)),
                
                  -- Array with NULL element
                  (4, ARRAY[
                        NULL,
                        ROW('eve', 42)
                      ]),
                
                  -- Repeated names, varied scores
                  (5, ARRAY[
                        ROW('zoe', 1),
                        ROW('zoe', 99),
                        ROW('max', 50)
                      ]),
                
                  -- Stress test: longer array
                  (6, ARRAY[
                        ROW('p1', 10),
                        ROW('p2', 20),
                        ROW('p3', 30),
                        ROW('p4', 40)
                      ]);""";
        String expected = """
                 id | names
                -------------
                  1 | { alice}
                  2 | { bob, carol, dave}
                  3 | {}
                  4 | {NULL, eve}
                  5 | { zoe, zoe, max}
                  6 | { p1, p2, p3, p4}""";
        ccs.stepWeightOne(insert, expected);

        ccs = this.getCCS("""
                CREATE TABLE t (id INT, arr ROW(name VARCHAR, score INT) ARRAY);
                CREATE MATERIALIZED VIEW v AS
                SELECT id, TRANSFORM(arr, x -> (x).name) AS names FROM t;""");
        ccs.stepWeightOne(insert, expected);
    }

    @Test
    public void testMapCast() {
        this.getCCS("""
                CREATE TABLE T(id INT, mapp MAP<VARCHAR, INT>);
                CREATE MATERIALIZED VIEW V AS SELECT
                SAFE_CAST(mapp AS MAP<VARCHAR, VARCHAR>) AS map FROM T;
                --MAP[id, id] as map1 FROM T;""");
    }

    @Test
    public void testMapNullable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT);
                CREATE MATERIALIZED VIEW V AS SELECT
                MAP[id, id] as m FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL);", """
                 m
                -------------
                 {NULL: NULL}
                """);
    }

    @Test
    public void issue6565() {
        var ccs = this.getCCS("""
                CREATE TABLE employees(dept VARCHAR);
                CREATE VIEW V AS SELECT dept, COUNT(*) AS n
                FROM employees
                GROUP BY dept
                HAVING dept LIKE 'S%';""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            boolean filterFound = false;

            @Override
            public void postorder(DBSPFlatMapIndexOperator node) {
                // Source is input
                this.filterFound = true;
                Assert.assertTrue(node.input().node().is(DBSPSourceTableOperator.class));
            }

            @Override
            public void endVisit() {
                Assert.assertTrue(this.filterFound);
            }
        });
    }

    @Test
    public void issue6565b() {
        var ccs = this.getCCS("""
                CREATE TABLE employees(dept VARCHAR);
                CREATE LOCAL VIEW V AS SELECT dept, COUNT(*) AS n
                FROM employees
                GROUP BY dept;
                CREATE VIEW W AS SELECT * FROM V WHERE dept LIKE 'S%';""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            boolean filterFound = false;

            @Override
            public void postorder(DBSPFlatMapIndexOperator node) {
                // Source is input
                this.filterFound = true;
                Assert.assertTrue(node.input().node().is(DBSPSourceTableOperator.class));
            }

            @Override
            public void endVisit() {
                Assert.assertTrue(this.filterFound);
            }
        });
    }

    @Test
    public void issue5940() {
        // Without inlining CRT_DATE this generates a very inefficient implementation using JOIN
        // With inlining this generates a Window operator
        var ccs = this.getCCS("""
                CREATE FUNCTION CRT_DATE(T TIMESTAMP) RETURNS DATE AS CAST(T AS DATE);
                CREATE TABLE T(D DATE, X INT);
                CREATE VIEW V AS SELECT * FROM T WHERE T.D < CRT_DATE(NOW())""");
        var visitor = new CircuitVisitor(ccs.compiler) {
            boolean windowFound = false;

            @Override
            public void postorder(DBSPStreamJoinOperator node) {
                Assert.fail("JOIN should not be present");
            }

            @Override
            public void postorder(DBSPWindowOperator node) {
                this.windowFound = true;
            }

            @Override
            public void endVisit() {
                Assert.assertTrue(this.windowFound);
                super.endVisit();
            }
        };
        ccs.visit(visitor);

        /// inline multiple nested functions
        ccs = this.getCCS("""
                CREATE FUNCTION CRT_DATE(T TIMESTAMP) RETURNS DATE AS CAST(T AS DATE);
                CREATE FUNCTION YR(D DATE) RETURNS BIGINT AS EXTRACT(YEAR FROM D);
                CREATE TABLE T(X BIGINT);
                CREATE VIEW V AS SELECT * FROM T WHERE T.X < YR(CRT_DATE(NOW()));""");
        ccs.visit(visitor);
    }

    /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7784">
     * [CALCITE-7784] Parse fails for ROW(CASE ...)</a> */
    @Test
    public void calcite7784() {
        // A CASE expression as a named ROW field
        var ccs = this.getCCS("""
                CREATE TABLE T(given VARCHAR, family VARCHAR, formatted VARCHAR);
                CREATE LOCAL VIEW V AS SELECT ROW(
                    CASE WHEN given IS NULL AND family IS NULL THEN formatted
                         ELSE NULLIF(CONCAT_WS(' ', given, family), '') END AS fullName,
                    given AS givenName) AS r
                FROM T;
                CREATE VIEW W AS SELECT (r).fullName AS fullName, (r).givenName AS givenName FROM V;""")
                .withStringTrim();
        ccs.stepWeightOne("INSERT INTO T VALUES('Ann', 'Lee', 'unused')", """
                 fullName       | givenName
                ----------------------------
                 Ann Lee        | Ann""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, NULL, 'Only Formatted')", """
                 fullName       | givenName
                ----------------------------
                 Only Formatted |NULL""");

        // A CASE without ELSE as the first field of an aggregated ROW, the shape
        // that failed to parse
        ccs = this.getCCS("""
                CREATE TABLE S(id INT, a INT, b INT);
                CREATE LOCAL VIEW V2 AS
                SELECT id, ARRAY_AGG(ROW(CASE WHEN a > 0 THEN a END, b)) AS arr
                FROM S GROUP BY id;
                CREATE VIEW W2 AS SELECT id, TRANSFORM(arr, x -> x[1]) AS first FROM V2;""");
        ccs.stepWeightOne("INSERT INTO S VALUES(1, 2, 3)", """
                 id | first
                ------------
                 1  | { 2 }""");
        ccs.stepWeightOne("INSERT INTO S VALUES(2, -1, 3)", """
                 id | first
                -------------
                 2  | { NULL }""");
    }

    /** Indexing a collection whose element is a ROW with a non-nullable ARRAY field */
    @Test
    public void issue8458NullArrayIndex() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (as0 VARCHAR ARRAY);
                CREATE VIEW v AS SELECT as0[CASE WHEN -58 > 1 THEN 1 END] AS a, as0[CAST(NULL AS INT)] AS b,
                as0[NULL] AS c
                FROM t0;""");
        ccs.step("INSERT INTO t0 VALUES (ARRAY['x', 'y']), (NULL);", """
                 a   | b   | c   | weight
                --------------------------
                NULL |NULL |NULL | 2""");
    }

    @Test
    public void issue8458NullMapIndex() {
        var ccs = this.getCCS("""
                CREATE TABLE t0 (m MAP<INT, INT>, k INT);
                CREATE VIEW v AS SELECT m[CAST(NULL AS INT)] AS a, m[k] AS b, m[NULL] AS c FROM t0;""");
        ccs.step("INSERT INTO t0 VALUES (MAP[1, 2], 1), (MAP[1, 2], NULL), (NULL, 1);", """
                 a   | b   | c   | weight
                --------------------------
                NULL | 2   |NULL | 1
                NULL |NULL |NULL | 2""");
    }

    @Test
    public void issue8458NullIndexWarning() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE t0 (a INT ARRAY, m MAP<INT, INT>, v VARIANT);
                CREATE VIEW w AS SELECT a[NULL] AS x, m[CAST(NULL AS INT)] AS y, v[NULL] AS z FROM t0;""");
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: NULL index: Indexing an ARRAY with NULL always produces NULL
                    1|CREATE TABLE t0 (a INT ARRAY, m MAP<INT, INT>, v VARIANT);
                    2|CREATE VIEW w AS SELECT a[NULL] AS x, m[CAST(NULL AS INT)] AS y, v[NULL] AS z FROM t0;
                                                ^^^^""");
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: NULL index: Indexing a MAP with NULL always produces NULL
                    1|CREATE TABLE t0 (a INT ARRAY, m MAP<INT, INT>, v VARIANT);
                    2|CREATE VIEW w AS SELECT a[NULL] AS x, m[CAST(NULL AS INT)] AS y, v[NULL] AS z FROM t0;
                                                              ^^^^^^^^^^^^^^^^^""");
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: NULL index: Indexing a VARIANT with NULL always produces NULL
                    1|CREATE TABLE t0 (a INT ARRAY, m MAP<INT, INT>, v VARIANT);
                    2|CREATE VIEW w AS SELECT a[NULL] AS x, m[CAST(NULL AS INT)] AS y, v[NULL] AS z FROM t0;
                                                                                         ^^^^""");
    }

    @Test
    public void nestedArrayInNullableRow() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW W AS SELECT ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][1].b[1] AS r FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2, 3])", """
                 r
                ---
                 2""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL)", """
                 r
                ------
                 NULL""");

        // The same with a MAP
        ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW W AS SELECT MAP['k', ROW(COALESCE(x, ARRAY()) AS b)]['k'].b[1] AS r FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2, 3])", """
                 r
                ---
                 2""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL)", """
                 r
                ------
                 NULL""");

        // Two levels of nesting, each one indexing a ROW field that cannot be NULL
        ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW W AS SELECT
                  ARRAY[ROW(ARRAY[ROW(COALESCE(x, ARRAY()) AS c)] AS b)][1].b[1].c[1] AS r
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2, 3])", """
                 r
                ---
                 2""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL)", """
                 r
                ------
                 NULL""");

        // An index out of bounds and a missing map key produce a NULL ROW result
        ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW W AS SELECT
                  ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][2].b AS r,
                  ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][2].b[1] AS s,
                  MAP['k', ROW(COALESCE(x, ARRAY()) AS b)]['nope'].b AS t
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2, 3])", """
                 r    | s    | t
                ---------------------
                 NULL | NULL | NULL""");

        // SAFE_OFFSET 
        ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW W AS SELECT
                  ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][SAFE_OFFSET(0)].b[1] AS r,
                  ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][SAFE_OFFSET(1)].b AS s
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2, 3])", """
                 r | s
                ----------
                 2 | NULL""");

        // A DECIMAL element type, which carries a precision and a scale
        ccs = this.getCCS("""
                CREATE TABLE T(x DECIMAL(6, 2) ARRAY);
                CREATE VIEW W AS SELECT ARRAY[ROW(COALESCE(x, ARRAY()) AS b)][1].b[1] AS r FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[2.50, 3.50])", """
                 r
                ------
                 2.50""");
    }

    /** The rows of an INSERT differ in nullability; each ROW constructor makes its row a
     * separate input of a union */
    @Test
    public void insertRowsWithDifferentNullability() {
        var ccs = this.getCCS("""
                CREATE TABLE T(a INT, r ROW(x INT));
                CREATE VIEW V AS SELECT a, r.x AS x FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, ROW(1)), (2, ROW(2))", """
                 a | x
                -------
                   | 1
                 2 | 2""");
    }

    /** A NULL ROW constant reaching the waterline analysis */
    @Test
    public void nullRowConstantMonotone() {
        this.getCC("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE VIEW V AS SELECT ts, CAST(NULL AS ROW(a INT)) AS r FROM T;""");
    }

    @Test
    public void issue8458VariantCastNotNull() {
        // k IN (NULL) is never true
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT, s0 VARCHAR);
                CREATE TABLE t1 (i0 INT);
                CREATE VIEW v AS SELECT * FROM (SELECT v92 k FROM (SELECT PARSE_JSON('') v92
                FROM t0 JOIN t0 x0 ON t0.i0 = t0.s0)) WHERE k IN (SELECT '-1' || NULL FROM t1);""");
        ccs.step("INSERT INTO t0 VALUES (1, '1'); INSERT INTO t1 VALUES (1);", """
                 k | weight
                ------------""");
    }

    /** AND and OR evaluate the right operand only when the left operand does not decide
     * the result; in the row (0, 0) every right operand would divide by zero. */
    @Test
    public void andOrLazy() {
        var ccs = this.getCCS("""
                CREATE TABLE T(y INT, z INT NOT NULL);
                CREATE VIEW V AS SELECT
                  z <> 0 AND 10 / z > 1 AS bb,
                  z <> 0 AND 10 / y > 1 AS bn,
                  y <> 0 AND 10 / z > 1 AS nb,
                  y <> 0 AND 10 / y > 1 AS nn,
                  z = 0 OR 10 / z > 1 AS o_bb,
                  z = 0 OR 10 / y > 1 AS o_bn,
                  y = 0 OR 10 / z > 1 AS o_nb,
                  y = 0 OR 10 / y > 1 AS o_nn
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(0, 0), (NULL, 5), (20, 20);", """
                 bb    | bn    | nb    | nn    | o_bb  | o_bn  | o_nb  | o_nn
                ---------------------------------------------------------------
                 false | false | false | false | true  | true  | true  | true
                 true  |NULL   |NULL   |NULL   | true  |NULL   | true  |NULL
                 false | false | false | false | false | false | false | false""");
    }

    /** COALESCE and IFNULL evaluate an operand only when all operands on its left are NULL;
     * in the rows with z = 0 the last operand would divide by zero. */
    @Test
    public void coalesceLazy() {
        var ccs = this.getCCS("""
                CREATE TABLE T(y INT, w BIGINT, z INT NOT NULL);
                CREATE VIEW V AS SELECT
                  COALESCE(y, w, 10 / z) AS e,
                  COALESCE(y, w) AS d,
                  IFNULL(y, IFNULL(w, 10 / z)) AS f
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1, NULL, 0), (NULL, 3, 0), (NULL, NULL, 5);", """
                 e | d    | f
                --------------
                 1 | 1    | 1
                 3 | 3    | 3
                 2 |NULL  | 2""");
    }

    /** COALESCE agrees with the equivalent CASE for operands of different types */
    @Test
    public void coalesceTypes() {
        var ccs = this.getCCS("""
                CREATE TABLE T(y TINYINT, d DECIMAL(10, 2), s VARCHAR, c CHAR(3),
                               a INT ARRAY, r ROW(x INT), m MAP<INT, INT>);
                CREATE LOCAL VIEW V AS SELECT
                  COALESCE(y, d) AS yd,
                  COALESCE(s, c, 'zz') AS sc,
                  COALESCE(a, ARRAY[7]) AS aa,
                  COALESCE(r, ROW(5)) AS rr,
                  COALESCE(m, MAP[1, 2]) AS mm,
                  COALESCE(NULL, y, 3) AS ny
                FROM T;
                CREATE LOCAL VIEW W AS SELECT
                  CASE WHEN y IS NULL THEN d ELSE y END AS yd,
                  CASE WHEN s IS NOT NULL THEN s WHEN c IS NOT NULL THEN c ELSE 'zz' END AS sc,
                  CASE WHEN a IS NULL THEN ARRAY[7] ELSE a END AS aa,
                  CASE WHEN r IS NULL THEN ROW(5) ELSE r END AS rr,
                  CASE WHEN m IS NULL THEN MAP[1, 2] ELSE m END AS mm,
                  CASE WHEN y IS NULL THEN 3 ELSE y END AS ny
                FROM T;
                -- Empty when V and W agree
                CREATE VIEW D AS (SELECT * FROM V EXCEPT SELECT * FROM W)
                    UNION ALL (SELECT * FROM W EXCEPT SELECT * FROM V);""");
        for (String row: new String[] {
                "(NULL, 1.5, NULL, 'ab', NULL, NULL, NULL)",
                "(2, NULL, 'q', NULL, ARRAY[1], ROW(1), MAP[3, 4])",
                "(NULL, NULL, NULL, NULL, NULL, NULL, NULL)" })
            ccs.stepWeightOne("INSERT INTO T VALUES" + row + ";", """
                     yd | sc | aa | rr | mm | ny
                    -----------------------------""");
    }

    /** NULLIF compares a string with a date or time value after casting the string */
    @Test
    public void issue7758() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL, d DATE, t TIME);
                CREATE VIEW V AS SELECT
                  NULLIF('2023-10-01 12:00:00', ts) AS sts,
                  NULLIF(ts, '2023-10-01 12:00:00') AS tss,
                  NULLIF(CAST('2023-10-01' AS VARCHAR), d) AS sd,
                  NULLIF(t, '12:00:00') AS ts2
                FROM T;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO T VALUES('2023-10-01 12:00:00', '2023-10-01', '12:00:00'),
                                    ('2023-10-02 00:00:00', '2023-10-02', '13:00:00'),
                                    ('2023-10-03 00:00:00', NULL, NULL);""", """
                 sts                 | tss                 | sd         | ts2
                ----------------------------------------------------------------
                NULL                 |NULL                 |NULL        |NULL
                 2023-10-01 12:00:00 | 2023-10-02 00:00:00 | 2023-10-01 | 13:00:00
                 2023-10-01 12:00:00 | 2023-10-03 00:00:00 | 2023-10-01 |NULL""");
    }

    /** Equality between a string and an interval casts the string to the interval type */
    @Test
    public void stringIntervalEquality() {
        var ccs = this.getCCS("""
                CREATE TABLE T(s VARCHAR, i INT);
                CREATE VIEW V AS SELECT
                  s = INTERVAL '1' DAY * i AS eq,
                  s IS DISTINCT FROM INTERVAL '1' DAY * i AS dist,
                  NULLIF(INTERVAL '1' MONTH * i, s) IS NULL AS n
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES('2', 2), ('3', 2), (NULL, 2);", """
                 eq    | dist  | n
                ----------------------
                 true  | false | true
                 false | true  | false
                NULL   | true  | false""");
    }

    /** NULLIF compares a string with a value of another type as '=' does */
    @Test
    public void nullifStringComparisons() {
        var ccs = this.getCCS("""
                CREATE TABLE T(si VARCHAR, i INT, sd VARCHAR, d DECIMAL(10, 2),
                               sb VARCHAR, b BOOLEAN, sz VARCHAR, z TIMESTAMP WITH TIME ZONE);
                CREATE VIEW V AS SELECT
                  NULLIF(si, i) AS a,
                  NULLIF(i, si) AS a2,
                  NULLIF(sd, d) AS c,
                  NULLIF(sb, b) AS e,
                  NULLIF(sz, z) AS f
                FROM T;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                ('5', 5, '1.5', 1.50, 'true', true, '2020-06-21 16:23:44 +02:00',
                 TIMESTAMP WITH TIME ZONE '2020-06-21 14:23:44 +00:00'),
                ('6', 5, '1.234', 1.23, 'false', true, '2020-06-21 14:23:44 +02:00',
                 TIMESTAMP WITH TIME ZONE '2020-06-21 14:23:44 +00:00');""", """
                 a    | a2   | c     | e     | f
                ------------------------------------------------------
                NULL  |NULL  |NULL   |NULL   |NULL
                 6    | 5    | 1.234 | false | 2020-06-21 14:23:44 +02:00""");
    }

    /** A TIMESTAMP is compared with a TIMESTAMP WITH TIME ZONE as a UTC time */
    @Test
    public void timestampTzComparisons() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP, tz TIMESTAMP WITH TIME ZONE);
                CREATE VIEW V AS SELECT
                  ts < tz AS lt,
                  tz = ts AS eq,
                  NULLIF(tz, ts) AS n1,
                  NULLIF(ts, tz) AS n2,
                  TIMESTAMP '2020-01-01 10:00:00' < TIMESTAMP WITH TIME ZONE '2020-01-01 10:00:00 UTC' AS lit
                FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                (TIMESTAMP '2020-01-01 10:00:00', TIMESTAMP WITH TIME ZONE '2020-01-01 10:00:00 +00:00'),
                (TIMESTAMP '2020-01-01 07:00:00', TIMESTAMP WITH TIME ZONE '2020-01-01 10:00:00 +02:00');""", """
                 lt    | eq    | n1                      | n2                  | lit
                -------------------------------------------------------------------------
                 false | true  |NULL                     |NULL                 | false
                 true  | false | 2020-01-01 08:00:00 UTC | 2020-01-01 07:00:00 | false""");
    }

    /** IN subqueries in a Filter, inside subqueries in the SELECT list. Validated on Postgres */
    @Test
    public void filterSubqueryInProjectSubquery() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x INT, ok BOOLEAN);
                CREATE TABLE t(y INT);
                CREATE VIEW V AS SELECT x,
                  EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t)) AS e,
                  (SELECT COUNT(*) FROM s WHERE x IN (SELECT y FROM t)) AS c,
                  EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t) AND ok) AS eo,
                  EXISTS(SELECT 1 FROM s JOIN t ON s.x IN (SELECT y FROM t WHERE y > 2)) AS ej,
                  EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t WHERE y IN (SELECT x FROM s WHERE ok))) AS e3,
                  (SELECT COUNT(*) FROM (SELECT x FROM s GROUP BY x HAVING x IN (SELECT y FROM t)) AS g) AS ch
                FROM s;""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1, true), (2, false);
                INSERT INTO t VALUES (2), (3);""", """
                 x | e    | c | eo    | ej    | e3    | ch
                ------------------------------------------------
                 1 | true | 1 | false | false | false | 1
                 2 | true | 1 | false | false | false | 1""");
    }

    /** Subqueries in a Filter, inside correlated subqueries in the SELECT list. Validated on Postgres */
    @Test
    public void filterSubqueryInCorrelatedProjectSubquery() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x INT);
                CREATE TABLE t(y INT);
                CREATE VIEW V AS SELECT x,
                  EXISTS(SELECT 1 FROM s AS s1 WHERE s1.x = s.x AND s1.x IN (SELECT y FROM t)) AS ec,
                  EXISTS(SELECT 1 FROM t WHERE t.y = s.x AND EXISTS(SELECT 1 FROM t AS t2 WHERE t2.y = s.x + 1)) AS ec2
                FROM s;""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1), (2), (3);
                INSERT INTO t VALUES (2), (3);""", """
                 x | ec    | ec2
                -------------------
                 1 | false | false
                 2 | true  | true
                 3 | true  | false""");
    }

    /** An IN subquery on a BOOLEAN column, inside a subquery in the SELECT list. Validated on Postgres */
    @Test
    public void issue7918() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x BOOLEAN);
                CREATE TABLE t(y BOOLEAN);
                CREATE VIEW V AS SELECT x, EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t)) AS e FROM s;""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (true);
                INSERT INTO t VALUES (false);""", """
                 x    | e
                -------------
                 true | false""");
    }

    /** Filter and Project subqueries, inside subqueries in a join condition. Validated on Postgres */
    @Test
    public void subqueriesInJoinConditionSubquery() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x INT);
                CREATE TABLE t(y INT);
                CREATE VIEW V AS SELECT s.x FROM s JOIN t ON s.x = t.y
                  AND EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t))
                  AND 2 IN (SELECT (SELECT COUNT(*) FROM t) FROM s);""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1), (2);
                INSERT INTO t VALUES (2), (3);""", """
                 x
                ---
                 2""");
    }

    /** An IN subquery in a Filter, inside an EXISTS subquery in a WHERE clause. Validated on Postgres */
    @Test
    public void issue8458SubQueryInOuterJoin() {
        this.statementsFailingInCompilation("""
                CREATE TABLE t0 (i0 INT);
                CREATE TABLE t1 (i0 INT);
                CREATE VIEW v AS SELECT t0.i0 FROM t0 LEFT JOIN t1
                ON CASE WHEN t1.i0 IN (SELECT t0.i0) THEN t0.i0 END = t0.i0;""",
                "Not supported: The compiler cannot compile this query because it is too complex");
    }

    @Test
    public void filterSubqueryInFilterSubquery() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x INT);
                CREATE TABLE t(y INT);
                CREATE VIEW V AS SELECT x FROM s WHERE EXISTS(SELECT 1 FROM s WHERE x IN (SELECT y FROM t));""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1), (2);
                INSERT INTO t VALUES (2), (3);""", """
                 x
                ---
                 1
                 2""");
    }

    /** Uncorrelated EXISTS next to and inside a correlated EXISTS. Validated on Postgres */
    @Test
    public void calcite7929() {
        var ccs = this.getCCS("""
                CREATE TABLE s(x INT);
                CREATE TABLE t(y INT);
                CREATE VIEW V AS SELECT x,
                  EXISTS(SELECT 1 FROM t WHERE y > 10) AS e,
                  EXISTS(SELECT 1 FROM t WHERE t.y = s.x) AS ec,
                  EXISTS(SELECT 1 FROM t WHERE t.y = s.x AND EXISTS(SELECT 1 FROM t WHERE y > 10)) AS en
                FROM s;""");
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1), (2);
                INSERT INTO t VALUES (2), (3);""", """
                 x | e     | ec    | en
                ---------------------------
                 1 | false | false | false
                 2 | false | true  | false""");
    }

    /** Calcite infers that a NOT NULL column of the INTERSECT or of the join is NULL */
    @Test
    public void issue8458NotNullColumnIsNull() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT NOT NULL PRIMARY KEY);
                CREATE VIEW v AS WITH w AS (SELECT i0, NULL FROM t0 INTERSECT SELECT NULL, NULL)
                SELECT i0 - ABS(2) AS r FROM w;
                CREATE VIEW j AS SELECT i0 - ABS(2) AS r FROM t0 WHERE i0 IN (SELECT CAST(NULL AS INT) FROM t0);
                CREATE VIEW g AS SELECT i0 + ABS(1) AS g, COUNT(*) AS c
                FROM (SELECT i0 FROM t0 INTERSECT SELECT NULL) AS w WHERE i0 > ABS(1) GROUP BY i0 + ABS(1);""");
        ccs.stepMultiView("INSERT INTO t0 VALUES (1), (2);", Map.of(
                "v", """
                 r | weight
                ------------""",
                "j", """
                 r | weight
                ------------""",
                "g", """
                 g | c | weight
                ----------------"""));
    }

    @Test
    public void issue8458SetOpNullColumn() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT);
                CREATE VIEW i AS SELECT ARRAY[i0] AS a FROM t0 INTERSECT SELECT NULL FROM t0;
                CREATE VIEW e AS SELECT ARRAY[i0] AS a FROM t0 EXCEPT SELECT NULL FROM t0;""");
        ccs.stepMultiView("INSERT INTO t0 VALUES (1), (2), (NULL), (1);", Map.of(
                "i", """
                 a | weight
                ------------""",
                "e", """
                 a      | weight
                -----------------
                 {1}    | 1
                 {2}    | 1
                 {NULL} | 1"""));
    }

    @Test
    public void issue7925() {
        var ccs = this.getCCS("""
                CREATE TABLE T(a BOOLEAN, b BOOLEAN, c BOOLEAN NOT NULL, i INT NOT NULL,
                               d DECIMAL(10, 2) NOT NULL, e DECIMAL(5, 1) NOT NULL, arr INT ARRAY NOT NULL);
                CREATE VIEW V AS SELECT
                  CASE WHEN CARDINALITY(arr) > 0 THEN a
                       ELSE CASE WHEN CARDINALITY(arr) > 0 THEN a ELSE b END
                  END AS x,
                  CASE WHEN CARDINALITY(arr) > 0 THEN a
                       ELSE CASE WHEN CARDINALITY(arr) > 0 THEN b ELSE a END
                  END AS y,
                  CASE WHEN CARDINALITY(arr) > 0 THEN a
                       ELSE CASE WHEN CARDINALITY(arr) > 0 THEN a ELSE c END
                  END AS z,
                  CASE WHEN CARDINALITY(arr) > 0
                       THEN (CASE WHEN CARDINALITY(arr) > 0 THEN 1 ELSE NULL END) * i
                       ELSE 0
                  END AS m,
                  CASE WHEN CARDINALITY(arr) > 0
                       THEN (CASE WHEN CARDINALITY(arr) > 0 THEN 0 ELSE NULL END) + i
                       ELSE 0
                  END AS s,
                  CASE WHEN CARDINALITY(arr) > 0
                       THEN (CASE WHEN CARDINALITY(arr) > 0 THEN NULL ELSE d END) * e
                       ELSE 0
                  END AS dm,
                  CASE WHEN CARDINALITY(arr) > 0
                       THEN (CASE WHEN CARDINALITY(arr) > 0 THEN NULL ELSE d END) + e
                       ELSE 0
                  END AS da
                FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                (TRUE, FALSE, FALSE, 7, 1.5, 2.5, ARRAY[1]),
                (TRUE, NULL, TRUE, 7, 1.5, 2.5, ARRAY()),
                (NULL, FALSE, FALSE, 7, 1.5, 2.5, ARRAY());""", """
                 x     | y     | z     | m | s | dm   | da
                ------------------------------------------
                 true  | true  | true  | 7 | 7 |NULL  |NULL
                NULL   | true  | true  | 0 | 0 | 0    | 0
                 false |NULL   | false | 0 | 0 | 0    | 0""");
    }

    /** Nested EXISTS over an empty relation: the decorrelated plan has a LEFT correlate
     * whose right input is empty */
    @Test
    public void existsOverEmptyRelation() {
        // Validated on Postgres, with ARRAY_CONTAINS(b.arr, e.x) written as e.x = ANY(b.arr)
        var ccs = this.getCCS("""
                CREATE TABLE a(id BIGINT);
                CREATE TABLE b(id BIGINT, arr BIGINT ARRAY);
                CREATE VIEW v AS
                SELECT a.id, EXISTS(
                    SELECT 1 FROM (
                        SELECT b.id, EXISTS(
                            SELECT 1 FROM (SELECT CAST(NULL AS BIGINT) AS x FROM (VALUES (1)) AS one(c) WHERE FALSE) AS e
                            WHERE COALESCE(ARRAY_CONTAINS(b.arr, e.x), FALSE)) AS ok
                        FROM b) AS r
                    WHERE r.id = a.id AND r.ok) AS out0
                FROM a;""");
        ccs.stepWeightOne("""
                INSERT INTO a VALUES (1), (2);
                INSERT INTO b VALUES (1, ARRAY[5]);""", """
                 id | out0
                -----------
                 1  | false
                 2  | false""");
    }

    /** A window read by two filters. Validated on Postgres */
    @Test
    public void issue8458EqualAfterInnerCSE() {
        // The two Map operators differ only in a clone until InnerCSE runs
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT NOT NULL, s0 VARCHAR);
                CREATE VIEW v0 AS SELECT UPPER(c) AS u, LOWER(c) AS l
                FROM (SELECT CASE WHEN i0 = i0 THEN i0 END p, s0 || s0 c FROM t0) WHERE p IS NOT NULL;
                CREATE VIEW v1 AS SELECT UPPER(s0 || s0) AS u, LOWER(s0 || s0) AS l FROM t0;""");
        String expected = """
                 u    | l    | weight
                ----------------------
                 ABAB| abab| 1
                NULL |NULL | 1""";
        ccs.stepMultiView("INSERT INTO t0 VALUES (1, 'aB'), (2, NULL);", Map.of("v0", expected, "v1", expected));
    }

    @Test
    public void issue7987() {
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, kind VARCHAR, ts VARCHAR);
                CREATE MATERIALIZED VIEW v AS
                WITH a AS (
                    SELECT id, kind, ts,
                           CASE WHEN lead(ts) OVER (PARTITION BY id ORDER BY ts) IS NULL THEN TRUE ELSE FALSE END AS cur
                    FROM t),
                n  AS (SELECT * FROM a WHERE kind = 'NEW'),
                nn AS (SELECT a.id, a.kind, a.ts, a.cur FROM a JOIN n ON a.id = n.id WHERE a.kind <> 'NEW')
                SELECT id, kind, ts, cur FROM n
                UNION ALL
                SELECT id, kind, ts, cur FROM nn;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                (1, 'NEW', '2007-01-01'),
                (1, 'UPD', '2007-02-01'),
                (1, 'UPD', '2007-03-01'),
                (2, 'NEW', '2007-01-05'),
                (3, 'NEW', '2007-01-09'),
                (3, 'CLOSE', '2007-02-09');""", """
                 id | kind  | ts         | cur
                ----------------------------------
                 1  | NEW   | 2007-01-01 | false
                 1  | UPD   | 2007-02-01 | false
                 1  | UPD   | 2007-03-01 | true
                 2  | NEW   | 2007-01-05 | true
                 3  | NEW   | 2007-01-09 | false
                 3  | CLOSE | 2007-02-09 | true""");
    }

    /** A ROW_NUMBER window read by two TopK filters and by a filter that is not a TopK.
     * Validated on Postgres */
    @Test
    public void sharedTopKWindow() {
        var ccs = this.getCCS("""
                CREATE TABLE t(id INT, ts INT);
                CREATE VIEW v AS
                WITH r AS (SELECT id, ts, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts) AS rn FROM t)
                SELECT id, ts, rn FROM r WHERE rn <= 1
                UNION ALL
                SELECT id, ts, rn FROM r WHERE rn <= 2 AND ts > 10
                UNION ALL
                SELECT id, ts, rn FROM r WHERE rn > 2;""");
        ccs.stepWeightOne("""
                INSERT INTO t VALUES (1, 5), (1, 15), (1, 25), (2, 20);""", """
                 id | ts | rn
                --------------
                 1  | 5  | 1
                 1  | 15 | 2
                 1  | 25 | 3
                 2  | 20 | 1
                 2  | 20 | 1""");
    }

    /** A LEFT correlate that is not over UNNEST is reported as a decorrelation failure */
    @Test
    public void issue8458ZeroWindowBound() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k INT NOT NULL, v INT);
                CREATE VIEW w AS SELECT k, v,
                    SUM(v) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND 1 FOLLOWING) AS s,
                    SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 0 FOLLOWING) AS r
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (2, 5);", """
                 k | v  | s  | r  | weight
                -------------------------
                 1 | 10 | 35 | 15 | 1
                 2 | 5  | 55 | 5  | 1
                 2 | 20 | 55 | 30 | 1
                 3 | 30 | 30 | 50 | 1""");
        ccs = this.getCCS("""
                CREATE TABLE t (k DECIMAL(10, 2) NOT NULL, v INT);
                CREATE VIEW w AS SELECT k, v,
                    SUM(v) OVER (ORDER BY k RANGE BETWEEN 0.00 PRECEDING AND 1 FOLLOWING) AS s
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1.00, 10), (1.50, 20), (2.50, 30), (1.00, 5);", """
                 k    | v  | s  | weight
                -------------------------
                 1.00 | 5  | 35 | 1
                 1.00 | 10 | 35 | 1
                 1.50 | 20 | 50 | 1
                 2.50 | 30 | 30 | 1""");
        ccs = this.getCCS("""
                CREATE TABLE t (k TIMESTAMP NOT NULL, v INT);
                CREATE VIEW w AS SELECT k, v,
                    SUM(v) OVER (ORDER BY k RANGE BETWEEN INTERVAL 0 HOUR PRECEDING AND INTERVAL 1 HOUR FOLLOWING) AS s
                FROM t;""");
        ccs.step("INSERT INTO t VALUES ('2020-01-01 00:00:00', 1), ('2020-01-01 00:30:00', 2), ('2020-01-01 02:00:00', 4);", """
                 k                   | v | s | weight
                ---------------------------------------
                 2020-01-01 00:00:00 | 1 | 3 | 1
                 2020-01-01 00:30:00 | 2 | 2 | 1
                 2020-01-01 02:00:00 | 4 | 4 | 1""");
    }

    @Test
    public void leftCorrelateWithoutUnnest() {
        this.statementsFailingInCompilation("""
                CREATE TABLE t(id BIGINT, arr BIGINT ARRAY);
                CREATE VIEW v AS SELECT t.id, (SELECT EXISTS(
                    SELECT 1 FROM (SELECT CAST(NULL AS BIGINT) AS x FROM (VALUES (1)) AS one(c) WHERE FALSE) AS e
                    WHERE COALESCE(ARRAY_CONTAINS(t.arr, e.x), FALSE))) AS b
                FROM t;""",
                "Not yet implemented: It looks like the compiler could not decorrelate this query.");
    }

    /** Set operations over a nullable ROW column whose fields are NOT NULL.
     * Validated on Postgres */
    @Test
    public void issue8128() {
        var ccs = this.getCCS("""
                CREATE TABLE r(id INT, p ROW(x INT, y VARCHAR));
                CREATE TABLE s(id INT, p ROW(x INT, y VARCHAR));
                CREATE VIEW v AS SELECT p FROM r UNION ALL SELECT p FROM s;
                CREATE VIEW w AS SELECT p FROM r EXCEPT SELECT p FROM s;
                CREATE VIEW z AS SELECT p FROM r INTERSECT SELECT p FROM s;""");
        ccs.stepMultiView("""
                INSERT INTO r VALUES (1, ROW(1, 'a')), (2, ROW(3, 'b')), (3, NULL);
                INSERT INTO s VALUES (1, ROW(1, 'a')), (2, ROW(5, 'c'));""", Map.of(
                "v", """
                 p      | weight
                -----------------
                 {1, a} | 2
                 {3, b} | 1
                 {5, c} | 1
                NULL    | 1""",
                "w", """
                 p      | weight
                -----------------
                 {3, b} | 1
                NULL    | 1""",
                "z", """
                 p      | weight
                -----------------
                 {1, a} | 1"""));
        // A NOT NULL ROW field inside the nullable ROW
        this.getCCS("""
                CREATE TABLE r(p ROW(x INT, q ROW(a VARCHAR, b INT NULL)));
                CREATE VIEW v AS SELECT p FROM r UNION ALL SELECT p FROM r;""");
    }

    @Test
    public void issue8426() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, b BOOLEAN);
                CREATE VIEW v AS SELECT k FROM t
                WHERE (((TIMESTAMP '2000-02-29 23:59:59' IS NULL) IS NOT FALSE) <> b) IS TRUE;
                CREATE VIEW w AS SELECT k FROM t
                WHERE (((TIMESTAMP '2000-02-29 23:59:59' IS NULL) IS NOT TRUE) <> b) IS TRUE;""");
        ccs.stepMultiView("INSERT INTO t VALUES (1, TRUE), (2, FALSE);", Map.of(
                "v", """
                 k | weight
                ------------
                 1 | 1""",
                "w", """
                 k | weight
                ------------
                 2 | 1"""));
    }

    @Test
    public void issue8458GroupByNullCast() {
        // Validated on Postgres with GROUP BY NULL::INT; Postgres rejects GROUP BY NULL
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT);
                CREATE VIEW v AS SELECT SAFE_CAST(NULL AS INT) AS a, SAFE_CAST(NULL AS INT ARRAY)[2] AS b
                FROM t0 GROUP BY NULL;""");
        ccs.step("INSERT INTO t0 VALUES (1), (2);", """
                 a   | b   | weight
                --------------------
                NULL |NULL | 1""");
    }

    @Test
    public void issue8423() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t1 (id BIGINT NOT NULL PRIMARY KEY, k BIGINT, x INTEGER);
                CREATE TABLE t2 (id BIGINT NOT NULL PRIMARY KEY, k BIGINT);
                CREATE TABLE t (id BIGINT NOT NULL, x INTEGER);
                CREATE VIEW v AS
                SELECT a.id, b.x FROM t2 AS a LEFT JOIN t1 AS b ON a.k = b.k
                WHERE (a.id BETWEEN -1 AND 2) AND ((b.x = b.x) IS DISTINCT FROM FALSE);
                CREATE VIEW ok AS
                SELECT a.id, b.x FROM t2 AS a LEFT JOIN t1 AS b ON a.k = b.k
                WHERE (a.id <= 2) AND ((b.x = b.x) IS DISTINCT FROM FALSE);
                CREATE VIEW w AS
                SELECT id, x FROM t WHERE (id BETWEEN -1 AND 2) AND ((x = x) IS DISTINCT FROM FALSE);""");
        String row = """
                 id | x    | weight
                --------------------
                 2  |NULL  | 1""";
        ccs.stepMultiView("""
                INSERT INTO t2 VALUES (2, 1);
                INSERT INTO t VALUES (2, NULL), (1, 5), (7, NULL);""", Map.of(
                "v", row,
                "ok", row,
                "w", """
                 id | x    | weight
                --------------------
                 1  | 5    | 1
                 2  |NULL  | 1"""));
    }

    @Test
    public void issue8427() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, s VARCHAR);
                CREATE VIEW v_all AS
                SELECT a0.k FROM t AS a0 INNER JOIN t AS a1 ON a0.k = a1.k;
                CREATE VIEW v_p AS
                SELECT a0.k FROM t AS a0 INNER JOIN t AS a1 ON a0.k = a1.k
                  AND ((ARRAY[0][1] >= 2147483647) OR ((a0.s NOT LIKE '%') IS NOT DISTINCT FROM FALSE));
                CREATE VIEW v_not_p AS
                SELECT a0.k FROM t AS a0 INNER JOIN t AS a1 ON a0.k = a1.k
                  AND (NOT ((ARRAY[0][1] >= 2147483647) OR ((a0.s NOT LIKE '%') IS NOT DISTINCT FROM FALSE)));
                CREATE VIEW v_p_null AS
                SELECT a0.k FROM t AS a0 INNER JOIN t AS a1 ON a0.k = a1.k
                  AND (((ARRAY[0][1] >= 2147483647) OR ((a0.s NOT LIKE '%') IS NOT DISTINCT FROM FALSE)) IS NULL);
                CREATE VIEW v_not_p_const AS
                SELECT a0.k FROM t AS a0 INNER JOIN t AS a1 ON a0.k = a1.k
                  AND (NOT ((0 >= 2147483647) OR ((a0.s NOT LIKE '%') IS NOT DISTINCT FROM FALSE)));
                CREATE VIEW w_false AS
                SELECT k FROM t WHERE NOT (FALSE OR ((s NOT LIKE '%') IS NOT DISTINCT FROM FALSE));
                CREATE VIEW w_const AS
                SELECT k FROM t WHERE NOT ((0 >= 2147483647) OR ((s NOT LIKE '%') IS NOT DISTINCT FROM FALSE));""");
        String one = """
                 k | weight
                ------------
                 1 | 1""";
        String two = """
                 k | weight
                ------------
                 2 | 1""";
        ccs.stepMultiView("INSERT INTO t VALUES (1, NULL), (2, 'a');", Map.of(
                "v_all", """
                 k | weight
                ------------
                 1 | 1
                 2 | 1""",
                "v_p", two,
                "v_not_p", one,
                "v_p_null", """
                 k | weight
                ------------""",
                "v_not_p_const", one,
                "w_false", one,
                "w_const", one));
    }

    @Test
    public void issue8421() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (b BOOLEAN, v BIGINT NOT NULL);
                CREATE VIEW v AS
                SELECT v FROM t
                WHERE (CASE WHEN v < 0 THEN CASE WHEN b THEN v ELSE 0 END ELSE 0 END) < 0;
                CREATE VIEW w AS
                SELECT v, (CASE WHEN (CASE WHEN v < 0 THEN CASE WHEN b THEN v ELSE 0 END ELSE 0 END) < 0
                           THEN 1 ELSE NULL END) IS NOT NULL AS r
                FROM t;""");
        ccs.stepMultiView("INSERT INTO t VALUES (NULL, -1), (TRUE, -2), (FALSE, -3), (TRUE, 4);", Map.of(
                "v", """
                 v  | weight
                -------------
                 -2 | 1""",
                "w", """
                 v  | r     | weight
                ---------------------
                 -3 | false | 1
                 -2 | true  | 1
                 -1 | false | 1
                 4  | false | 1"""));
    }

    @Test
    public void issue8422() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (v BIGINT NOT NULL);
                CREATE TABLE t1 (k BIGINT);
                CREATE VIEW v AS
                SELECT v FROM t0 WHERE NOT ((v IN (SELECT k FROM t1)) <> TRUE);""");
        ccs.step("""
                INSERT INTO t0 VALUES (5), (1);
                INSERT INTO t1 VALUES (NULL), (1);""", """
                 v | weight
                ------------
                 1 | 1""");
    }

    @Test
    public void issue8429() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, s VARCHAR);
                CREATE TABLE u (k BIGINT, s VARCHAR);
                CREATE VIEW v1 AS
                SELECT DISTINCT s FROM (
                  SELECT k, s FROM t WHERE (SELECT COUNT(*) FROM u) > 1
                  INTERSECT
                  SELECT k, s FROM u WHERE k IS NOT DISTINCT FROM 0) AS n;
                CREATE VIEW v2 AS
                SELECT DISTINCT s FROM (
                  SELECT k, s FROM t WHERE EXISTS (SELECT 1 FROM u) AND k > 1
                  INTERSECT
                  SELECT k, s FROM u) AS n;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (0, 'a'), (1, 'b'), (NULL, 'c'), (2, 'x'), (3, 'y');
                INSERT INTO u VALUES (0, 'a'), (1, 'b'), (2, 'x');""", Map.of(
                "v1", """
                 s | weight
                ------------
                 a| 1""",
                "v2", """
                 s | weight
                ------------
                 x| 1"""));
    }

    @Test @Ignore("https://issues.apache.org/jira/browse/CALCITE-8042")
    public void issue8429a() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id BIGINT NOT NULL, k BIGINT, s VARCHAR);
                CREATE VIEW v AS
                SELECT s FROM (
                  SELECT k, s FROM t WHERE ((2 / NULLIF(-1, 0)) NOT BETWEEN 1 AND k) IS NOT FALSE
                  INTERSECT
                  SELECT k, s FROM t WHERE SAFE_CAST(s AS BIGINT) NOT IN (id, 2)) AS n;""");
        ccs.step("INSERT INTO t VALUES (1, 10, '5'), (2, 20, '2'), (3, 30, 'x'), (4, NULL, '7');", """
                 s | weight
                ------------
                 5| 1
                 7| 1""");
    }

    @Test
    public void issue8430() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (k BIGINT);
                CREATE TABLE t1 (v BIGINT);
                CREATE VIEW v AS
                SELECT COUNT(*) AS n FROM t0
                WHERE (CASE WHEN (-1 BETWEEN 1 AND t0.k) THEN MOD(0, 3) END) < (SELECT COUNT(t1.v) FROM t1);""");
        ccs.step("""
                INSERT INTO t0 VALUES (1), (NULL), (5);
                INSERT INTO t1 VALUES (1), (2);""", """
                 n | weight
                ------------
                 0 | 1""");
    }

    @Test
    public void issue8633() {
        // Validated on Postgres
        this.getCCS("""
                CREATE TABLE sales (region INT NOT NULL);
                CREATE VIEW v AS SELECT region, SUM(region) OVER (PARTITION BY region) IS NULL AS is_total
                FROM sales GROUP BY ROLLUP (region);""")
                .stepWeightOne("INSERT INTO sales VALUES (1), (2);", """
                 region | is_total
                -------------------
                 1      | false
                 2      | false
                        | true""");
    }

    @Test
    public void issue8644() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE stock (item INT NOT NULL, size INT NOT NULL);
                CREATE TABLE sold (item INT, size INT);
                CREATE VIEW e AS SELECT ROW(item, size) AS r FROM stock EXCEPT SELECT ROW(item, size) FROM sold;
                CREATE VIEW i AS SELECT ROW(item, size) AS r FROM stock INTERSECT SELECT ROW(item, size) FROM sold;""");
        ccs.stepMultiView("""
                INSERT INTO stock VALUES (1, 2), (3, 4);
                INSERT INTO sold VALUES (1, 2), (5, NULL);""", Map.of("e", """
                 r        | weight
                -------------------
                 { 3, 4 } | 1""", "i", """
                 r        | weight
                -------------------
                 { 1, 2 } | 1"""));
    }

    @Test
    public void issue8644nested() {
        // A ROW in a ROW, and a nullable ROW.  Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE a (x INT NOT NULL, y INT NOT NULL);
                CREATE TABLE b (x INT, y INT);
                CREATE VIEW n AS SELECT q.r[1] AS p, q.r[2][1] AS s FROM (
                  SELECT ROW(x, ROW(y, x)) AS r FROM a EXCEPT SELECT ROW(x, ROW(y, x)) FROM b) q;
                CREATE VIEW o AS SELECT ROW(x, y) AS r FROM a
                  EXCEPT ALL SELECT CASE WHEN x IS NULL THEN NULL ELSE ROW(x, y) END FROM b;""");
        ccs.stepMultiView("""
                INSERT INTO a VALUES (1, 2), (3, 4);
                INSERT INTO b VALUES (1, 2), (3, NULL), (NULL, NULL);""", Map.of("n", """
                 p | s | weight
                ----------------
                 3 | 4 | 1""", "o", """
                 r        | weight
                -------------------
                 { 3, 4 } | 1"""));
    }

    @Test
    public void issue8452() {
        // Validated on Postgres, with explicit casts of s
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT NOT NULL, s VARCHAR);
                CREATE VIEW v AS SELECT id, o, e
                FROM t, UNNEST(ARRAY[SIGN(s), ABS(s), s + 1]) WITH ORDINALITY AS u (e, o);""");
        ccs.stepWeightOne("INSERT INTO t VALUES (1, '1'), (2, '-2'), (3, NULL);", """
                 id | o | e
                ------------
                 1  | 1 | 1
                 1  | 2 | 1
                 1  | 3 | 2
                 2  | 1 | -1
                 2  | 2 | 2
                 2  | 3 | -1
                 3  | 1 |NULL
                 3  | 2 |NULL
                 3  | 3 |NULL""");
    }

    @Test
    public void issue8453() {
        // Validated on Postgres, with string_to_array(s, ',')::INT[] for the SPLIT
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT NOT NULL, i INT, s VARCHAR);
                CREATE VIEW v AS SELECT id, i = ANY(SPLIT('1,2', ',')) AS a, i = ANY(SPLIT(s, ',')) AS b FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (1, 1, '1,2'), (2, 3, '1,2'), (3, NULL, '1'), (4, 5, NULL);", """
                 id | a     | b
                --------------------
                 1  | true  | true
                 2  | false | false
                 3  |NULL   |NULL
                 4  | false |NULL""");
    }

    @Test
    public void issue8454() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (i INT NOT NULL);
                CREATE VIEW v AS SELECT ARRAY_AGG(DISTINCT i) FILTER (WHERE i > 5) AS d, COUNT(*) AS c FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (2), (7), (7);", """
                 d   | c
                ---------
                 {7} | 3""");
    }

    @Test
    public void issue8457() {
        // Validated on Postgres.  Each sub-query is different, since the bug does not
        // appear if the same sub-query is also used without IS TRUE
        var ccs = this.getCCS("""
                CREATE TABLE t (i INT NOT NULL);
                CREATE VIEW v AS SELECT i,
                    (10 IN (SELECT e FROM UNNEST(ARRAY[NULL, 3]) AS u (e))) IS TRUE AS a,
                    (11 IN (SELECT e FROM UNNEST(ARRAY[NULL, 3]) AS u (e))) IS NOT TRUE AS b,
                    (3 IN (SELECT e FROM UNNEST(ARRAY[NULL, 3]) AS u (e))) IS TRUE AS c
                FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (4);", """
                 i | a     | b    | c
                -----------------------
                 4 | false | true | true""");
    }

    @Test
    public void issue8105() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT NOT NULL PRIMARY KEY, grp INT, v VARCHAR);
                CREATE VIEW v AS SELECT t.id,
                    (SELECT ARRAY_AGG(u.v ORDER BY u.v DESC) FROM t u WHERE u.grp = t.id) AS a
                FROM t;""").withStringTrim();
        ccs.stepWeightOne("INSERT INTO t VALUES (1, NULL, 'a'), (2, 1, 'b'), (3, 1, 'c'), (4, 1, 'd');", """
                 id | a
                ----------------
                 1  | { d, c, b}
                 2  |NULL
                 3  |NULL
                 4  |NULL""");
    }

    @Test
    public void searchInSearch() {
        // The simplified plan has a SEARCH (NOT IN) whose operand contains a SEARCH (BETWEEN).
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (i INT);
                CREATE VIEW v AS SELECT i,
                    ((CASE WHEN i BETWEEN 0 AND 10 THEN 5 ELSE i END) + 1) NOT IN (3, 6, 9) AS r
                FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (-3), (2), (8), (11), (NULL);", """
                 i  | r
                ------------
                 -3 | true
                 2  | false
                 8  | false
                 11 | true
                NULL|NULL""");
    }

    @Test
    public void issue8431() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, s VARCHAR, a BIGINT ARRAY);
                CREATE VIEW v AS SELECT DISTINCT t.s FROM t, UNNEST(t.a) AS u(e);""");
        ccs.step("""
                INSERT INTO t VALUES (1, 'x', ARRAY[1, 2]), (2, 'y', ARRAY()), (3, 'z', NULL),
                                     (4, 'x', ARRAY[3]), (5, 'w', ARRAY[4]);""", """
                 s | weight
                ------------
                 w| 1
                 x| 1""");
        ccs = this.getCCS("""
                CREATE TABLE t0 (k BIGINT, v BIGINT NOT NULL, s VARCHAR NOT NULL, x5 BIGINT ARRAY NOT NULL);
                CREATE VIEW v AS
                SELECT a0.k FROM (SELECT t.k, t.s FROM t0 AS t, UNNEST(t.x5) AS u(e)) AS a0 GROUP BY a0.k, a0.s;""");
        ccs.step("""
                INSERT INTO t0 VALUES (1, 1, 'x', ARRAY[1, 2]), (1, 2, 'y', ARRAY[3]),
                                      (2, 3, 'x', ARRAY()), (3, 4, 'z', ARRAY[5]);""", """
                 k | weight
                ------------
                 1 | 2
                 3 | 1""");
    }

    @Test
    public void issue8458NullLagAmount() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i1 INT, i2 INT NOT NULL);
                CREATE VIEW v AS SELECT i1,
                    LAG(i1, CAST(NULL AS INT)) OVER (ORDER BY i1) AS a,
                    LAG(i1, NULL) OVER (ORDER BY i1) AS b,
                    LEAD(i1, CAST(NULL AS INT), 5) OVER (ORDER BY i1) AS c
                FROM t0;
                CREATE VIEW w AS SELECT i2, LAG(i2, CAST(NULL AS INT), 5) OVER (ORDER BY i2) AS d FROM t0;""");
        ccs.stepMultiView("INSERT INTO t0 VALUES (1, 10), (2, 20), (NULL, 30);", Map.of(
                "v", """
                 i1 | a   | b   | c   | weight
                -------------------------------
                 1  |NULL |NULL |NULL | 1
                 2  |NULL |NULL |NULL | 1
                NULL|NULL |NULL |NULL | 1""",
                "w", """
                 i2 | d   | weight
                -------------------
                 10 |NULL | 1
                 20 |NULL | 1
                 30 |NULL | 1"""));
    }

    @Test
    public void issue8425() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (k BIGINT);
                CREATE TABLE t1 (k BIGINT);
                CREATE VIEW v AS
                SELECT a.k, CAST((0.25 * 1) AS VARCHAR) AS e,
                       CAST(CAST(DATE '1970-01-01' AS TIMESTAMP) AS VARCHAR) AS ts
                FROM t1 AS a WHERE a.k IN (SELECT k FROM t0);""").withStringTrim();
        ccs.step("INSERT INTO t0 VALUES (1); INSERT INTO t1 VALUES (1);", """
                 k | e    | ts                  | weight
                -----------------------------------------
                 1 | 0.25 | 1970-01-01 00:00:00 | 1""");
    }

    @Test
    public void lagConstantValue() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, v BIGINT NOT NULL, x INT);
                CREATE VIEW v AS
                SELECT k, v, x, LAG(5, 2, 7) OVER (PARTITION BY k ORDER BY v) AS w,
                       LAG(6) OVER (ORDER BY v, x) AS z
                FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES (1, 0, 10), (1, 0, 20), (2, 0, 30), (1, 1, 10), (1, 1, 20),
                                     (2, 1, 30), (1, 2, 10), (1, 2, 20), (1, 2, 30), (2, 2, 40);""", """
                 k | v | x  | w | z    | weight
                -------------------------------
                 1 | 0 | 10 | 7 |NULL  | 1
                 1 | 0 | 20 | 7 | 6    | 1
                 1 | 1 | 10 | 5 | 6    | 1
                 1 | 1 | 20 | 5 | 6    | 1
                 1 | 2 | 10 | 5 | 6    | 1
                 1 | 2 | 20 | 5 | 6    | 1
                 1 | 2 | 30 | 5 | 6    | 1
                 2 | 0 | 30 | 7 | 6    | 1
                 2 | 1 | 30 | 7 | 6    | 1
                 2 | 2 | 40 | 5 | 6    | 1""");
    }

    @Test
    public void issue8458FirstValueConstant() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT NOT NULL PRIMARY KEY, s0 VARCHAR);
                CREATE VIEW v AS SELECT i0,
                    FIRST_VALUE(4) OVER (PARTITION BY s0 ORDER BY i0) AS f,
                    LAST_VALUE(5) OVER (PARTITION BY s0 ORDER BY i0
                                        RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS l
                FROM t0;
                CREATE VIEW w AS SELECT i0, FIRST_VALUE(i0) OVER (PARTITION BY s0 ORDER BY i0) AS f
                FROM t0 WHERE i0 = 2;""");
        ccs.stepMultiView("INSERT INTO t0 VALUES (1, 'a'), (2, 'a'), (3, NULL);", Map.of(
                "v", """
                 i0 | f | l | weight
                ---------------------
                 1  | 4 | 5 | 1
                 2  | 4 | 5 | 1
                 3  | 4 | 5 | 1""",
                "w", """
                 i0 | f | weight
                -----------------
                 2  | 2 | 1"""));
    }

    @Test
    public void issue8428() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k BIGINT, v BIGINT NOT NULL, x INT);
                CREATE VIEW range_max AS
                SELECT k, v, MAX(v) OVER (PARTITION BY k ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS w
                FROM t WHERE v = 0;
                CREATE VIEW lag1 AS
                SELECT k, v, LAG(v) OVER (PARTITION BY k ORDER BY v) AS w FROM t WHERE v = 1;
                CREATE VIEW lag2 AS
                SELECT v, LAG(v, 2) OVER (ORDER BY v) AS w FROM t WHERE v = 2;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (1, 0, 10), (1, 0, 20), (2, 0, 30), (1, 1, 10), (1, 1, 20),
                                     (2, 1, 30), (1, 2, 10), (1, 2, 20), (1, 2, 30), (2, 2, 40);""", Map.of(
                "range_max", """
                 k | v | w | weight
                --------------------
                 1 | 0 | 0 | 2
                 2 | 0 | 0 | 1""",
                "lag1", """
                 k | v | w   | weight
                ----------------------
                 1 | 1 |NULL | 1
                 1 | 1 | 1   | 1
                 2 | 1 |NULL | 1""",
                "lag2", """
                 v | w   | weight
                ------------------
                 2 |NULL | 2
                 2 | 2   | 2"""));
    }

    @Test
    public void issue8458LagAmountTypes() {
        // Validated on Postgres with INT amounts; Postgres does not accept BIGINT amounts
        // and has no unsigned types
        var ccs = this.getCCS("""
                CREATE TABLE t (i1 INT);
                CREATE VIEW v AS SELECT i1,
                    LAG(i1, CAST(2 AS TINYINT)) OVER (ORDER BY i1) AS a,
                    LAG(i1, CAST(1 AS SMALLINT)) OVER (ORDER BY i1) AS b,
                    LEAD(i1, CAST(1 AS BIGINT)) OVER (ORDER BY i1) AS c,
                    LAG(i1, CAST(1 AS TINYINT UNSIGNED)) OVER (ORDER BY i1) AS d,
                    LEAD(i1, CAST(2 AS BIGINT UNSIGNED)) OVER (ORDER BY i1) AS e,
                    LAG(i1, CAST(NULL AS INT UNSIGNED)) OVER (ORDER BY i1) AS f
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1), (2), (3), (4);", """
                 i1 | a   | b   | c   | d   | e   | f   | weight
                -------------------------------------------------
                 1  |NULL |NULL | 2   |NULL | 3   |NULL | 1
                 2  |NULL | 1   | 3   | 1   | 4   |NULL | 1
                 3  | 1   | 2   | 4   | 2   |NULL |NULL | 1
                 4  | 2   | 3   |NULL | 3   |NULL |NULL | 1""");
        this.statementsFailingInCompilation("""
                CREATE TABLE t (i1 INT);
                CREATE VIEW v AS SELECT LEAD(i1, CAST(-2147483648 AS BIGINT)) OVER (ORDER BY i1) AS a FROM t;""",
                "LAG/LEAD amount must be between -2147483647 and 2147483647: -2147483648");
        this.statementsFailingInCompilation("""
                CREATE TABLE t (i1 INT);
                CREATE VIEW v AS SELECT LAG(i1, CAST(3000000000 AS INT UNSIGNED)) OVER (ORDER BY i1) AS a FROM t;""",
                "LAG/LEAD amount must be between -2147483647 and 2147483647: 3000000000");
    }

    @Test
    public void unknownHint() {
        DBSPCompiler compiler = this.chattyCompiler();
        // Calcite logs unknown hints to stderr, unless its logger is off
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        PrintStream save = System.err;
        System.setErr(new PrintStream(stderr));
        try {
            compiler.submitStatementsForCompilation("""
                    CREATE TABLE t (k BIGINT);
                    CREATE TABLE u (k BIGINT);
                    CREATE VIEW v AS SELECT /*+ brodcast(u) */ t.k FROM t JOIN u ON t.k = u.k;""");
            compiler.getFinalCircuit(true);
        } finally {
            System.setErr(save);
        }
        Assert.assertEquals("", stderr.toString());
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: Unknown hint: Hint 'brodcast' is ignored; the supported hints are 'balance', 'broadcast', 'shard'
                    2|CREATE TABLE u (k BIGINT);
                    3|CREATE VIEW v AS SELECT /*+ brodcast(u) */ t.k FROM t JOIN u ON t.k = u.k;
                                                  ^^^^^^^^""");
    }

    @Test
    public void issue8424() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE a (k BIGINT, v BIGINT);
                CREATE TABLE b (k BIGINT, v BIGINT);
                CREATE VIEW v AS
                SELECT k FROM (SELECT k, v FROM a EXCEPT SELECT k, v FROM b) AS x GROUP BY k;
                CREATE VIEW ok AS
                SELECT k FROM (SELECT k, v FROM a EXCEPT SELECT k, v FROM b) AS x;""");
        String expected = """
                 k | weight
                ------------
                 0 | 1
                 2 | 1""";
        ccs.stepMultiView("""
                INSERT INTO a VALUES (0, 1), (1, 1), (2, 5);
                INSERT INTO b VALUES (0, 2), (1, 1), (3, 7);""", Map.of("v", expected, "ok", expected));
    }

    /** The number of distinct operators in the circuit of {@code cc} */
    static int distinctCount(CompilerCircuit cc) {
        int[] distincts = new int[1];
        cc.visit(new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPStreamDistinctOperator operator) {
                distincts[0]++;
            }

            @Override
            public void postorder(DBSPDistinctOperator operator) {
                distincts[0]++;
            }
        });
        return distincts[0];
    }

    @Test
    public void issue8458NullWindowBound() {
        this.statementsFailingInCompilation("""
                CREATE TABLE t0 (i0 INT NOT NULL);
                CREATE VIEW v AS SELECT MIN(i0) OVER (ORDER BY i0
                    RANGE BETWEEN SAFE_CAST(NULL AS INT) PRECEDING AND 1 FOLLOWING) FROM t0;""",
                "Window bound must not be NULL");
        this.statementsFailingInCompilation("""
                CREATE TABLE t0 (i0 INT NOT NULL);
                CREATE VIEW v AS SELECT MIN(i0) OVER (ORDER BY i0
                    ROWS BETWEEN 1 PRECEDING AND CAST(NULL AS INT) FOLLOWING) FROM t0;""",
                "Window bound must not be NULL");
    }

    /** A scalar subquery with a nested correlated subquery in a GROUP BY query */
    @Test
    public void issue8463() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, k INT, v INT);
                CREATE VIEW positive AS
                SELECT MAX(v) + 1 AS m,
                       (SELECT COUNT(*) FROM t AS t2
                        WHERE t2.k = t1.k
                          AND t2.v > (SELECT MIN(v) FROM t AS t3 WHERE t3.k = t1.k)) AS c
                FROM t AS t1
                GROUP BY k
                HAVING c > 0;
                CREATE VIEW cte AS
                WITH s AS (SELECT * FROM t)
                SELECT MAX(v) + 1 AS m,
                       (SELECT COUNT(*) FROM s AS t2
                        WHERE t2.k = t1.k
                          AND t2.v > (SELECT MIN(v) FROM s AS t3 WHERE t3.k = t1.k)) AS c
                FROM s AS t1
                GROUP BY k;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (0, 1, 10), (0, 1, 20), (0, 2, 100), (0, 2, 200),
                                     (5, 3, 7), (6, NULL, 1), (6, NULL, 2);""", Map.of("positive", """
                 m   | c | weight
                ------------------
                  21 | 1 | 1
                 201 | 1 | 1""", "cte", """
                 m   | c | weight
                ------------------
                  21 | 1 | 1
                 201 | 1 | 1
                   8 | 0 | 1
                   3 | 0 | 1"""));
    }

    @Test
    public void issue8424a() {
        var cc = this.getCC("""
                CREATE TABLE a (k BIGINT, v BIGINT);
                CREATE VIEW v AS SELECT k FROM (SELECT DISTINCT k, v FROM a) AS x GROUP BY k;""");
        Assert.assertEquals(1, distinctCount(cc));
    }

    @Test
    public void issue8424b() {
        // The integral of a LAG over a table is positive, so the inner distinct is removed
        var cc = this.getCC("""
                CREATE TABLE t (k BIGINT, v BIGINT);
                CREATE VIEW v AS SELECT k FROM (
                    SELECT DISTINCT k, l FROM (SELECT k, LAG(v) OVER (PARTITION BY k ORDER BY v) AS l FROM t) AS x) AS y
                GROUP BY k;""");
        Assert.assertEquals(1, distinctCount(cc));
    }

    @Test
    public void issue8469() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT NOT NULL, s VARCHAR, p VARCHAR, e VARCHAR);
                CREATE VIEW v AS SELECT id, s ILIKE p ESCAPE e, s NOT ILIKE p ESCAPE e, s ILIKE 'a[%%' ESCAPE '[' FROM t;""");
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                    (1, 'A[%b', 'a[[[%B', '['),
                    (2, 'A%bc', 'a[%%', '['),
                    (3, 'Axbc', 'a[%%', '['),
                    (4, 'A%b', 'aX%B', 'X'),
                    (5, 'axzb', 'ax%B', 'X'),
                    (6, 'a\\b', 'A\\B', '#'),
                    (7, NULL, 'a', '#'),
                    (8, 'a', NULL, '#'),
                    (9, 'a', 'a', NULL);""", """
                 id | ilike | not_ilike | constant
                -----------------------------------
                 1  | true  | false     | false
                 2  | true  | false     | true
                 3  | false | true      | false
                 4  | true  | false     | true
                 5  | true  | false     | false
                 6  | true  | false     | false
                 7  |NULL   |NULL       |NULL
                 8  |NULL   |NULL       | false
                 9  |NULL   |NULL       | false""");
    }

    @Test
    public void issue8505() {
        // Needs CALCITE-7969.  On Postgres, with t0 = (1, 2, 3) and t1 = (3), (100), (200),
        // the values of e are: 3, 200 for v0; 3 for v1; 3, 7, 8 for v2; none for v3
        String error = "Not yet implemented: It looks like the compiler could not decorrelate this query.";
        String tables = """
                CREATE TABLE t0 (a INT, b INT, c INT);
                CREATE TABLE t1 (x INT);
                """;
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v0 AS SELECT a, b, c, e
                FROM t0, UNNEST(ARRAY[c, (SELECT MAX(x) FROM t1)]) AS u (e);""", error);
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v1 AS SELECT a, b, c, e
                FROM t0, UNNEST(ARRAY[CASE WHEN 3 IN (SELECT x FROM t1) THEN c ELSE 0 END]) AS u (e);""", error);
        // The array uses the columns of a VALUES with a single row after optimizations
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v2 AS SELECT a, b, c, e
                FROM t0, UNNEST((SELECT ARRAY[c, y, z] FROM (VALUES (5, 6), (7, 8)) AS w (y, z) WHERE y = 7)) AS u (e);""",
                error);
        // The subquery that computes the array has a filter on an outer column
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v3 AS SELECT a, b, c, e
                FROM t0, UNNEST((SELECT ARRAY[c, y] FROM (SELECT 7 AS y) AS w WHERE a > 3)) AS u (e);""", error);
        // The compiler used to fail with "Index in row out of bounds", since the outer table has a single column
        this.statementsFailingInCompilation("""
                CREATE TABLE t0 (c INT);
                CREATE TABLE t1 (x INT);
                CREATE VIEW v AS SELECT c, e
                FROM t0, UNNEST(ARRAY[c, (SELECT MAX(x) FROM t1)]) AS u (e);""", error);
    }

    @Test
    public void issue8505supported() {
        // Validated on Postgres
        // The array uses no outer column
        var ccs = this.getCCS("""
                CREATE TABLE t0 (a INT);
                CREATE TABLE t1 (x INT);
                CREATE VIEW v AS SELECT a, e FROM t0, UNNEST(ARRAY[3 IN (SELECT x FROM t1)]) AS u (e);""");
        ccs.stepWeightOne("""
                INSERT INTO t0 VALUES (1), (5);
                INSERT INTO t1 VALUES (3), (100);""", """
                 a | e
                -------
                 1 | true
                 5 | true""");
        // This LogicalCorrelate remains in the optimized plan
        ccs = this.getCCS("""
                CREATE TABLE t0 (a INT, arr INT ARRAY);
                CREATE VIEW v AS SELECT a, e
                FROM t0, LATERAL (SELECT e FROM UNNEST(arr) AS u (e) WHERE e > t0.a) AS q;""");
        ccs.stepWeightOne("INSERT INTO t0 VALUES (1, ARRAY[0, 1, 2]), (5, ARRAY[4, 9]);", """
                 a | e
                -------
                 1 | 2
                 5 | 9""");
    }

    @Test
    public void lateralProjectionOverUnnest() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t0 (a INT, arr INT ARRAY);
                CREATE VIEW v AS SELECT a, d, f
                FROM t0, LATERAL (SELECT e + a AS d, a AS f FROM UNNEST(arr) AS u (e)) AS q;""");
        ccs.stepWeightOne("INSERT INTO t0 VALUES (10, ARRAY[1, 2]), (20, ARRAY[5, NULL]), (30, NULL);", """
                 a  | d  | f
                --------------
                 10 | 11 | 10
                 10 | 12 | 10
                 20 | 25 | 20
                 20 |NULL| 20""");
        ccs = this.getCCS("""
                CREATE TABLE t0 (a INT, b INT, arr INT ARRAY);
                CREATE VIEW v AS SELECT b, d, p
                FROM t0, LATERAL (
                    SELECT e * a + b AS d, o + b AS p FROM UNNEST(arr) WITH ORDINALITY AS u (e, o)) AS q;""");
        ccs.stepWeightOne("INSERT INTO t0 VALUES (10, 1, ARRAY[1, 2]), (20, 2, ARRAY[5, NULL]);", """
                 b | d   | p
                -------------
                 1 | 11  | 2
                 1 | 21  | 3
                 2 | 102 | 3
                 2 |NULL | 4""");
    }

    /** Check that the MAP operators only clone statics to produce constant columns:
     * they contain no casts, function calls, error handlers, arrays, or maps. */
    static void assertConstantsAreStatic(CompilerCircuit cc) {
        InnerVisitor computations = new InnerVisitor(cc.compiler) {
            @Override
            public VisitDecision preorder(DBSPStaticExpression expression) {
                return VisitDecision.STOP;
            }

            @Override
            public void postorder(DBSPApplyExpression expression) {
                Assert.fail("Computed for every row: " + expression);
            }

            @Override
            public void postorder(DBSPCastExpression expression) {
                Assert.fail("Computed for every row: " + expression);
            }

            @Override
            public void postorder(DBSPHandleErrorExpression expression) {
                Assert.fail("Computed for every row: " + expression);
            }

            @Override
            public void postorder(DBSPArrayExpression expression) {
                Assert.fail("Computed for every row: " + expression);
            }

            @Override
            public void postorder(DBSPMapExpression expression) {
                Assert.fail("Computed for every row: " + expression);
            }
        };
        int[] maps = new int[1];
        cc.visit(new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPMapOperator operator) {
                maps[0]++;
                computations.apply(operator.getFunction());
            }
        });
        Assert.assertNotEquals(0, maps[0]);
    }

    @Test
    public void issue8523() {
        var ccs = this.getCCS("""
                CREATE TYPE pt AS (x INT, y INT);
                CREATE TABLE t (a INT NOT NULL);
                CREATE VIEW v AS SELECT a,
                    CAST(PARSE_JSON('{"x": 1, "y": 2}')['x'] AS INT)
                        + CAST(PARSE_JSON('{"x": 1, "y": 2}')['y'] AS INT) AS s,
                    CASE WHEN a > 1 THEN CAST(PARSE_JSON('{"x": 1, "y": 2}')['x'] AS INT) * 10 ELSE 0 END AS c,
                    (CAST(PARSE_JSON('{"x": 1, "y": 2}') AS pt)).y AS p,
                    TRANSFORM(ARRAY[1, 2], x -> x + CAST(PARSE_JSON('{"x": 1, "y": 2}')['y'] AS INT)) AS l
                FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (1), (2);", """
                 a | s | c  | p | l
                --------------------------
                 1 | 3 |  0 | 2 | { 3, 4 }
                 2 | 3 | 10 | 2 | { 3, 4 }""");
        assertConstantsAreStatic(ccs);
    }

    @Test
    public void issue8524() {
        var ccs = this.getCCS("""
                CREATE TYPE pt AS (x INT, y INT);
                CREATE TABLE t (a INT NOT NULL);
                CREATE VIEW v AS SELECT a,
                    ARRAY[CAST(PARSE_JSON('1') AS INT), CAST(PARSE_JSON('2') AS INT)] AS arr,
                    MAP[1, CAST(PARSE_JSON('10') AS INT), 2, CAST(PARSE_JSON('20') AS INT)][a] AS m,
                    ST_DISTANCE(ST_POINT(CAST(PARSE_JSON('3') AS DOUBLE), 0e0), ST_POINT(0e0, 4e0)) AS d,
                    TO_JSON(CAST(CAST(PARSE_JSON('{"x": 1, "y": 2}') AS pt) AS VARIANT)) AS j,
                    TO_JSON(CAST(ARRAY[CAST(1 AS VARIANT), PARSE_JSON('2')] AS VARIANT)) AS e
                FROM t;""");
        ccs.stepWeightOne("INSERT INTO t VALUES (1), (2);", """
                 a | arr      | m  | d | j            | e
                -------------------------------------------
                 1 | { 1, 2 } | 10 | 5 | {"x":1,"y":2}| [1,2]
                 2 | { 1, 2 } | 20 | 5 | {"x":1,"y":2}| [1,2]""");
        assertConstantsAreStatic(ccs);
    }
}
