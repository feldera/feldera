package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPositiveOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceTableOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamDistinctOperator;
import org.dbsp.sqlCompiler.compiler.sql.quidem.ScottBaseTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuit;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

import java.util.Map;

/** End-to-end tests for SQL set operations: UNION, UNION ALL, INTERSECT, INTERSECT ALL, EXCEPT.
 * Some tests are from set-op.iq */
public class SetOpTests extends ScottBaseTests {
    @Test @Ignore("https://github.com/feldera/feldera/issues/6691")
    public void simplifyIntersect() {
        var ccs = this.getCCS("""
                CREATE TABLE tbl(x INT, y INT NOT NULL);
                
                CREATE MATERIALIZED VIEW v AS
                SELECT x, y FROM tbl
                INTERSECT
                SELECT 5, NULL;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            // This is simplified to an empty set
            @Override
            public void postorder(DBSPSimpleOperator operator) {
                Assert.assertTrue(
                        operator.is(DBSPConstantOperator.class)
                                || operator.is(DBSPSourceTableOperator.class)
                                || operator.is(DBSPSinkOperator.class));
            }
        });
    }

    @Test
    public void calciteIntersect() {
        this.qst("""
             -- Intersect all
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            intersect all
            (select x, y from (values (1, 'a'), (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 1 | a |
            | 1 | a |
            +---+---+
            (2 rows)

            -- Intersect
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            intersect
            (select x, y from (values (1, 'a'), (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 1 | a |
            +---+---+
            (1 row)

            -- Intersect all with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            intersect all
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +----+----+
            | X  | Y  |
            +----+----+
            |NULL|NULL|
            |NULL|NULL|
            +----+----+
            (2 rows)

            -- Intersect with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            intersect
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +----+----+
            | X  | Y  |
            +----+----+
            |NULL|NULL|
            +----+----+
            (1 row)""");
    }

    @Test
    public void calciteUnionTest() {
        this.qst("""
            -- Union all
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            union all
            (select x, y from (values (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 1 | a |
            | 1 | a |
            | 1 | a |
            | 2 | b |
            | 2 | c |
            | 3 | c |
            | 4 | x |
            +---+---+
            (7 rows)

            -- Union
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            union
            (select x, y from (values (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 1 | a |
            | 2 | b |
            | 2 | c |
            | 3 | c |
            | 4 | x |
            +---+---+
            (5 rows)

            -- Union all with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            union all
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +----+----+
            | X  | Y  |
            +----+----+
            |NULL|NULL|
            |NULL|NULL|
            |NULL|NULL|
            |NULL|NULL|
            |NULL|NULL|
            +----+----+
            (5 rows)

            -- Union with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            union
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +----+----+
            | X  | Y  |
            +----+----+
            |NULL|NULL|
            +----+----+
            (1 row)""");
    }

    @Test
    public void calciteExcept() {
        this.qst("""
            -- Except all
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            except all
            (select x, y from (values (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 1 | a |
            | 1 | a |
            | 2 | b |
            | 3 | c |
            +---+---+
            (4 rows)

            -- Except
            select * from
            (select x, y from (values (1, 'a'), (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')) as t(x, y))
            except
            (select x, y from (values (1, 'a'), (2, 'c'), (4, 'x')) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            | 2 | b |
            | 3 | c |
            +---+---+
            (2 rows)

            -- Except all with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            except all
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +----+----+
            | X  | Y  |
            +----+----+
            |NULL|NULL|
            +----+----+
            (1 row)

            -- Except with null value rows
            select * from
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1))), (cast(NULL as int), cast(NULL as varchar(1)))) as t(x, y))
            except
            (select x, y from (values (cast(NULL as int), cast(NULL as varchar(1))),
            (cast(NULL as int), cast(NULL as varchar(1)))) as t2(x, y));
            +---+---+
            | X | Y |
            +---+---+
            +---+---+
            (0 rows)""");
    }

    @Test
    public void calciteScottTests() {
        this.qst("""
            -- Parentheses at top level
            (select * from emp where deptno = 10
            union all
            select * from emp where job = 'CLERK')
            intersect
            select * from emp where job = 'CLERK';
            +-------+--------+-------+------+------------+---------+------+--------+
            | EMPNO | ENAME  | JOB   | MGR  | HIREDATE   | SAL     | COMM | DEPTNO |
            +-------+--------+-------+------+------------+---------+------+--------+
            |  7369 | SMITH  | CLERK | 7902 | 1980-12-17 |  800.00 |      |     20 |
            |  7876 | ADAMS  | CLERK | 7788 | 1987-05-23 | 1100.00 |      |     20 |
            |  7900 | JAMES  | CLERK | 7698 | 1981-12-03 |  950.00 |      |     30 |
            |  7934 | MILLER | CLERK | 7782 | 1982-01-23 | 1300.00 |      |     10 |
            +-------+--------+-------+------+------------+---------+------+--------+
            (4 rows)

            -- [CALCITE-6303] UNION with CTE(s) results in exception during query validation
            (SELECT 123)
            UNION
            (WITH t (col) AS (VALUES (456)) SELECT col FROM t);
            +--------+
            | EXPR$0 |
            +--------+
            |    123 |
            |    456 |
            +--------+
            (2 rows)

            -- [CALCITE-6955] PruneEmptyRules does not handle the all attribute of SetOp correctly
            select * from (values (10, 1), (30, 3), (30, 3)) as t (x, y)
            union
            select * from (values (20, 2)) as t (x, y) where x > 30;
            +----+---+
            | X  | Y |
            +----+---+
            | 10 | 1 |
            | 30 | 3 |
            +----+---+
            (2 rows)

            -- [CALCITE-6955] PruneEmptyRules does not handle the all attribute of SetOp correctly
            select * from (values (30, 3), (30, 3)) as t (x, y)
            except
            select * from (values (20, 2)) as t (x, y) where x > 30;
            +----+---+
            | X  | Y |
            +----+---+
            | 30 | 3 |
            +----+---+
            (1 row)

            -- [CALCITE-7429] Query with MINUS fails with "Unable to implement EnumerableMinus(all=[false])"
            SELECT deptno FROM dept WHERE deptno > 12
            EXCEPT
            SELECT deptno FROM emp e1 WHERE EXISTS (
                SELECT 1 FROM emp e2
                WHERE e2.comm = e1.comm);
            +--------+
            | DEPTNO |
            +--------+
            |     20 |
            |     40 |
            +--------+
            (2 rows)

            SELECT deptno FROM dept WHERE deptno > 12
            INTERSECT
            SELECT deptno FROM emp e1 WHERE EXISTS (
                SELECT 1 FROM emp e2
                WHERE e2.comm = e1.comm);
            +--------+
            | DEPTNO |
            +--------+
            |     30 |
            +--------+
            (1 row)""");
    }

    @Test
    public void testUnionBasic() {
        this.qst("""
                SELECT * FROM (VALUES (1), (2), (2)) AS T(x)
                UNION
                SELECT * FROM (VALUES (2), (3)) AS T(x);
                 x
                ---
                 1
                 2
                 3
                (3 rows)""");
    }

    @Test
    public void testUnionNull() {
        // NULL is treated as a distinct value in UNION (NOT DISTINCT FROM semantics).
        this.qst("""
                SELECT * FROM (VALUES (1), (CAST(NULL AS INT))) AS T(x)
                UNION
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (2)) AS T(x);
                 x
                ------
                 1
                 NULL
                 2
                (3 rows)""");
    }

    @Test
    public void testUnionMultiColumn() {
        this.qst("""
                SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (2, 'b')) AS T(x, s)
                UNION
                SELECT * FROM (VALUES (2, 'b'), (3, 'c')) AS T(x, s);
                 x | s
                ------
                 1 | a
                 2 | b
                 3 | c
                (3 rows)""");
    }

    @Test
    public void testUnionAllBasic() {
        // Duplicates are preserved.
        this.qst("""
                SELECT * FROM (VALUES (1), (2)) AS T(x)
                UNION ALL
                SELECT * FROM (VALUES (2), (3)) AS T(x);
                 x
                ---
                 1
                 2
                 2
                 3
                (4 rows)""");
    }

    @Test
    public void testUnionAllNull() {
        // Each NULL appears independently in the multiset.
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1)) AS T(x)
                UNION ALL
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1)) AS T(x);
                 x
                ------
                 NULL
                 1
                 NULL
                 1
                (4 rows)""");
    }

    @Test
    public void testIntersectBasic() {
        this.qst("""
                SELECT * FROM (VALUES (1), (2), (2)) AS T(x)
                INTERSECT
                SELECT * FROM (VALUES (2), (2), (3)) AS T(x);
                 x
                ---
                 2
                (1 row)""");
    }

    @Test
    public void testIntersectEmpty() {
        // No common values: result is empty.
        this.qst("""
                SELECT * FROM (VALUES (1), (2)) AS T(x)
                INTERSECT
                SELECT * FROM (VALUES (3), (4)) AS T(x);
                 x
                ---
                (0 rows)""");
    }

    @Test
    public void testIntersectNull() {
        // NULL IS NOT DISTINCT FROM NULL, so NULL is kept in the intersection.
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1)) AS T(x)
                INTERSECT
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (2)) AS T(x);
                 x
                ------
                 NULL
                (1 row)""");
    }

    @Test
    public void testIntersectNullExcluded() {
        // NULL only on the left side: not in the intersection.
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1)) AS T(x)
                INTERSECT
                SELECT * FROM (VALUES (2), (3)) AS T(x);
                 x
                ---
                (0 rows)""");
    }

    @Test
    public void testIntersectMultiField() {
        this.qst("""
                SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) AS T(x, y)
                INTERSECT
                SELECT * FROM (VALUES (1, 10), (2, 99), (4, 40)) AS T(x, y);
                 x | y
                -------
                 1 | 10
                (1 row)""");
    }

    @Test
    public void testIntersectAllBasic() {
        // A = {1, 2, 2}  B = {2, 2, 3}
        // Result = {2, 2}  (min(0,0)=0 for 1 and 3, min(2,2)=2 for 2)
        this.qst("""
                SELECT * FROM (VALUES (1), (2), (2)) AS T(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (2), (2), (3)) AS T(x);
                 x
                ---
                 2
                 2
                (2 rows)""");
    }

    @Test
    public void testIntersectAllMinCounts() {
        // A = {1, 1, 1}  B = {1, 1}
        // Result = {1, 1}  (min(3, 2) = 2)
        this.qst("""
                SELECT * FROM (VALUES (1), (1), (1)) AS T(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (1), (1)) AS T(x);
                 x
                ---
                 1
                 1
                (2 rows)""");
    }

    @Test
    public void testIntersectAllEmpty() {
        // No common values: result is empty.
        this.qst("""
                SELECT * FROM (VALUES (1), (2)) AS T(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (3), (4)) AS T(x);
                 x
                ---
                (0 rows)""");
    }

    @Test
    public void testIntersectAllNull() {
        // A = {NULL, NULL, 1}  B = {NULL, 1, 1}
        // Result = {NULL, 1}  (min(2,1)=1 for NULL, min(1,2)=1 for 1)
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)), (1)) AS T(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1), (1)) AS T(x);
                 x
                ------
                 NULL
                 1
                (2 rows)""");
    }

    @Test
    public void testIntersectAllNullBothSides() {
        // A = {NULL, NULL}  B = {NULL, NULL, NULL}
        // Result = {NULL, NULL}  (min(2, 3) = 2)
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT))) AS T(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)), (CAST(NULL AS INT))) AS T(x);
                 x
                ------
                 NULL
                 NULL
                (2 rows)""");
    }

    @Test
    public void testIntersectAllMultiColumn() {
        // A = {(1,'a')x2, (2,NULL)x1, (NULL,'c')x1}
        // B = {(1,'a')x1, (2,NULL)x2, (NULL,'c')x1}
        // Result: each value appears min(count_A, count_B) times:
        //   (1,'a'): min(2,1) = 1
        //   (2,NULL): min(1,2) = 1
        //   (NULL,'c'): min(1,1) = 1
        this.qst("""
                SELECT * FROM (VALUES (1, 'a'), (1, 'a'), (2, CAST(NULL AS VARCHAR)), (CAST(NULL AS INT), 'c')) AS T(x, s)
                INTERSECT ALL
                SELECT * FROM (VALUES (1, 'a'), (2, CAST(NULL AS VARCHAR)), (2, CAST(NULL AS VARCHAR)), (CAST(NULL AS INT), 'c')) AS T(x, s);
                 x    | s
                ----------
                 1    | a
                 2    |NULL
                NULL  | c
                (3 rows)""");
    }

    @Test
    public void testIntersectAllThreeWay() {
        // A = {1, 1, 2, 3}  B = {1, 2, 2}  C = {1, 1, 1, 2}
        // Result: 1 → min(2,1,3)=1;  2 → min(1,2,1)=1;  3 → min(1,0,0)=0
        this.qst("""
                SELECT * FROM (VALUES (1), (1), (2), (3)) AS A(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (1), (2), (2)) AS B(x)
                INTERSECT ALL
                SELECT * FROM (VALUES (1), (1), (1), (2)) AS C(x);
                 x
                ---
                 1
                 2
                (2 rows)""");
    }

    @Test
    public void testExceptBasic() {
        this.qst("""
                SELECT * FROM (VALUES (1), (2), (3)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (2), (4)) AS T(x);
                 x
                ---
                 1
                 3
                (2 rows)""");
    }

    @Test
    public void testExceptRemovesAllDuplicates() {
        // EXCEPT works on distinct values: all copies of 2 are removed.
        this.qst("""
                SELECT * FROM (VALUES (1), (2), (2)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (2)) AS T(x);
                 x
                ---
                 1
                (1 row)""");
    }

    @Test
    public void testExceptNull() {
        // NULL IS NOT DISTINCT FROM NULL: NULL on the right removes NULL from the left.
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1), (2)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (3)) AS T(x);
                 x
                ---
                 1
                 2
                (2 rows)""");
    }

    @Test
    public void testExceptNullKept() {
        // NULL only on the left: kept in the result.
        this.qst("""
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (1)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (2), (3)) AS T(x);
                 x
                ------
                 NULL
                 1
                (2 rows)""");
    }

    @Test
    public void testExceptNullExcluded() {
        // NULL only on the right: does not affect non-null left values.
        this.qst("""
                SELECT * FROM (VALUES (2), (3)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (CAST(NULL AS INT)), (3)) AS T(x);
                 x
                ---
                 2
                (1 row)""");
    }

    @Test
    public void testExceptEmpty() {
        // Right side contains all left values: result is empty.
        this.qst("""
                SELECT * FROM (VALUES (1), (2)) AS T(x)
                EXCEPT
                SELECT * FROM (VALUES (1), (2), (3)) AS T(x);
                 x
                ---
                (0 rows)""");
    }

    @Test
    public void testExceptMultiField() {
        // (1,10) is removed; (3,30) is kept because (3,99) does not match it.
        this.qst("""
                SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) AS T(x, y)
                EXCEPT
                SELECT * FROM (VALUES (1, 10), (3, 99)) AS T(x, y);
                 x | y
                -------
                 2 | 20
                 3 | 30
                (2 rows)""");
    }

    /** The row 0 is only in the table that EXCEPT subtracts, so the filter does not divide by 0.
     * Validated on Postgres */
    @Test
    public void testExceptFilter() {
        var ccs = this.getCCS("""
                CREATE TABLE t0(i INT);
                CREATE TABLE t1(i INT);
                CREATE VIEW v AS SELECT i FROM (SELECT i FROM t0 EXCEPT SELECT i FROM t1) WHERE 10 / i < 10;""");
        ccs.stepWeightOne("""
                INSERT INTO t0 VALUES (-1), (1), (2), (3);
                INSERT INTO t1 VALUES (0), (3);""", """
                 i
                ---
                 -1
                 2""");
    }

    /** Check that the circuit has one DISTINCT, and that the filters are before it */
    private void checkFiltersBeforeDistinct(String sql) {
        CompilerCircuit cc = this.getCC(sql);
        int[] distinct = { 0 };
        cc.visit(new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPStreamDistinctOperator operator) {
                distinct[0]++;
            }

            @Override
            public void postorder(DBSPDistinctOperator operator) {
                distinct[0]++;
            }

            @Override
            public void postorder(DBSPFilterOperator operator) {
                DBSPOperator input = operator.input().node();
                Assert.assertFalse(input.is(DBSPStreamDistinctOperator.class) || input.is(DBSPDistinctOperator.class));
            }
        });
        Assert.assertEquals(1, distinct[0]);
    }

    /** DISTINCT stores only the rows that pass the filters of all the views that read it */
    @Test
    public void testDistinctFilters() {
        this.checkFiltersBeforeDistinct("""
                CREATE TABLE t(a INT, b INT);
                CREATE LOCAL VIEW v0 AS SELECT DISTINCT a, b FROM t;
                CREATE LOCAL VIEW v1 AS SELECT * FROM v0 WHERE a > 5;
                CREATE VIEW v2 AS SELECT * FROM v1 WHERE b < 7;""");
        // The input of the last DISTINCT is an operator that the optimizer creates
        this.checkFiltersBeforeDistinct("""
                CREATE TABLE t(a INT, b INT);
                CREATE TABLE s(a INT, b INT);
                CREATE LOCAL VIEW v0 AS SELECT DISTINCT a, b FROM t;
                CREATE LOCAL VIEW v1 AS SELECT DISTINCT a, b FROM s;
                CREATE LOCAL VIEW v2 AS SELECT * FROM v0 UNION SELECT * FROM v1;
                CREATE VIEW v3 AS SELECT * FROM v2 WHERE a < 10;""");
        // The filter on NOW() is a window
        this.checkFiltersBeforeDistinct("""
                CREATE TABLE t(ts TIMESTAMP, a INT);
                CREATE LOCAL VIEW v0 AS SELECT DISTINCT a FROM t WHERE ts >= NOW() - INTERVAL 1 DAY;
                CREATE VIEW v1 AS SELECT * FROM v0 WHERE a < 10;""");
    }

    static void assertNoPositive(CompilerCircuit cc) {
        cc.visit(new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPPositiveOperator operator) {
                Assert.fail("Unexpected operator " + operator);
            }
        });
    }

    /** DISTINCT removes the rows with negative weights, so EXCEPT ALL does not need to.
     * Validated on Postgres */
    @Test
    public void issue8490() {
        var ccs = this.getCCS("""
                CREATE TABLE a(i INT);
                CREATE TABLE b(i INT);
                CREATE VIEW v AS SELECT DISTINCT i FROM (SELECT i FROM a EXCEPT ALL SELECT i FROM b);""");
        assertNoPositive(ccs);
        ccs.stepWeightOne("""
                INSERT INTO a VALUES (1), (1), (1), (2), (3);
                INSERT INTO b VALUES (1), (3), (3), (4);""", """
                 i
                ---
                 1
                 2""");
    }

    /** The row 0 is only in the table that EXCEPT ALL subtracts, so the filter does not divide by 0.
     * Validated on Postgres */
    @Test
    public void testDistinctExceptAllFilter() {
        var ccs = this.getCCS("""
                CREATE TABLE a(i INT);
                CREATE TABLE b(i INT);
                CREATE LOCAL VIEW w AS SELECT DISTINCT i FROM (SELECT i FROM a EXCEPT ALL SELECT i FROM b);
                CREATE VIEW v AS SELECT i FROM w WHERE 10 / i < 10;""");
        assertNoPositive(ccs);
        ccs.stepWeightOne("""
                INSERT INTO a VALUES (-1), (1), (2), (2), (3);
                INSERT INTO b VALUES (0), (3);""", """
                 i
                ---
                 -1
                 2""");
    }

    /** Only view d can read EXCEPT ALL without the positive operator.  In view p a row with a negative
     * weight could cancel a different row with the same i.  Validated on Postgres */
    @Test
    public void testPositiveIsNeeded() {
        var ccs = this.getCCS("""
                CREATE TABLE a(i INT, j INT);
                CREATE TABLE b(i INT, j INT);
                CREATE LOCAL VIEW e AS SELECT i, j FROM a EXCEPT ALL SELECT i, j FROM b;
                CREATE VIEW m AS SELECT i, j FROM e;
                CREATE VIEW d AS SELECT DISTINCT i, j FROM e;
                CREATE VIEW p AS SELECT DISTINCT i FROM e;
                CREATE VIEW x AS SELECT DISTINCT i, j FROM (SELECT i, j FROM a INTERSECT ALL SELECT i, j FROM b);""");
        ccs.stepMultiView("""
                INSERT INTO a VALUES (1, 1), (2, 2), (4, 4), (4, 4);
                INSERT INTO b VALUES (1, 1), (1, 1), (2, 3), (3, 3);""", Map.of("m", """
                 i | j | weight
                ----------------
                 2 | 2 | 1
                 4 | 4 | 2""", "d", """
                 i | j | weight
                ----------------
                 2 | 2 | 1
                 4 | 4 | 1""", "p", """
                 i | weight
                ------------
                 2 | 1
                 4 | 1""", "x", """
                 i | j | weight
                ----------------
                 1 | 1 | 1"""));
    }

    /** No row of t is NULL, so EXCEPT ALL subtracts nothing from the result of DISTINCT */
    @Test
    public void testExceptAllNothing() {
        CompilerCircuit cc = this.getCC("""
                CREATE TABLE t(i INT NOT NULL);
                CREATE VIEW v AS SELECT DISTINCT i FROM t EXCEPT ALL SELECT NULL;""");
        assertNoPositive(cc);
    }

    /**
     * Runs one INTERSECT or EXCEPT test over a two-INT-column table.
     * Each column of each input row is either 10 (non-null) or NULL,
     * controlled by the four boolean flags. Rows match iff every column
     * pair is IS NOT DISTINCT FROM equal, which reduces to string equality
     * since we only use two distinct values.
     */
    private void checkSetOpNullTwoInts(
            String op, boolean nullInFirst, boolean nullInSecond,
            boolean nullOnLeft,  boolean nullOnRight) {
        String lx = (nullOnLeft  && nullInFirst)  ? "CAST(NULL AS INT)" : "10";
        String ly = (nullOnLeft  && nullInSecond) ? "CAST(NULL AS INT)" : "10";
        String rx = (nullOnRight && nullInFirst)  ? "CAST(NULL AS INT)" : "10";
        String ry = (nullOnRight && nullInSecond) ? "CAST(NULL AS INT)" : "10";

        boolean rowsMatch = lx.equals(rx) && ly.equals(ry);
        boolean hasResult = op.equals("INTERSECT") == rowsMatch;

        String resultX = lx.contains("NULL") ? "NULL" : "10";
        String resultY = ly.contains("NULL") ? "NULL" : "10";

        String sql = "SELECT * FROM (VALUES (" + lx + ", " + ly + ")) AS T(x, y)\n"
                + op + "\n"
                + "SELECT * FROM (VALUES (" + rx + ", " + ry + ")) AS T(x, y)";

        String expected = hasResult
                ? " x | y\n---\n " + resultX + " | " + resultY + "\n(1 row)"
                : " x | y\n---\n(0 rows)";

        this.qst(sql + ";\n" + expected);
    }

    /** EXCEPT: all 16 combinations of which column(s) hold NULL and on which side. */
    @Test
    public void testExceptNullTwoInts() {
        for (boolean nullInFirst : new boolean[]{true, false}) {
            for (boolean nullInSecond : new boolean[]{true, false}) {
                for (boolean nullOnLeft : new boolean[]{true, false}) {
                    for (boolean nullOnRight : new boolean[]{true, false}) {
                        checkSetOpNullTwoInts("EXCEPT", nullInFirst, nullInSecond, nullOnLeft, nullOnRight);
                    }
                }
            }
        }
    }

    /** INTERSECT: all 16 combinations of which column(s) hold NULL and on which side. */
    @Test
    public void testIntersectNullTwoInts() {
        for (boolean nullInFirst : new boolean[]{true, false}) {
            for (boolean nullInSecond : new boolean[]{true, false}) {
                for (boolean nullOnLeft : new boolean[]{true, false}) {
                    for (boolean nullOnRight : new boolean[]{true, false}) {
                        checkSetOpNullTwoInts("INTERSECT", nullInFirst, nullInSecond, nullOnLeft, nullOnRight);
                    }
                }
            }
        }
    }
}
