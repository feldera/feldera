package org.dbsp.sqlCompiler.compiler.sql;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.sql.quidem.ScottBaseTests;
import org.dbsp.util.Linq;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class WindowTests extends ScottBaseTests {
    record PermutationTest(
            String[] aggregates,
            String fixedColumn,
            String[] headers,
            String[] fixedColumnValues,
            String[][] result) {
        List<String> generateAll() {
            List<List<Integer>> permutations = generatePermutations(this.headers.length);
            return Linq.map(permutations, this::generateTest);
        }

        String generateTest(List<Integer> permutation) {
            Assert.assertEquals(permutation.size(), aggregates.length);
            final String line = "+---------";

            StringBuilder test = new StringBuilder();
            test.append("SELECT ");
            for (int i : permutation) {
                test.append(this.aggregates[i]).append(",\n");
            }
            test.append(this.fixedColumn)
                    .append(" FROM emp;\n")
                    .append(line.repeat(6))
                    .append("+\n");
            for (int i : permutation) {
                test.append("| ")
                        .append(headers[i])
                        .append(" ");
            }
            test.append("| ").append(this.fixedColumn).append(" ");
            test.append("|\n")
                    .append(line.repeat(6))
                    .append("+\n");
            int rows = this.fixedColumnValues.length;
            for (int row = 0; row < rows; row++) {
                for (int i : permutation) {
                    String res = result[row][i];
                    test.append("| ").append(res).append(" ");
                }
                test.append("| ")
                        .append(this.fixedColumnValues[row])
                        .append(" |\n");
            }
            test.append(line.repeat(6))
                    .append("+\n");
            test.append("(").append(rows).append(" rows)\n");
            return test.toString();
        }
    }

    record QueriesAndOutput(
            String[] aggregates,
            String fixedColumn,
            String output) {
        PermutationTest createTest() {
            String[] rows = output.split("\n");
            Assert.assertTrue(rows.length >= 2);
            final int dataRows = rows.length - 2;
            String header = rows[0];
            String[] columns = header.substring(1).split("\\|");
            String[] headers = new String[columns.length - 1];

            Assert.assertEquals(headers.length, aggregates.length);
            int index = 0;
            for (String col : columns) {
                col = col.trim();
                if (col.equals(fixedColumn))
                    continue;
                headers[index] = col;
                index++;
            }

            String[][] result = new String[dataRows][headers.length];
            String[] fixedColumnValues = new String[dataRows];
            for (int i = 2; i < rows.length; i++) {
                String row = rows[i];
                String[] values = row.substring(1).split("\\|");
                Assert.assertEquals(columns.length, values.length);
                index = 0;
                for (int j = 0; j < columns.length; j++) {
                    String value = values[j].trim();
                    if (columns[j].trim().equals(this.fixedColumn)) {
                        fixedColumnValues[i-2] = value;
                    } else {
                        result[i-2][index] = value;
                        index++;
                    }
                }
            }
            return new PermutationTest(aggregates, fixedColumn, headers, fixedColumnValues, result);
        }
    }

    static final QueriesAndOutput q0 = new QueriesAndOutput(new String[]{
            "LEAD(sal, 1) OVER (PARTITION BY deptno ORDER BY sal DESC) AS next_highest",
            "SUM(sal) OVER (PARTITION BY deptno) AS total_by_dept",
            """
                MAX(sal) OVER (
                     PARTITION BY deptno
                     ORDER BY sal
                     RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING
                ) AS max_in_range""",
            "FIRST_VALUE(sal) OVER (PARTITION BY deptno ORDER BY sal DESC " +
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS high_in_dept"
    }, "empno", """
            | empno | next_highest | total_by_dept | max_in_range | high_in_dept |
            | ----- | ------------ | ------------- | -------------| ------------ |
            | 7369  |              | 10875.00      | 800.00       | 3000.00      |
            | 7499  | 1500.00      | 9400.00       | 1600.00      | 2850.00      |
            | 7521  | 1250.00      | 9400.00       | 1250.00      | 2850.00      |
            | 7566  | 1100.00      | 10875.00      | 2975.00      | 3000.00      |
            | 7654  | 950.00       | 9400.00       | 1250.00      | 2850.00      |
            | 7698  | 1600.00      | 9400.00       | 2850.00      | 2850.00      |
            | 7782  | 1300.00      | 8750.00       | 2450.00      | 5000.00      |
            | 7788  | 3000.00      | 10875.00      | 3000.00      | 3000.00      |
            | 7839  | 2450.00      | 8750.00       | 5000.00      | 5000.00      |
            | 7844  | 1250.00      | 9400.00       | 1500.00      | 2850.00      |
            | 7876  | 800.00       | 10875.00      | 1100.00      | 3000.00      |
            | 7900  |              | 9400.00       | 950.00       | 2850.00      |
            | 7902  | 2975.00      | 10875.00      | 3000.00      | 3000.00      |
            | 7934  |              | 8750.00       | 1300.00      | 5000.00      |""");

    static final QueriesAndOutput q1 = new QueriesAndOutput(new String[] {
            "SUM(sal) OVER (PARTITION BY deptno) AS total_by_dept",
            "LEAD(sal, 1) OVER (PARTITION BY deptno ORDER BY sal DESC) AS next_highest",
            "AVG(sal) OVER (PARTITION BY deptno) AS avg_by_dept",
            "LAG(sal, 1) OVER (PARTITION BY deptno ORDER BY sal DESC) AS prev_highest"
    }, "empno", """
            | empno | total_by_dept | next_highest | avg_by_dept | prev_highest |
            | ----- | ------------- | ------------ | ----------- | ------------ |
            | 7369  | 10875.00      |              | 2175.000000 | 1100.00      |
            | 7499  | 9400.00       | 1500.00      | 1566.666667 | 2850.00      |
            | 7521  | 9400.00       | 1250.00      | 1566.666667 | 1500.00      |
            | 7566  | 10875.00      | 1100.00      | 2175.000000 | 3000.00      |
            | 7654  | 9400.00       | 950.00       | 1566.666667 | 1250.00      |
            | 7698  | 9400.00       | 1600.00      | 1566.666667 |              |
            | 7782  | 8750.00       | 1300.00      | 2916.666667 | 5000.00      |
            | 7788  | 10875.00      | 3000.00      | 2175.000000 |              |
            | 7839  | 8750.00       | 2450.00      | 2916.666667 |              |
            | 7844  | 9400.00       | 1250.00      | 1566.666667 | 1600.00      |
            | 7876  | 10875.00      | 800.00       | 2175.000000 | 2975.00      |
            | 7900  | 9400.00       |              | 1566.666667 | 1250.00      |
            | 7902  | 10875.00      | 2975.00      | 2175.000000 | 3000.00      |
            | 7934  | 8750.00       |              | 2916.666667 | 2450.00      |""");

    @Test
    public void testQ0() {
        PermutationTest test = q0.createTest();
        List<String> permutations = test.generateAll();
        for (var t : permutations) {
            this.qst(t, TestOptimizations.Optimized);
        }
    }

    @Test
    public void testQ1() {
        PermutationTest test = q1.createTest();
        List<String> permutations = test.generateAll();
        for (var t : permutations) {
            this.qst(t, TestOptimizations.Optimized);
        }
    }

    static List<List<Integer>> generatePermutations(int size) {
        List<Integer> nums = new ArrayList<>();
        for (int i = 0; i < size; i++)
            nums.add(i);
        List<List<Integer>> result = new ArrayList<>();
        backtrack(nums, new ArrayList<>(), result);
        return result;
    }

    static void backtrack(List<Integer> nums, List<Integer> tempList, List<List<Integer>> result) {
        if (tempList.size() == nums.size()) {
            result.add(new ArrayList<>(tempList));
        } else {
            for (int i = 0; i < nums.size(); i++) {
                if (tempList.contains(nums.get(i))) continue;
                tempList.add(nums.get(i));
                backtrack(nums, tempList, result);
                tempList.remove(tempList.size() - 1);
            }
        }
    }

    @Test
    public void issue3769() {
        // Validated on postgres
        String preamble = """
                CREATE TABLE T (
                    account_id VARCHAR NOT NULL,
                    event_timestamp TIMESTAMP NOT NULL,
                    runtime_elapsed_msecs INTEGER NOT NULL
                );
                
                CREATE VIEW pipeline_runtime_by_day AS
                WITH ranked_events AS (
                SELECT""";
        String[] aggregates = new String[] {
                "account_id", """
                LAG(runtime_elapsed_msecs) OVER (
                    PARTITION BY account_id
                    ORDER BY event_timestamp
                ) AS daily_runtime_increment""", """
                ROW_NUMBER() OVER (
                    PARTITION BY account_id
                    ORDER BY event_timestamp DESC
                ) AS event_rank"""
        };
        String tail = """
                  FROM T
                ),
                daily_increments AS (
                    SELECT daily_runtime_increment, account_id
                    FROM ranked_events
                    WHERE event_rank = 1
                )
                SELECT daily_runtime_increment, account_id FROM daily_increments;""";

        for (var l: generatePermutations(3)) {
            String query = preamble;
            query += " " + aggregates[l.get(0)] + ", " + aggregates[l.get(1)] + ", " + aggregates[l.get(2)];
            query += tail;

            var ccs = this.getCCS(query);
            ccs.stepWeightOne("""
                INSERT INTO T VALUES('00', '2020-01-01 00:00:00', 100);
                INSERT INTO T VALUES('00', '2020-01-01 00:10:00', 110);""", """
                 daily_runtime_increment | account_id
                --------------------------------------
                 100                     | 00""");
            ccs.stepWeightOne("""
                INSERT INTO T VALUES('01', '2020-01-01 00:00:00', 200);
                INSERT INTO T VALUES('01', '2020-01-01 00:10:00', 210);""", """
                 daily_runtime_increment | account_id
                --------------------------------------
                 200                     | 01""");
        }
    }

    @Test
    public void testRank() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, RANK() OVER (ORDER BY x) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1), (2), (3)", """
                 x | rank
                ----------
                 1 | 1
                 2 | 2
                 3 | 3""");
        ccs.step("INSERT INTO t1 VALUES (10), (10), (20)", """
                 x | rank | weight
                -------------------
                 10 | 1 | 2
                 20 | 3 | 1""");
        // Multiple ties
        ccs.step("INSERT INTO t1 VALUES (5), (5), (5), (7), (7), (9)", """
                 x | rank | weight
                -------------------
                 5 | 1 | 3
                 7 | 4 | 2
                 9 | 6 | 1""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, DENSE_RANK() OVER (ORDER BY x) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1), (2), (3)", """
                 x | rank
                ----------
                 1 | 1
                 2 | 2
                 3 | 3""");
        ccs.step("INSERT INTO t1 VALUES (10), (10), (20)", """
                 x | rank | weight
                -------------------
                 10 | 1 | 2
                 20 | 2 | 1""");
        // Multiple ties
        ccs.step("INSERT INTO t1 VALUES (5), (5), (5), (7), (7), (9)", """
                 x | rank | weight
                -------------------
                 5 | 1 | 3
                 7 | 2 | 2
                 9 | 3 | 1""");
    }

    @Test
    public void testRankDescending() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, RANK() OVER (ORDER BY x DESC) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (100), (50), (50), (10)", """
                 x | rank
                ----------
                 100 | 1
                 50  | 2
                 50  | 2
                 10  | 4""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, DENSE_RANK() OVER (ORDER BY x DESC) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (100), (50), (50), (10)", """
                 x | rank
                ----------
                 100 | 1
                 50  | 2
                 50  | 2
                 10  | 3""");
    }

    @Test
    public void testRankGroup() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (grp VARCHAR, x INT);
                CREATE VIEW V AS SELECT grp, x, RANK() OVER (PARTITION BY grp ORDER BY x) AS r
                FROM t1;""").withStringTrim();
        ccs.stepWeightOne("INSERT INTO t1 VALUES ('A', 1), ('A', 1), ('A', 2), ('B', 5), ('B', 5), ('B', 5)", """
                 grp | x | rank
                ----------------
                 A   | 1 | 1
                 A   | 1 | 1
                 A   | 2 | 3
                 B   | 5 | 1
                 B   | 5 | 1
                 B   | 5 | 1""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (grp VARCHAR, x INT);
                CREATE VIEW V AS SELECT grp, x, DENSE_RANK() OVER (PARTITION BY grp ORDER BY x) AS r
                FROM t1;""").withStringTrim();
        ccs.stepWeightOne("INSERT INTO t1 VALUES ('A', 1), ('A', 1), ('A', 2), ('B', 5), ('B', 5), ('B', 5)", """
                 grp | x | rank
                ----------------
                 A   | 1 | 1
                 A   | 1 | 1
                 A   | 2 | 2
                 B   | 5 | 1
                 B   | 5 | 1
                 B   | 5 | 1""");
    }

    @Test
    public void testRankNull() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, RANK() OVER (ORDER BY x) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (NULL), (1), (1), (2)", """
                 x | rank
                ----------
                   | 1
                 1 | 2
                 1 | 2
                 2 | 4""");
        ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, RANK() OVER (ORDER BY x NULLS LAST) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (NULL), (1), (1), (2)", """
                 x | rank
                ----------
                 1 | 1
                 1 | 1
                 2 | 3
                   | 4""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, DENSE_RANK() OVER (ORDER BY x) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (NULL), (1), (1), (2)", """
                 x | rank
                ----------
                   | 1
                 1 | 2
                 1 | 2
                 2 | 3""");
        ccs = this.getCCS("""
                CREATE TABLE t1 (x INT);
                CREATE VIEW V AS SELECT x, DENSE_RANK() OVER (ORDER BY x NULLS LAST) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (NULL), (1), (1), (2)", """
                 x | rank
                ----------
                 1 | 1
                 1 | 1
                 2 | 2
                   | 3""");
    }

    @Test
    public void testNoTies() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (id INT, x INT);
                CREATE VIEW V AS SELECT id, x, RANK() OVER (ORDER BY x, id) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1, 10), (2, 10), (3, 10)", """
                 id | x | rank
                ---------------
                  1 | 10 | 1
                  2 | 10 | 2
                  3 | 10 | 3""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (id INT, x INT);
                CREATE VIEW V AS SELECT id, x, DENSE_RANK() OVER (ORDER BY x, id) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1, 10), (2, 10), (3, 10)", """
                 id | x | rank
                ---------------
                  1 | 10 | 1
                  2 | 10 | 2
                  3 | 10 | 3""");
    }

    @Test
    public void testMixSort() {
        var ccs = this.getCCS("""
                CREATE TABLE t1 (a INT, b INT);
                CREATE VIEW V AS SELECT a, b, RANK() OVER (ORDER BY a ASC, b DESC) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1, 9), (1, 5), (1, 5), (2, 1)", """
                 a | b | rank
                ---------------
                 1 | 9 | 1
                 1 | 5 | 2
                 1 | 5 | 2
                 2 | 1 | 4""");

        ccs = this.getCCS("""
                CREATE TABLE t1 (a INT, b INT);
                CREATE VIEW V AS SELECT a, b, DENSE_RANK() OVER (ORDER BY a ASC, b DESC) AS r
                FROM t1;""");
        ccs.stepWeightOne("INSERT INTO t1 VALUES (1, 9), (1, 5), (1, 5), (2, 1)", """
                 a | b | rank
                ---------------
                 1 | 9 | 1
                 1 | 5 | 2
                 1 | 5 | 2
                 2 | 1 | 3""");
    }

    @Test
    public void testMultiple() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t_multi (
                    grp VARCHAR,
                    score INT,
                    ts   INT
                );
                CREATE VIEW V AS SELECT
                    grp,
                    score,
                    ts,
                    RANK()        OVER (PARTITION BY grp ORDER BY score DESC) AS r_rank,
                    DENSE_RANK()  OVER (PARTITION BY grp ORDER BY score DESC) AS r_dense
                FROM t_multi
                ORDER BY grp, score DESC, ts;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO t_multi VALUES
                    ('A', 10, 1),
                    ('A', 10, 2),
                    ('A', 20, 3),
                    ('A', 20, 4),
                    ('A', 30, 5),
                
                    ('B', 5,  1),
                    ('B', 5,  2),
                    ('B', 7,  3),
                    ('B', 9,  4),
                    ('B', 9,  5);""", """
                 grp | score | ts | rank | dense
                ---------------------------------
                 A   | 30    | 5  | 1    | 1
                 A   | 20    | 3  | 2    | 2
                 A   | 20    | 4  | 2    | 2
                 A   | 10    | 1  | 4    | 3
                 A   | 10    | 2  | 4    | 3
                 B   | 9     | 4  | 1    | 1
                 B   | 9     | 5  | 1    | 1
                 B   | 7     | 3  | 3    | 2
                 B   | 5     | 1  | 4    | 3
                 B   | 5     | 2  | 4    | 3""");
    }

    @Test
    public void testMultipleTopK() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t_multi (
                    grp VARCHAR,
                    score INT,
                    ts   INT
                );
                CREATE VIEW V AS
                WITH ranked AS (
                    SELECT
                        grp,
                        score,
                        ts,
                        RANK() OVER (ORDER BY score DESC) AS rnk
                    FROM t_multi
                )
                SELECT *
                FROM ranked
                WHERE rnk <= 3
                ORDER BY rnk, score DESC, ts;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO t_multi VALUES
                    ('A', 10, 1),
                    ('A', 10, 2),
                    ('A', 20, 3),
                    ('A', 20, 4),
                    ('A', 30, 5),
                
                    ('B', 5,  1),
                    ('B', 5,  2),
                    ('B', 7,  3),
                    ('B', 9,  4),
                    ('B', 9,  5);""", """
                 grp | score | ts | rank
                --------------------------
                 A   | 30    | 5  | 1
                 A   | 20    | 3  | 2
                 A   | 20    | 4  | 2""");
    }

    @Test
    public void testTwoTopKRank() {
        // Validated on postgres.
        var ccs = this.getCCS("""
                CREATE TABLE T (
                    id    VARCHAR,
                    score INT,
                    ts    INT
                );
                CREATE VIEW V AS WITH ranked AS (
                    SELECT
                        id,
                        score,
                        ts,
                
                        RANK() OVER (ORDER BY score DESC) AS rnk_score,
                        RANK() OVER (ORDER BY ts    DESC) AS rnk_recent
                    FROM t
                )
                SELECT * FROM ranked;""").withStringTrim();
        // no filtering first
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                    ('a', 100, 10),
                    ('b', 95,  20),
                    ('c', 95,  30),
                    ('d', 80,  40),
                    ('e', 70,  50),
                    ('f', 60,  60),
                    ('g',100,  60);
                """, """
                 id | score | ts | rnk_score | rnk_recent
                -------------------------------------------
                 g  | 100   | 60 | 1         | 1
                 a  | 100   | 10 | 1         | 7
                 c  | 95    | 30 | 3         | 5
                 b  | 95    | 20 | 3         | 6
                 d  | 80    | 40 | 5         | 4
                 e  | 70    | 50 | 6         | 3
                 f  | 60    | 60 | 7         | 1""");

        ccs = this.getCCS("""
                CREATE TABLE T (
                    id    STRING,
                    score INT,
                    ts    INT
                );
                CREATE VIEW V AS WITH ranked AS (
                    SELECT
                        id,
                        score,
                        ts,
                
                        RANK() OVER (ORDER BY score DESC) AS rnk_score,
                        RANK() OVER (ORDER BY ts    DESC) AS rnk_recent
                    FROM t
                )
                SELECT * FROM ranked
                WHERE (rnk_score <= 3) AND (rnk_recent <= 2);""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                    ('a', 100, 10),
                    ('b', 95,  20),
                    ('c', 95,  30),
                    ('d', 80,  40),
                    ('e', 70,  50),
                    ('f', 60,  60),
                    ('g',100,  60);
                """, """
                 id | score | ts | rnk_score | rnk_recent
                -------------------------------------------
                 g  | 100   | 60 | 1         | 1""");
    }

    @Test
    public void testDifferentPartitionsRank() {
        // Validated on postgres.
        var ccs = this.getCCS("""
                CREATE TABLE T (
                    id    VARCHAR,
                    score INT,
                    ts    INT
                );
                CREATE VIEW V AS WITH ranked AS (
                    SELECT
                        id,
                        score,
                        ts,
                
                        RANK() OVER (PARTITION BY ID ORDER BY score DESC, ts) AS rnk_score,
                        RANK() OVER (PARTITION BY score ORDER BY ts DESC, id) AS rnk_recent
                    FROM t
                )
                SELECT * FROM ranked;""").withStringTrim();
        // no filtering first
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                    ('a', 100, 10),
                    ('b', 95,  20),
                    ('c', 95,  30),
                    ('d', 80,  40),
                    ('e', 70,  50),
                    ('f', 60,  60),
                    ('g',100,  60);
                """, """
                 id | score | ts | rnk_score | rnk_recent
                -------------------------------------------
                 g  | 100   | 60 | 1         | 1
                 a  | 100   | 10 | 1         | 2
                 c  | 95    | 30 | 1         | 1
                 b  | 95    | 20 | 1         | 2
                 d  | 80    | 40 | 1         | 1
                 e  | 70    | 50 | 1         | 1
                 f  | 60    | 60 | 1         | 1""");
        }

    @Test
    public void rowsFrameTests() {
        // Validated on Postgres.
        this.qst("""
                SELECT empno, SUM(sal) OVER (
                    PARTITION BY deptno ORDER BY empno
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s
                FROM emp;
                 empno | s
                ------------------
                 7369 | 800.00
                 7499 | 1600.00
                 7521 | 2850.00
                 7566 | 3775.00
                 7654 | 4100.00
                 7698 | 5350.00
                 7782 | 2450.00
                 7788 | 6775.00
                 7839 | 7450.00
                 7844 | 5600.00
                 7876 | 7075.00
                 7900 | 5300.00
                 7902 | 7100.00
                 7934 | 8750.00
                (14 rows)

                SELECT empno, MIN(sal) OVER (
                    PARTITION BY deptno ORDER BY sal DESC, empno
                    ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS m
                FROM emp;
                 empno | m
                ------------------
                 7369 |
                 7499 | 1250.00
                 7521 | 950.00
                 7566 | 800.00
                 7654 | 950.00
                 7698 | 1500.00
                 7782 | 1300.00
                 7788 | 2975.00
                 7839 | 1300.00
                 7844 | 1250.00
                 7876 | 800.00
                 7900 |
                 7902 | 1100.00
                 7934 |
                (14 rows)

                SELECT empno, COUNT(*) OVER (
                    PARTITION BY deptno ORDER BY empno
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c
                FROM emp;
                 empno | c
                ------------------
                 7369 | 5
                 7499 | 6
                 7521 | 6
                 7566 | 5
                 7654 | 6
                 7698 | 6
                 7782 | 3
                 7788 | 5
                 7839 | 3
                 7844 | 6
                 7876 | 5
                 7900 | 6
                 7902 | 5
                 7934 | 3
                (14 rows)

                SELECT empno,
                    SUM(sal) OVER (PARTITION BY deptno ORDER BY empno ROWS UNBOUNDED PRECEDING) AS s,
                    FIRST_VALUE(sal) OVER (PARTITION BY deptno ORDER BY empno ROWS UNBOUNDED PRECEDING) AS f
                FROM emp;
                 empno | s       | f
                --------------------------
                 7369 | 800.00   | 800.00
                 7499 | 1600.00  | 1600.00
                 7521 | 2850.00  | 1600.00
                 7566 | 3775.00  | 800.00
                 7654 | 4100.00  | 1600.00
                 7698 | 6950.00  | 1600.00
                 7782 | 2450.00  | 2450.00
                 7788 | 6775.00  | 800.00
                 7839 | 7450.00  | 2450.00
                 7844 | 8450.00  | 1600.00
                 7876 | 7875.00  | 800.00
                 7900 | 9400.00  | 1600.00
                 7902 | 10875.00 | 800.00
                 7934 | 8750.00  | 2450.00
                (14 rows)

                SELECT empno,
                    ROW_NUMBER() OVER (PARTITION BY deptno ORDER BY empno) AS r,
                    SUM(sal) OVER (PARTITION BY deptno ORDER BY empno ROWS UNBOUNDED PRECEDING) AS s
                FROM emp;
                 empno | r | s
                ------------------
                 7369 | 1 | 800.00
                 7499 | 1 | 1600.00
                 7521 | 2 | 2850.00
                 7566 | 2 | 3775.00
                 7654 | 3 | 4100.00
                 7698 | 4 | 6950.00
                 7782 | 1 | 2450.00
                 7788 | 3 | 6775.00
                 7839 | 2 | 7450.00
                 7844 | 5 | 8450.00
                 7876 | 4 | 7875.00
                 7900 | 6 | 9400.00
                 7902 | 5 | 10875.00
                 7934 | 3 | 8750.00
                (14 rows)

                SELECT COUNT(*) OVER (
                    PARTITION BY deptno
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS c
                FROM emp;
                 c
                ----
                 1
                 1
                 1
                 2
                 2
                 2
                 3
                 3
                 3
                 3
                 3
                 3
                 3
                 3
                (14 rows)""");
    }

    /** LEAD and LAG with default values supplied as casts of literals;
     * LAG and LEAD reject a default value that is not a window constant. */
    @Test
    public void issue7388() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id BIGINT, grp BIGINT, ord_col DATE, val DECIMAL(10,2));
                CREATE VIEW v AS SELECT id,
                    SUM(val) OVER (PARTITION BY grp ORDER BY ord_col ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS rolling_sum,
                    LEAD(ord_col, 1, CAST('9999-12-31' AS DATE)) OVER (PARTITION BY grp ORDER BY ord_col ASC) AS next_date,
                    LAG(ord_col, 1, CAST('0001-01-01' AS DATE)) OVER (PARTITION BY grp ORDER BY ord_col) AS prev_date,
                    LAG(CAST(ord_col AS TIMESTAMP), 1, CAST('2000-01-01 00:00:00' AS TIMESTAMP))
                        OVER (PARTITION BY grp ORDER BY ord_col) AS prev_ts
                FROM t;""");
        ccs.stepWeightOne("""
                INSERT INTO t VALUES
                    (1, 1, '2024-01-01', 10.00),
                    (2, 1, '2024-02-01', 20.00),
                    (3, 1, '2024-03-01', 30.00),
                    (4, 1, '2024-04-01', 40.00),
                    (5, 1, '2024-05-01', 50.00),
                    (6, 2, '2024-01-15', 5.50),
                    (7, 2, '2024-02-15', NULL);""", """
                 id | rolling_sum | next_date  | prev_date  | prev_ts
                ---------------------------------------------------------------------
                 1  | 10.00       | 2024-02-01 | 0001-01-01 | 2000-01-01 00:00:00
                 2  | 30.00       | 2024-03-01 | 2024-01-01 | 2024-01-01 00:00:00
                 3  | 60.00       | 2024-04-01 | 2024-02-01 | 2024-02-01 00:00:00
                 4  | 100.00      | 2024-05-01 | 2024-03-01 | 2024-03-01 00:00:00
                 5  | 140.00      | 9999-12-31 | 2024-04-01 | 2024-04-01 00:00:00
                 6  | 5.50        | 2024-02-15 | 0001-01-01 | 2000-01-01 00:00:00
                 7  | 5.50        | 9999-12-31 | 2024-01-15 | 2024-01-15 00:00:00""");
        this.statementsFailingInCompilation("""
                CREATE TABLE t (id BIGINT, grp BIGINT, ord_col DATE, val DECIMAL(10,2));
                CREATE VIEW v AS SELECT id,
                    LEAD(val, 1, val) OVER (PARTITION BY grp ORDER BY ord_col) AS next_val
                FROM t;""", """
                While compiling:
                   49|CREATE VIEW v AS SELECT id,
                   50|    LEAD(val, 1, val) OVER (PARTITION BY grp ORDER BY ord_col) AS next_val
                   51|FROM t;
                error: Not yet implemented: 'LEAD' with a default value that is not a constant
                This is tracked by issue https://github.com/feldera/feldera/issues/7392""");
    }

    /** Issue 7337: DISTINCT in a window aggregate is rejected. */
    @Test
    public void distinctWindowAggregateRejected() {
        String program = """
                CREATE TABLE T (
                    p0 VARCHAR NOT NULL,
                    ts TIMESTAMP NOT NULL,
                    p1 VARCHAR
                );

                CREATE VIEW V AS
                SELECT
                    COUNT(DISTINCT p1) OVER w AS dp
                FROM T
                WINDOW w AS (
                    PARTITION BY p0
                    ORDER BY ts
                    RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
                );""";
        this.statementsFailingInCompilation(program, """
                56:5: error: Not supported: Window aggregates do not support DISTINCT.
                See https://docs.feldera.com/sql/unsupported-operations#distinct-in-window-aggregates
                   56|    COUNT(DISTINCT p1) OVER w AS dp
                          ^^^^^^^^^^^^^^^^^^""");
        // Compilation stops at the unsupported construct, so it is the only error,
        // even with an index on the rejected view, a view that reads it, and a valid view
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.throwOnError = false;
        compiler.submitStatementsForCompilation(program + """
                
                CREATE INDEX IV ON V(dp);
                CREATE VIEW W AS SELECT * FROM V WHERE dp > 1;
                CREATE VIEW X AS SELECT p0 FROM T;
                CREATE INDEX IX ON X(p0);""");
        compiler.getFinalCircuit(true);
        Assert.assertEquals(compiler.messages.toString(), 1, compiler.messages.errorCount());
        Assert.assertTrue(compiler.messages.toString(),
                compiler.messages.toString().contains("Window aggregates do not support DISTINCT"));
        // Calcite expands SUM into SUM0 and COUNT; the error marks the SUM call
        this.statementsFailingInCompilation("""
                CREATE TABLE T (p INT NOT NULL, x INT);
                CREATE VIEW V AS SELECT p, SUM(DISTINCT x) OVER (PARTITION BY p) AS s FROM T;""", """
                49:28: error: Not supported: Window aggregates do not support DISTINCT.
                See https://docs.feldera.com/sql/unsupported-operations#distinct-in-window-aggregates
                   48|CREATE TABLE T (p INT NOT NULL, x INT);
                   49|CREATE VIEW V AS SELECT p, SUM(DISTINCT x) OVER (PARTITION BY p) AS s FROM T;
                                                 ^^^^^^^^^^^^^^^""");
        // DISTINCT does not change the result of these aggregates
        this.getCC("""
                CREATE TABLE T (p INT NOT NULL, ts INT NOT NULL, x INT, b BOOLEAN);
                CREATE VIEW V AS SELECT
                  MIN(DISTINCT x) OVER w, MAX(DISTINCT x) OVER w,
                  BIT_AND(DISTINCT x) OVER w, BIT_OR(DISTINCT x) OVER w,
                  EVERY(DISTINCT b) OVER w, SOME(DISTINCT b) OVER w,
                  BOOL_AND(DISTINCT b) OVER w, BOOL_OR(DISTINCT b) OVER w,
                  LOGICAL_AND(DISTINCT b) OVER w, LOGICAL_OR(DISTINCT b) OVER w
                FROM T
                WINDOW w AS (PARTITION BY p ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW);""");
    }

    /** Bitwise aggregates in windows whose frames merge partial results, some of them NULL.
     * Integer results validated on Postgres */
    @Test
    public void bitAggregates() {
        var ccs = this.getCCS("""
                CREATE TABLE s (t INT NOT NULL, x INT);
                CREATE VIEW v AS
                SELECT t, BIT_AND(x) OVER w AS a, BIT_OR(x) OVER w AS o, BIT_XOR(x) OVER w AS x
                FROM s
                WINDOW w AS (ORDER BY t ROWS BETWEEN 2 PRECEDING AND CURRENT ROW);""");
        ccs.stepWeightOne("INSERT INTO s VALUES (1, NULL), (2, 12), (3, NULL), (4, 10), (5, 6), (6, NULL), (7, 3);", """
                 t | a  | o  | x
                -----------------
                 1 |NULL|NULL|NULL
                 2 | 12 | 12 | 12
                 3 | 12 | 12 | 12
                 4 | 8  | 14 | 6
                 5 | 2  | 14 | 12
                 6 | 2  | 14 | 12
                 7 | 2  | 7  | 5""");

        ccs = this.getCCS("""
                CREATE TABLE s (t INT NOT NULL, b BINARY(1));
                CREATE VIEW v AS
                SELECT t, TO_HEX(BIT_AND(b) OVER w) AS a, TO_HEX(BIT_OR(b) OVER w) AS o,
                       TO_HEX(BIT_XOR(b) OVER w) AS x
                FROM s
                WINDOW w AS (ORDER BY t ROWS BETWEEN 2 PRECEDING AND CURRENT ROW);""").withStringTrim();
        ccs.stepWeightOne("INSERT INTO s VALUES (1, x'12'), (2, NULL), (3, x'21'), (4, x'30');", """
                 t | a  | o  | x
                -----------------
                 1 | 12 | 12 | 12
                 2 | 12 | 12 | 12
                 3 | 00 | 33 | 33
                 4 | 20 | 31 | 11""");
    }

    /** Bitwise aggregates of binary values whose lengths differ only between frames */
    @Test
    public void issue8580() {
        // Validated on Postgres, using bit strings
        var ccs = this.getCCS("""
                CREATE TABLE t (g INT, x VARBINARY, n INT NOT NULL);
                CREATE VIEW with_current AS
                SELECT g, n, TO_HEX(BIT_AND(x) OVER w) AS a, TO_HEX(BIT_OR(x) OVER w) AS o, TO_HEX(BIT_XOR(x) OVER w) AS x
                FROM t WHERE g = 1
                WINDOW w AS (PARTITION BY g ORDER BY n RANGE BETWEEN 1 PRECEDING AND CURRENT ROW);
                -- No frame contains the rows of g = 2, which have the same n
                CREATE VIEW before_current AS
                SELECT g, n, TO_HEX(BIT_AND(x) OVER w) AS a, TO_HEX(BIT_OR(x) OVER w) AS o, TO_HEX(BIT_XOR(x) OVER w) AS x
                FROM t
                WINDOW w AS (PARTITION BY g ORDER BY n RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING);""").withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO t VALUES (1, x'03', 0), (1, x'06', 1), (1, NULL, 2), (1, x'0305', 5), (1, x'0604', 6), (1, x'07', 9),
                (2, x'01', 3), (2, x'0102', 3);""", Map.of("with_current", """
                 g | n | a    | o    | x    | weight
                -------------------------------------
                 1 | 0 | 03   | 03   | 03   | 1
                 1 | 1 | 02   | 07   | 05   | 1
                 1 | 2 | 06   | 06   | 06   | 1
                 1 | 5 | 0305 | 0305 | 0305 | 1
                 1 | 6 | 0204 | 0705 | 0501 | 1
                 1 | 9 | 07   | 07   | 07   | 1""", "before_current", """
                 g | n | a    | o    | x    | weight
                -------------------------------------
                 1 | 0 |NULL  |NULL  |NULL  | 1
                 1 | 1 | 03   | 03   | 03   | 1
                 1 | 2 | 02   | 07   | 05   | 1
                 1 | 5 |NULL  |NULL  |NULL  | 1
                 1 | 6 | 0305 | 0305 | 0305 | 1
                 1 | 9 |NULL  |NULL  |NULL  | 1
                 2 | 3 |NULL  |NULL  |NULL  | 2"""));
    }

    /** Bitwise aggregates of binary values with different lengths in one group or in one frame fail */
    @Test
    public void binaryLengths() {
        for (String query : List.of(
                "SELECT BIT_AND(x) FROM t",
                "SELECT BIT_OR(x) OVER (ORDER BY n RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t")) {
            DBSPCompiler compiler = this.testCompiler();
            compiler.submitStatementsForCompilation(
                    "CREATE TABLE t (x VARBINARY, n INT NOT NULL); CREATE VIEW v AS " + query);
            this.runtimeFail(compiler, "INSERT INTO t VALUES (x'01', 0), (x'0102', 1);",
                    "Cannot operate on BINARY objects of different sizes 1 and 2");
        }
    }

    /** DISTINCT in a window aggregate is rejected also when FILTER, IGNORE NULLS, or RESPECT NULLS follows the aggregate */
    @Test
    public void issue8568() {
        for (String call : List.of(
                "SUM(DISTINCT x) FILTER (WHERE x > 10)",
                "COUNT(DISTINCT x) FILTER (WHERE x > 10)",
                "ARRAY_AGG(DISTINCT x) IGNORE NULLS",
                "ARRAY_AGG(DISTINCT x) RESPECT NULLS"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (x INT); CREATE VIEW v AS SELECT " + call + " OVER () FROM t;",
                    "Not supported: Window aggregates do not support DISTINCT.");
        // DISTINCT does not change the result of MAX.  Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t (x INT);
                CREATE VIEW v AS SELECT x, MAX(DISTINCT x) FILTER (WHERE x < 20) OVER () AS m FROM t;""");
        ccs.step("INSERT INTO t VALUES (5), (12), (12), (30);", """
                 x  | m  | weight
                ------------------
                 5  | 12 | 1
                 12 | 12 | 2
                 30 | 12 | 1""");
    }

    /** A window aggregate with ORDER BY and a window function with FILTER are rejected */
    @Test
    public void issue8547() {
        for (String call : List.of(
                "ARRAY_AGG(x ORDER BY x)",
                "ARRAY_AGG(x ORDER BY x) FILTER (WHERE x > 3)",
                "SUM(x ORDER BY x)",
                "FIRST_VALUE(x ORDER BY x)"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (x INT); CREATE VIEW v AS SELECT " + call + " OVER () FROM t;",
                    "Not supported: Window aggregates do not support ORDER BY in their arguments.");
        for (String function : List.of("FIRST_VALUE", "LAST_VALUE", "LAG", "LEAD"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (x INT); CREATE VIEW v AS SELECT " + function +
                            "(x) FILTER (WHERE x > 3) OVER (ORDER BY x) FROM t;",
                    "Not supported: Window function '" + function + "' does not support FILTER.");
        for (String function : List.of("ROW_NUMBER", "RANK", "DENSE_RANK"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (x INT); CREATE VIEW v AS SELECT " + function +
                            "() FILTER (WHERE x > 3) OVER (ORDER BY x) FROM t;",
                    "Not supported: Window function '" + function + "' does not support FILTER.");
    }

    /** A window ARRAY_AGG with FILTER is rejected; the error suggests an equivalent program */
    @Test
    public void issue8546() {
        for (String window : List.of("()", "(ORDER BY x)", "w"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (x INT); CREATE VIEW v AS SELECT ARRAY_AGG(x) FILTER (WHERE x > 3) OVER " +
                            window + " FROM t WINDOW w AS (PARTITION BY x);", """
                    Window function 'ARRAY_AGG' does not support FILTER.
                    This is tracked by issue https://github.com/feldera/feldera/issues/8546
                    If the values are never NULL, you can use ARRAY_AGG(CASE WHEN condition THEN value END) IGNORE NULLS.""");
        // Validated on Postgres using ARRAY_AGG(x) FILTER (WHERE x > 3)
        var ccs = this.getCCS("""
                CREATE TABLE t (p INT, x INT NOT NULL);
                CREATE VIEW v AS SELECT p, x,
                  ARRAY_AGG(CASE WHEN x > 3 THEN x END) IGNORE NULLS OVER (PARTITION BY p) AS a FROM t;""");
        ccs.step("INSERT INTO t VALUES (1, 1), (1, 5), (1, 7), (2, 4);", """
                 p | x | a | weight
                --------------------
                 1 | 1 | { 5, 7 } | 1
                 1 | 5 | { 5, 7 } | 1
                 1 | 7 | { 5, 7 } | 1
                 2 | 4 | { 4 } | 1""");
    }

    /** A window that refers to a named window keeps its frame, and the PARTITION BY of all windows it refers to */
    @Test
    public void issue8531() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (p INT, i INT NOT NULL);
                CREATE VIEW v AS SELECT p, i,
                  COUNT(*) OVER (w ROWS CURRENT ROW) AS a,
                  SUM(i) OVER x AS b,
                  SUM(i) OVER (w RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS c,
                  SUM(i) OVER (z ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS d
                FROM t
                WINDOW w AS (ORDER BY i),
                       x AS (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
                       y AS (PARTITION BY p),
                       z AS (y ORDER BY i);""");
        ccs.step("INSERT INTO t VALUES (1, 1), (2, 2), (1, 4), (2, 5), (1, 6);", """
                 p | i | a | b  | c  | d  | weight
                -----------------------------------
                 1 | 1 | 1 | 1  | 1  | 1  | 1
                 2 | 2 | 1 | 3  | 3  | 2  | 1
                 1 | 4 | 1 | 6  | 4  | 5  | 1
                 2 | 5 | 1 | 9  | 9  | 7  | 1
                 1 | 6 | 1 | 11 | 11 | 10 | 1""");

        this.statementsFailingInCompilation("""
                CREATE TABLE t (i INT);
                CREATE VIEW v AS SELECT SUM(i) OVER (w ROWS UNBOUNDED PRECEDING EXCLUDE CURRENT ROW)
                FROM t WINDOW w AS (ORDER BY i);""", "Not yet implemented: EXCLUDE in OVER");
        this.statementsFailingInCompilation("""
                CREATE TABLE t (i INT);
                CREATE VIEW v AS SELECT SUM(i) OVER w FROM t WINDOW w AS (x), x AS (w);""",
                "Window 'w' is defined in terms of itself");
    }

    /** A window frame with EXCLUDE is rejected for all window functions */
    @Test
    public void issue8538() {
        for (String call : List.of(
                "FIRST_VALUE(x) OVER (ORDER BY x ROWS UNBOUNDED PRECEDING EXCLUDE CURRENT ROW)",
                "LAST_VALUE(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES)",
                "SUM(x) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)",
                "SUM(x) OVER (ORDER BY x RANGE UNBOUNDED PRECEDING EXCLUDE GROUP)"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (g INT, x INT); CREATE VIEW v AS SELECT " + call + " FROM t;",
                    "Not yet implemented: EXCLUDE in OVER");

        // EXCLUDE NO OTHERS is the default.  Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (g INT, x INT);
                CREATE VIEW v AS SELECT g, x,
                    FIRST_VALUE(x) OVER (PARTITION BY g ORDER BY x ROWS UNBOUNDED PRECEDING EXCLUDE NO OTHERS) AS f,
                    SUM(x) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS) AS s
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1, 10), (1, 20), (2, 5);", """
                 g | x  | f  | s  | weight
                --------------------------
                 1 | 10 | 10 | 30 | 1
                 1 | 20 | 10 | 30 | 1
                 2 | 5  | 5  | 5  | 1""");
    }

    /** RANK and DENSE_RANK are 1 for each row when their ORDER BY keys are constant in each partition. */
    @Test
    public void issue7677() {
        String sql = """
                CREATE TABLE t(id INT, p INT);
                CREATE VIEW v AS SELECT id,
                    RANK() OVER (ORDER BY NULL) AS r,
                    DENSE_RANK() OVER (PARTITION BY p ORDER BY 1) AS d,
                    RANK() OVER (PARTITION BY p ORDER BY p DESC) AS rp
                FROM t;""";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler.messages,
                "3:5: warning: Constant rank: The ORDER BY keys of RANK are constant in each partition, " +
                        "so RANK is 1 for each row.");
        TestUtil.assertMessagesContain(compiler.messages,
                "4:5: warning: Constant rank: The ORDER BY keys of DENSE_RANK are constant in each partition, " +
                        "so DENSE_RANK is 1 for each row.");
        TestUtil.assertMessagesContain(compiler.messages,
                "5:5: warning: Constant rank: The ORDER BY keys of RANK are constant in each partition, " +
                        "so RANK is 1 for each row.");

        // Validated on Postgres
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("INSERT INTO t VALUES (1, 10), (2, 10), (3, 20);", """
                 id | r | d | rp
                -----------------
                 1  | 1 | 1 | 1
                 2  | 1 | 1 | 1
                 3  | 1 | 1 | 1""");
        ccs.stepWeightOne("INSERT INTO t VALUES (4, 20), (5, NULL);", """
                 id | r | d | rp
                -----------------
                 4  | 1 | 1 | 1
                 5  | 1 | 1 | 1""");
        ccs.step("REMOVE FROM t VALUES (1, 10);", """
                 id | r | d | rp | weight
                --------------------------
                 1  | 1 | 1 | 1  | -1""");

        // A TopK keeps all rows, since they all tie
        sql = """
                CREATE TABLE t(id INT, p INT);
                CREATE VIEW v AS SELECT * FROM (
                    SELECT id, RANK() OVER (ORDER BY NULL) AS r FROM t) WHERE r <= 1;""";
        compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler.messages,
                "3:16: warning: Constant rank: The ORDER BY keys of RANK are constant in each partition, " +
                        "so RANK is 1 for each row.");
        ccs = this.getCCS(sql);
        ccs.stepWeightOne("INSERT INTO t VALUES (1, 10), (2, 10), (3, 20);", """
                 id | r
                --------
                 1  | 1
                 2  | 1
                 3  | 1""");
    }
}
