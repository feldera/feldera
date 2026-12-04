package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Tests for {@link EliminateRowNumber}.  Each test compiles a program with its own pass, which
 * runs in front of the pass of the optimizer.  A test checks the key columns that the analysis
 * found, one for each ROW_NUMBER() OVER () whose numbers are abstract, and the row number operators
 * that remain in the final circuit.  A test of a program where the pass replaces the row number
 * also checks the contents of the view; it removes a row of the input collection, which changes
 * the numbers of other rows. */
public class EliminateRowNumberTests extends SqlIoTest {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.incrementalize = true;
        return options;
    }

    static final String TABLES = """
            CREATE TABLE t(id BIGINT NOT NULL PRIMARY KEY, a INT ARRAY, x INT);
            CREATE TABLE u(id BIGINT, x INT);
            """;
    /** The rows of t with a number */
    static final String N = "CREATE LOCAL VIEW n AS SELECT *, ROW_NUMBER() OVER () AS rn FROM t;\n";

    /** A compiler for a program, with the pass of the test. */
    private DBSPCompiler compiler(String views, EliminateRowNumber[] pass) {
        DBSPCompiler compiler = this.testCompiler();
        pass[0] = new EliminateRowNumber(compiler);
        compiler.optimizerHook = optimizer -> optimizer.insertBefore(EliminateRowNumber.class, pass[0]);
        compiler.submitStatementsForCompilation(TABLES + views);
        return compiler;
    }

    /** Checks the result of the pass.
     * @param keyColumns The key columns that the analysis must find, sorted
     * @param replaced   True if the final circuit must have no row number operator, false if it
     *                   must have one or more */
    private static void check(EliminateRowNumber pass, DBSPCircuit circuit, String keyColumns, boolean replaced) {
        List<String> columns = new ArrayList<>();
        for (var column : pass.types.keyColumns.values())
            columns.add(column.toString());
        Collections.sort(columns);
        Assert.assertEquals(keyColumns, columns.toString());
        boolean rowNumber = false;
        for (var operator : circuit.allOperators)
            rowNumber = rowNumber || operator.is(DBSPRowNumberOperator.class);
        Assert.assertEquals(replaced, !rowNumber);
    }

    /** Compiles a program where the pass replaces the row number operator.
     * @return The stream that checks the contents of the view */
    private CompilerCircuitStream accepted(String views) {
        EliminateRowNumber[] pass = new EliminateRowNumber[1];
        CompilerCircuitStream ccs = this.getCCS(this.compiler(views, pass));
        check(pass[0], ccs.getCircuit(), "[v0]", true);
        return ccs;
    }

    /** Compiles a program where the pass keeps the row number operator. */
    private void rejected(String views) {
        EliminateRowNumber[] pass = new EliminateRowNumber[1];
        DBSPCircuit circuit = this.compiler(views, pass).getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        check(pass[0], circuit, "[]", false);
    }

    /////////////////////// The numbers are only compared for equality with each other

    /** IN compares rn with the rn of the same ROW_NUMBER.  The view has the rows of t whose
     * array has a positive element. */
    @Test
    public void semiJoin() {
        var ccs = this.accepted(N + """
                CREATE VIEW v AS SELECT id FROM n
                WHERE rn IN (SELECT rn FROM n CROSS JOIN UNNEST(a) AS u(e) WHERE e > 0);""");
        ccs.step("INSERT INTO t VALUES (1, ARRAY[1, -1], 10), (2, ARRAY[-5], 20), (3, ARRAY[2, 3], 30), (4, NULL, 40);", """
                 id | weight
                -------------
                 1  | 1
                 3  | 1""");
        ccs.step("REMOVE FROM t VALUES (1, ARRAY[1, -1], 10);", """
                 id | weight
                -------------
                 1  | -1""");
        ccs.step("INSERT INTO t VALUES (0, ARRAY[5], 0), (5, ARRAY[0], 50);", """
                 id | weight
                -------------
                 0  | 1""");
    }

    /** The filter tests with IS NULL the copy of rn that the LEFT JOIN produces.  The view has
     * the rows of t whose array has no positive element. */
    @Test
    public void antiJoin() {
        var ccs = this.accepted(N + """
                CREATE LOCAL VIEW p AS SELECT DISTINCT rn FROM n CROSS JOIN UNNEST(a) AS u(e) WHERE e > 0;
                CREATE VIEW v AS SELECT n.id FROM n LEFT JOIN p ON p.rn = n.rn WHERE p.rn IS NULL;""");
        ccs.step("INSERT INTO t VALUES (1, ARRAY[1, -1], 10), (2, ARRAY[-5], 20), (3, ARRAY[2, 3], 30), (4, NULL, 40);", """
                 id | weight
                -------------
                 2  | 1
                 4  | 1""");
        ccs.step("REMOVE FROM t VALUES (2, ARRAY[-5], 20);", """
                 id | weight
                -------------
                 2  | -1""");
        ccs.step("INSERT INTO t VALUES (0, ARRAY[5], 0), (5, ARRAY[0], 50);", """
                 id | weight
                -------------
                 5  | 1""");
    }

    /** The LEFT JOIN with an empty right input becomes a map that calls the join function. */
    @Test
    public void leftJoinWithEmptyInput() {
        var ccs = this.accepted(N + """
                CREATE LOCAL VIEW p AS SELECT DISTINCT rn FROM n CROSS JOIN UNNEST(a) AS u(e) WHERE e > 0;
                CREATE VIEW v AS SELECT n.id, u.x FROM n LEFT JOIN u ON FALSE
                LEFT JOIN p ON p.rn = n.rn WHERE p.rn IS NULL;""");
        ccs.step("INSERT INTO t VALUES (1, ARRAY[1, -1], 10), (2, ARRAY[-5], 20), (3, ARRAY[2, 3], 30), (4, NULL, 40);", """
                 id | x  | weight
                ------------------
                 2  |NULL| 1
                 4  |NULL| 1""");
        ccs.step("REMOVE FROM t VALUES (2, ARRAY[-5], 20);", """
                 id | x  | weight
                ------------------
                 2  |NULL| -1""");
    }

    /** The CASE compares two numbers of the same ROW_NUMBER for equality. */
    @Test
    public void equalityInClosure() {
        var ccs = this.accepted(N + """
                CREATE VIEW v AS SELECT l.id, CASE WHEN l.rn = r.rn THEN 1 ELSE 0 END AS same
                FROM n AS l JOIN n AS r ON l.x = r.x;""");
        ccs.step("INSERT INTO t VALUES (1, NULL, 10), (2, NULL, 10), (3, NULL, 20);", """
                 id | same | weight
                --------------------
                 1  | 1    | 1
                 1  | 0    | 1
                 2  | 0    | 1
                 2  | 1    | 1
                 3  | 1    | 1""");
        ccs.step("REMOVE FROM t VALUES (1, NULL, 10);", """
                 id | same | weight
                --------------------
                 1  | 1    | -1
                 1  | 0    | -1
                 2  | 0    | -1""");
    }

    /** Both sides of the join hold numbers of the same ROW_NUMBER. */
    @Test
    public void selfJoin() {
        var ccs = this.accepted(N + "CREATE VIEW v AS SELECT l.id, r.x FROM n AS l JOIN n AS r ON l.rn = r.rn;");
        ccs.step("INSERT INTO t VALUES (1, NULL, 10), (2, NULL, NULL), (3, NULL, 30);", """
                 id | x  | weight
                ------------------
                 1  | 10 | 1
                 2  |NULL| 1
                 3  | 30 | 1""");
        ccs.step("REMOVE FROM t VALUES (1, NULL, 10);", """
                 id | x  | weight
                ------------------
                 1  | 10 | -1""");
        ccs.step("INSERT INTO t VALUES (1, NULL, 11);", """
                 id | x  | weight
                ------------------
                 1  | 11 | 1""");
    }

    /** The DISTINCT copies rn inside a ROW; the join compares the field of the ROW with rn. */
    @Test
    public void numberInRowJoined() {
        var ccs = this.accepted(N + """
                CREATE LOCAL VIEW r AS SELECT DISTINCT id, ROW(rn AS num, x AS val) AS p FROM n;
                CREATE VIEW v AS SELECT r.id, n.x FROM r JOIN n ON r.p.num = n.rn;""");
        ccs.step("INSERT INTO t VALUES (1, NULL, 10), (2, NULL, 20), (3, NULL, 30);", """
                 id | x  | weight
                ------------------
                 1  | 10 | 1
                 2  | 20 | 1
                 3  | 30 | 1""");
        ccs.step("REMOVE FROM t VALUES (1, NULL, 10);", """
                 id | x  | weight
                ------------------
                 1  | 10 | -1""");
        ccs.step("INSERT INTO t VALUES (0, NULL, 0);", """
                 id | x  | weight
                ------------------
                 0  | 0  | 1""");
    }

    /** No operator reads rn. */
    @Test
    public void unusedNumber() {
        var ccs = this.accepted(N + "CREATE VIEW v AS SELECT id FROM n;");
        ccs.step("INSERT INTO t VALUES (1, NULL, 10), (2, NULL, 20);", """
                 id | weight
                -------------
                 1  | 1
                 2  | 1""");
        ccs.step("REMOVE FROM t VALUES (1, NULL, 10);", """
                 id | weight
                -------------
                 1  | -1""");
    }

    /** No operator reads rn.  The optimizer then removes the map_index that replaces the row
     * number, and a deindex operator reads the map_index that was its input. */
    @Test
    public void unusedNumberOfView() {
        var ccs = this.accepted("""
                CREATE LOCAL VIEW d AS SELECT DISTINCT id FROM u WHERE id IS NOT NULL;
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM d;
                CREATE VIEW v AS SELECT id FROM m WHERE id > 5;""");
        ccs.step("INSERT INTO u VALUES (6, 1), (6, 2), (7, 3), (1, 4), (NULL, 5);", """
                 id | weight
                -------------
                 6  | 1
                 7  | 1""");
        ccs.step("REMOVE FROM u VALUES (7, 3);", """
                 id | weight
                -------------
                 7  | -1""");
    }

    /////////////////////// The numbers are used by value

    @Test
    public void numberInView() {
        this.rejected(N + "CREATE VIEW v AS SELECT id, rn FROM n;");
    }

    /** The view contains a ROW that contains rn. */
    @Test
    public void numberInRow() {
        this.rejected(N + "CREATE VIEW v AS SELECT id, ROW(rn, x) FROM n;");
    }

    /** The DISTINCT copies rn inside a ROW; the filter compares the field of the ROW with a
     * literal. */
    @Test
    public void numberInRowOrdered() {
        this.rejected(N + """
                CREATE LOCAL VIEW r AS SELECT DISTINCT id, ROW(rn AS num, x AS val) AS p FROM n;
                CREATE VIEW v AS SELECT id FROM r WHERE r.p.num > 5;""");
    }

    @Test
    public void orderingComparison() {
        this.rejected(N + "CREATE VIEW v AS SELECT id FROM n WHERE rn < 5;");
    }

    @Test
    public void comparedWithLiteral() {
        this.rejected(N + "CREATE VIEW v AS SELECT id FROM n WHERE rn = 1;");
    }

    @Test
    public void arithmetic() {
        this.rejected(N + "CREATE VIEW v AS SELECT l.id FROM n AS l JOIN n AS r ON l.rn = r.rn + 1;");
    }

    @Test
    public void caseOnNumber() {
        this.rejected(N + "CREATE VIEW v AS SELECT id, CASE WHEN rn > 10 THEN x ELSE 0 END FROM n;");
    }

    @Test
    public void aggregated() {
        this.rejected(N + "CREATE VIEW v AS SELECT MAX(rn) FROM n;");
    }

    @Test
    public void castNumber() {
        this.rejected(N + """
                CREATE VIEW v AS SELECT l.id FROM n AS l
                JOIN n AS r ON CAST(l.rn AS INT) = CAST(r.rn AS INT);""");
    }

    @Test
    public void orderByNumber() {
        this.rejected(N + "CREATE VIEW v AS SELECT id FROM n ORDER BY rn LIMIT 3;");
    }

    /** The second ROW_NUMBER sorts the rows by rn. */
    @Test
    public void numberedAgain() {
        this.rejected(N + """
                CREATE LOCAL VIEW m AS SELECT rn, ROW_NUMBER() OVER (ORDER BY rn) AS second FROM n;
                CREATE VIEW v AS SELECT COUNT(*) FROM m WHERE second = 1;""");
    }

    /** The array holds rn, and the join compares its elements. */
    @Test
    public void numberInArray() {
        this.rejected(N + """
                CREATE LOCAL VIEW arrays AS SELECT id, ARRAY[rn] AS numbers FROM n;
                CREATE VIEW v AS SELECT arrays.id FROM arrays CROSS JOIN UNNEST(numbers) AS e(number)
                JOIN n ON n.rn = e.number;""");
    }

    /////////////////////// The numbers are compared with other values

    @Test
    public void comparedWithColumn() {
        this.rejected(N + "CREATE VIEW v AS SELECT n.id FROM n JOIN u ON n.rn = u.id;");
    }

    /** Two ROW_NUMBER operators may number the rows of t in different ways. */
    @Test
    public void comparedWithOtherNumbering() {
        this.rejected(N + """
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM t;
                CREATE VIEW v AS SELECT n.id FROM n JOIN m ON n.rn = m.rn;""");
    }

    /** The union puts rn and id in the same column, and the join compares that column with rn. */
    @Test
    public void mixedInUnion() {
        this.rejected(N + """
                CREATE LOCAL VIEW both AS SELECT rn AS k FROM n UNION ALL SELECT id AS k FROM u;
                CREATE VIEW v AS SELECT n.id FROM n JOIN both ON n.rn = both.k;""");
    }

    /** The union puts rn and id in the same column, and the view contains that column. */
    @Test
    public void mixedInView() {
        this.rejected(N + "CREATE VIEW v AS SELECT rn AS k FROM n UNION ALL SELECT id AS k FROM u;");
    }

    /////////////////////// The key column

    /** DISTINCT makes id a key of the input collection, but id may be NULL. */
    @Test
    public void nullableKey() {
        this.rejected("""
                CREATE LOCAL VIEW d AS SELECT DISTINCT id FROM u;
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM d;
                CREATE VIEW v AS SELECT l.id FROM m AS l JOIN m AS r ON l.rn = r.rn;""");
    }

    /** The filter proves that the key is never NULL. */
    @Test
    public void filteredKey() {
        var ccs = this.accepted("""
                CREATE LOCAL VIEW d AS SELECT DISTINCT id FROM u WHERE id IS NOT NULL;
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM d;
                CREATE VIEW v AS SELECT l.id FROM m AS l JOIN m AS r ON l.rn = r.rn;""");
        ccs.step("INSERT INTO u VALUES (1, 1), (1, 2), (NULL, 3), (2, 4);", """
                 id | weight
                -------------
                 1  | 1
                 2  | 1""");
        ccs.step("REMOVE FROM u VALUES (1, 1);", """
                 id | weight
                -------------""");
        ccs.step("REMOVE FROM u VALUES (1, 2);", """
                 id | weight
                -------------
                 1  | -1""");
        ccs.step("INSERT INTO u VALUES (3, 5), (NULL, 6);", """
                 id | weight
                -------------
                 3  | 1""");
    }

    /** The input collection has no key. */
    @Test
    public void noKey() {
        this.rejected("""
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM u;
                CREATE VIEW v AS SELECT l.id FROM m AS l JOIN m AS r ON l.rn = r.rn;""");
    }

    /** The key does not have the type of the numbers. */
    @Test
    public void keyOfAnotherType() {
        this.rejected("""
                CREATE TABLE s(id INT NOT NULL PRIMARY KEY, x INT);
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM s;
                CREATE VIEW v AS SELECT l.id FROM m AS l JOIN m AS r ON l.rn = r.rn;""");
    }

    /** The numbers restart in each partition; the analysis handles only ROW_NUMBER() OVER (). */
    @Test
    public void partitioned() {
        this.rejected("""
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER (PARTITION BY x) AS rn FROM t;
                CREATE VIEW v AS SELECT l.id FROM m AS l JOIN m AS r ON l.rn = r.rn AND l.x = r.x;""");
    }
}
