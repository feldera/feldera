package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuit;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitWithGraphsVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Graph;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.util.graph.Port;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class OuterJoinTests extends SqlIoTest {
    /** A window aggregate with ORDER BY has many rows for each partition */
    @Test
    public void issue8732() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE rental (id INT NOT NULL PRIMARY KEY, city VARCHAR, fee INT);
                CREATE TABLE station (id INT, city VARCHAR);
                CREATE TABLE bike (station INT, model VARCHAR);
                CREATE LOCAL VIEW totals AS
                SELECT city, id, SUM(fee) OVER (PARTITION BY city ORDER BY id) AS total FROM rental;
                CREATE VIEW chain AS SELECT r.city, r.id, r.total, bike.model FROM totals AS r
                LEFT JOIN station ON station.city = r.city
                LEFT JOIN bike ON bike.station = station.id;
                CREATE VIEW useless AS SELECT station.id FROM station LEFT JOIN totals ON totals.city = station.city;""")
                .withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO rental VALUES (1, 'Oslo', 5), (2, 'Oslo', 7);
                INSERT INTO station VALUES (10, 'Oslo');
                INSERT INTO bike VALUES (10, 'cargo');""", Map.of("chain", """
                 city | id | total | model | weight
                ------------------------------------
                 Oslo | 1  | 5     | cargo | 1
                 Oslo | 2  | 12    | cargo | 1""", "useless", """
                 id | weight
                -------------
                 10 | 2"""));
    }

    @Override
    public CompilerOptions testOptions() {
        CompilerOptions result = super.testOptions();
        result.ioOptions.quiet = false;
        return result;
    }

    @Override
    public void prepareInputs(DBSPCompiler compiler) {
        compiler.submitStatementsForCompilation("""
                CREATE TABLE A(X INT NOT NULL, Y INT NOT NULL);
                CREATE TABLE B(X INT, Y INT NOT NULL);
                CREATE TABLE C(X INT NOT NULL, Y INT);
                CREATE TABLE D(X INT, Y INT);
                
                INSERT INTO A VALUES(0, 0);
                INSERT INTO B VALUES(0, 0), (NULL, 0);
                INSERT INTO C VALUES(0, 0), (0, NULL);
                INSERT INTO D VALUES(0, 0), (0, NULL), (NULL, 0), (NULL, NULL);""");
    }

    static class CheckCommonIndex extends Passes {
        CheckCommonIndex(DBSPCompiler compiler, boolean isCommon) {
            super("CCI", compiler);
            Graph graph = new Graph(compiler);
            this.add(graph);
            CircuitWithGraphsVisitor v = new CircuitWithGraphsVisitor(compiler, graph.getGraphs()) {
                @Override
                public VisitDecision preorder(DBSPJoinOperator operator) {
                    DBSPOperator joinSource = operator.right().simpleNode();
                    List<Port<DBSPOperator>> succ = this.getGraph().getSuccessors(joinSource);
                    Assert.assertEquals(2, succ.size());
                    for (var s: succ) {
                        if (s.node() == operator) continue;
                        boolean isAnti = s.node().is(DBSPAntiJoinOperator.class);
                        if (isCommon)
                            Assert.assertTrue(isAnti);
                        else
                            Assert.assertFalse(isAnti);
                    }
                    return VisitDecision.STOP;
                }
            };
            this.add(v);
        }
    }

    @Test
    public void unusedFieldTest() {
        var cc = this.getCC("""
                CREATE TABLE T(x INT, y INT, z INT);
                CREATE TABLE S(x INT, a INT, b INT);
                CREATE LOCAL VIEW TMP AS SELECT x+y as a, x-y as d, x-z as e FROM T;
                CREATE VIEW V AS SELECT TMP.a, S.b FROM TMP LEFT JOIN S ON TMP.a = S.a""");
        TestUtil.assertMessagesContain(cc.compiler, "Column 'z' of table 't' is unused");
        TestUtil.assertMessagesContain(cc.compiler, "Column 'x' of table 's' is unused");
    }

    @Test
    public void testCommonIndex() {
        CompilerCircuit cc;
        CheckCommonIndex cci;

        String common = """
                CREATE TABLE T(X INT, Y INT NOT NULL);
                CREATE TABLE S(X INT, Y INT NOT NULL);""";

        cc = this.getCC(common +
                "CREATE VIEW YX AS SELECT * FROM T LEFT JOIN S ON T.Y = S.X;");
        cci = new CheckCommonIndex(cc.compiler, true);
        cc.visit(cci);

        cc = this.getCCS(common +
                "CREATE VIEW YY AS SELECT * FROM T LEFT JOIN S ON T.Y = S.Y;");
        cci = new CheckCommonIndex(cc.compiler, true);
        cc.visit(cci);

        cc = this.getCCS(common +
                "CREATE VIEW XX AS SELECT * FROM T LEFT JOIN S ON T.X = S.X;");
        cci = new CheckCommonIndex(cc.compiler, true);
        cc.visit(cci);

        cc = this.getCCS(common +
                "CREATE VIEW XY AS SELECT * FROM T LEFT JOIN S ON T.X = S.Y;");
        cci = new CheckCommonIndex(cc.compiler, true);
        cc.visit(cci);
    }

    @Test
    public void testPredicatePullLeftJoin() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | lx | ly
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM A AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
              0 |    |    |
            (3 rows)
            
            SELECT * FROM C AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
              0 |    |    |
            (3 rows)
            
            SELECT * FROM B AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |  0 |    |
            (3 rows)
            
            SELECT * FROM B AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |  0 |    |
            (3 rows)
            
            SELECT * FROM D AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
              0 |    |    |
                |  0 |    |
                |    |    |
            (5 rows)
            
            SELECT * FROM D AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
              0 |    |    |
                |  0 |    |
                |    |    |
            (5 rows)""");
    }

    @Test
    public void testPredicatePullRightJoin() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L RIGHT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | lx | ly
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L RIGHT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |    |    |  0
            (2 row)
            
            SELECT * FROM A AS L RIGHT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM A AS L RIGHT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |    |    |  0
                |    |    |
            (4 rows)
            
            SELECT * FROM C AS L RIGHT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM C AS L RIGHT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |    |    |  0
            (2 rows)
            
            SELECT * FROM C AS L RIGHT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM C AS L RIGHT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |    |    |  0
                |    |    |
            (4 rows)
            
            SELECT * FROM B AS L RIGHT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM B AS L RIGHT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |    |    |  0
            (2 rows)
            
            SELECT * FROM B AS L RIGHT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM B AS L RIGHT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |    |    |  0
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L RIGHT JOIN A AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM D AS L RIGHT JOIN B AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |    |    |  0
            (2 rows)
            
            SELECT * FROM D AS L RIGHT JOIN C AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
            (2 rows)
            
            SELECT * FROM D AS L RIGHT JOIN D AS R ON L.X = R.X and L.Y = 0;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |  0 |  0 |
                |    |    |  0
                |    |    |
            (4 rows)""");
    }

    @Test
    public void testStandadJoinCondition() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | lx | ly
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM C AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM D AS L LEFT JOIN A AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN B AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN C AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN D AS R ON L.X = R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)""");
    }

    @Test
    public void testNonEqui() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L LEFT JOIN A AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | lx | ly
            -------------------
              0 |  0 |    |
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN B AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN C AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN D AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
            (1 row)
            
            SELECT * FROM C AS L LEFT JOIN A AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN B AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN C AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN D AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN A AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN B AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN C AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN D AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
                |  0 |    |
            (2 rows)
            
            SELECT * FROM D AS L LEFT JOIN A AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN B AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN C AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN D AS R ON L.X < R.X and L.Y = R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |    |
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)""");
    }

    @Test
    public void testDistinct() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L LEFT JOIN A AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | lx | ly
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN B AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN C AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN D AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM C AS L LEFT JOIN A AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN B AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN C AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN D AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
            (2 rows)

            SELECT * FROM B AS L LEFT JOIN A AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN B AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |  0
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN C AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN D AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |  0
            (2 rows)

            SELECT * FROM D AS L LEFT JOIN A AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN B AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |  0
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN C AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN D AS R ON L.X IS NOT DISTINCT FROM R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
                |  0 |    |  0
                |    |    |
            (4 rows)""");
    }

    @Test
    public void testMix() {
        // validated on postgres
        this.qst("""
            SELECT * FROM A AS L LEFT JOIN A AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | lx | ly
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN B AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN C AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM A AS L LEFT JOIN D AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
            (1 row)
            
            SELECT * FROM C AS L LEFT JOIN A AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN B AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN C AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
            (2 rows)
            
            SELECT * FROM C AS L LEFT JOIN D AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
            (2 rows)

            SELECT * FROM B AS L LEFT JOIN A AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN B AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN C AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)
            
            SELECT * FROM B AS L LEFT JOIN D AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
                |  0 |    |
            (2 rows)

            SELECT * FROM D AS L LEFT JOIN A AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN B AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |    |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN C AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
                |  0 |    |
                |    |    |
            (4 rows)
            
            SELECT * FROM D AS L LEFT JOIN D AS R ON L.X = R.X and L.Y IS NOT DISTINCT FROM R.Y;
             lx | ly | rx | ry
            -------------------
              0 |  0 |  0 |  0
              0 |    |  0 |
                |  0 |    |
                |    |    |
            (4 rows)""");
    }

    @Test
    public void issue3448() {
        var cc = this.getCC("""
                CREATE TABLE T1(a INT, b INT, c INT, d INT, e INT);
                CREATE TABLE T2(l INT, m INT, n INT, o INT, p INT);
                CREATE VIEW V AS
                select a, l from t1 left join t2 on t1.a = t2.l and t1.b < t2.m;""");
        InnerVisitor visitor = new InnerVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPTypeTuple type) {
                Assert.assertTrue(type.size() < 7);
            }
        };
        cc.visit(visitor.getCircuitVisitor(false));
    }

    @Test
    public void nonNullableKeyExpression() {
        // The join widens the key to the common type of the two sides, so the key of S is
        // nullable, while TRIM(S.w) is not.  Calcite types the TRIM call itself as nullable;
        // the call must be wrapped, or the generated Rust does not compile.
        var ccs = this.getCCS("""
                CREATE TABLE T(v VARCHAR);
                CREATE TABLE S(w VARCHAR NOT NULL);
                CREATE VIEW V AS SELECT T.v, S.w FROM T LEFT JOIN S ON TRIM(T.v) = TRIM(S.w);""")
                .withStringTrim();
        ccs.step("""
                INSERT INTO T VALUES('a'), ('b'), (NULL);
                INSERT INTO S VALUES('a');""", """
                 v    | w    | weight
                ----------------------
                 a    | a    | 1
                 b    |NULL  | 1
                NULL  |NULL  | 1""");
    }

    @Test
    public void internal178() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x int not null, y int);
                CREATE TABLE S(x int not null, y int not null);
                CREATE VIEW V AS SELECT * FROM T LEFT JOIN S on T.y = S.y;""");
        ccs.step("""
                INSERT INTO T VALUES(0, 0);
                INSERT INTO S VALUES(0, 0);""", """
                 x | y | y | x | weight
                ------------------------
                 0 | 0 | 0 | 0 | 1""");
        ccs.step("""
                INSERT INTO T VALUES(0, NULL);""", """
                 x | y | y | x | weight
                ------------------------
                 0 |   |   |   | 1""");
    }

    /** A second USING or NATURAL join on the common column of a RIGHT or FULL join is rejected;
     * the error suggests an equivalent program */
    @Test
    public void issue8563() {
        String tables = """
                CREATE TABLE t1 (k INT, x INT);
                CREATE TABLE t2 (k INT, y INT);
                CREATE TABLE t3 (k INT, z INT);
                """;
        for (String join : List.of(
                "t1 FULL JOIN t2 USING (k) JOIN t3 USING (k)",
                "t1 RIGHT JOIN t2 USING (k) JOIN t3 USING (k)",
                "t1 NATURAL FULL JOIN t2 NATURAL LEFT JOIN t3",
                "t1 LEFT JOIN t2 USING (k) FULL JOIN t3 USING (k) JOIN t1 AS t4 USING (k)",
                "t3 JOIN (t1 FULL JOIN t2 USING (k)) USING (k)"))
            this.statementsFailingInCompilation(tables + "CREATE VIEW v AS SELECT z FROM " + join + ";", """
                    Column 'k' is the common column of a RIGHT or FULL join and of another join with USING or NATURAL.
                    This is tracked by issue https://github.com/feldera/feldera/issues/8563
                    You can write the RIGHT or FULL join as a subquery, for example (SELECT * FROM a FULL JOIN b USING (k)) AS t.""");
        // Validated on Postgres
        var ccs = this.getCCS(tables + """
                CREATE VIEW fulljoin AS SELECT k, x, y, z FROM
                  (SELECT * FROM t1 FULL JOIN t2 USING (k)) AS t JOIN t3 USING (k);
                CREATE VIEW rightjoin AS SELECT k, x, y, z FROM
                  (SELECT * FROM t1 RIGHT JOIN t2 USING (k)) AS t JOIN t3 USING (k);
                CREATE VIEW last AS SELECT k, x, y, z FROM t1 LEFT JOIN t2 USING (k) FULL JOIN t3 USING (k);""");
        ccs.stepMultiView("""
                INSERT INTO t1 VALUES (1, 10), (2, 11);
                INSERT INTO t2 VALUES (2, 20), (3, 21);
                INSERT INTO t3 VALUES (1, 30), (3, 31), (4, 32);""", Map.of("fulljoin", """
                 k | x | y | z | weight
                ------------------------
                 1 | 10 |    | 30 | 1
                 3 |    | 21 | 31 | 1""", "rightjoin", """
                 k | x | y | z | weight
                ------------------------
                 3 |    | 21 | 31 | 1""", "last", """
                 k | x | y | z | weight
                ------------------------
                 1 | 10 |    | 30 | 1
                 2 | 11 | 20 |    | 1
                 3 |    |    | 31 | 1
                 4 |    |    | 32 | 1"""));
    }
}
