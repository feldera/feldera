/*
 * Copyright 2023 VMware, Inc.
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
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.DiagnosticAssertions;
import org.dbsp.sqlCompiler.compiler.sql.tools.InputOutputChangeStream;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPNullLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.util.Linq;
import org.junit.Ignore;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public class ArrayTests extends BaseSQLTests {
    @Test
    public void projectedFilterWarningNamesItsInputColumn() {
        var cc = this.getCC("""
                CREATE TABLE t(id BIGINT NOT NULL, k INT NOT NULL);
                CREATE VIEW v AS SELECT id FROM (SELECT id, CARDINALITY(ARRAY_COMPACT(ARRAY[k,k])) > 0 AS flag FROM t) s WHERE flag;""");
        var warnings = cc.compiler.messages.messages.stream()
                .filter(message -> message.errorType.equals("unnecessary function call"))
                .map(message -> message.message)
                .toList();
        DiagnosticAssertions.assertListEquals(DiagnosticAssertions.Target.MESSAGE_BODY,
                List.of("ARRAY_COMPACT(ARRAY[`k`, `k`])#2: no null elements in the array"), warnings);
    }

    public DBSPCompiler compileQuery(String statements, String query) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(statements);
        compiler.submitStatementForCompilation(query);
        return compiler;
    }

    void testQuery(String query, Change input, DBSPZSetExpression output) {
        this.testQuery("", query, input, output);
    }

    void testQuery(String statements, String query, Change input, DBSPZSetExpression output) {
        this.testQuery(statements, query,
                new InputOutputChangeStream().addPair(input, new Change("V", output)));
    }

    void testQuery(String statements, String query, InputOutputChangeStream streams) {
        query = "CREATE VIEW V AS " + query;
        DBSPCompiler compiler = this.compileQuery(statements, query);
        this.getCCS(compiler, streams);
    }

    private void testQuery(String statements, String query) {
        this.testQuery(statements, query, new InputOutputChangeStream());
    }

    @Test
    public void issue1922() {
        String statements = """
                CREATE TYPE foo_struct AS (
                    id bigint NOT NULL
                );

                create table bar (
                    vals foo_struct ARRAY
                );""";
        String query = "SELECT * FROM bar, UNNEST(bar.vals)";
        DBSPTypeArray vecType = new DBSPTypeArray(
                new DBSPTypeTuple(
                        CalciteObject.EMPTY, true,
                        Linq.list(new DBSPTypeInteger(CalciteObject.EMPTY, 64, true, false))
                ), true);
        // null vector
        Change input = new Change("bar", new DBSPZSetExpression(new DBSPTupleExpression(
                Linq.list(new DBSPArrayExpression(vecType, true)), false)));
        Change output = new Change();
        InputOutputChangeStream stream = new InputOutputChangeStream().addPair(input, output);
        this.testQuery(statements, query, stream);
    }

    @Test
    public void testArray() {
        String ddl = """
                CREATE TABLE ARR_TABLE (
                ID INTEGER,
                VALS INTEGER ARRAY,
                VALVALS VARCHAR(10) ARRAY)""";
        String query = "SELECT *, CARDINALITY(VALS), ARRAY[ID, 5], VALS[1] FROM ARR_TABLE";
        this.testQuery(ddl, query);
    }

    @Test
    public void testUnnest() {
        String query = "SELECT i*2 FROM UNNEST(ARRAY [1, 2, 3, 4, 5]) AS T(i)";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 6; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(new DBSPI32Literal(i * 2));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }

        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestRow() {
        String query = "select * from UNNEST(array[ROW(3, 5), ROW(4, 6)]) as T2(y, z)";
        DBSPTupleExpression tuple0 = new DBSPTupleExpression(
                new DBSPI32Literal(3, false),
                new DBSPI32Literal(5, false));
        DBSPTupleExpression tuple1 = new DBSPTupleExpression(
                new DBSPI32Literal(4, false),
                new DBSPI32Literal(6, false));
        DBSPZSetExpression result = new DBSPZSetExpression(tuple0, tuple1);
        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestRowRow() {
        String query = "select * from UNNEST(array[ROW(1, ROW(5, 10)), ROW(2, ROW(6, 12))]) as T2(y, z)";
        DBSPTupleExpression tuple0 = new DBSPTupleExpression(
                new DBSPI32Literal(1, false),
                new DBSPTupleExpression(
                        new DBSPI32Literal(5, false),
                        new DBSPI32Literal(10, false)));
        DBSPTupleExpression tuple1 = new DBSPTupleExpression(
                new DBSPI32Literal(2, false),
                new DBSPTupleExpression(
                        new DBSPI32Literal(6, false),
                        new DBSPI32Literal(12, false)));
        DBSPZSetExpression result = new DBSPZSetExpression(tuple0, tuple1);
        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestDuplicate() {
        String query = "SELECT * FROM UNNEST(ARRAY [1, 1, 1])";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 4; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(new DBSPI32Literal(1));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }

        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestNull() {
        String query = "SELECT * FROM UNNEST(ARRAY [1, 2, 3, 4, NULL])";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 5; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(new DBSPI32Literal(i, true));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }
        result.append(new DBSPTupleExpression(
                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true))));
        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestOrdinality() {
        String query = "SELECT * FROM UNNEST(ARRAY [1, 2, 3, 4, 5]) WITH ORDINALITY";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 6; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(
                    new DBSPI32Literal(i),
                    new DBSPI32Literal(i));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }
        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnestOrdinalityNull() {
        String query = "SELECT * FROM UNNEST(ARRAY [1, 2, 3, 4, 5, NULL]) WITH ORDINALITY";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 6; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(
                    new DBSPI32Literal(i, true),
                    new DBSPI32Literal(i));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }
        result.append(new DBSPTupleExpression(
                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)),
                new DBSPI32Literal(6)));

        this.testQuery(query, new Change(), result);
    }

    @Test @Ignore("UNNEST with 2 arguments not yet implemented")
    public void testUnnest2() {
        String query = "SELECT * FROM UNNEST(ARRAY [1, 2, 3, 4, 5], ARRAY[3, 2, 1])";
        DBSPZSetExpression result = null;
        for (int i = 1; i < 6; i++) {
            DBSPTupleExpression tuple = new DBSPTupleExpression(
                    new DBSPI32Literal(i),
                    i < 4 ? new DBSPI32Literal(4 - 1, true) :
                            DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)));
            if (i == 1)
                result = new DBSPZSetExpression(tuple);
            else
                Objects.requireNonNull(result).append(tuple);
        }

        this.testQuery(query, new Change(), result);
    }

    @Test
    public void testUnnest1() {
        String ddl = "CREATE TABLE ARR_TABLE (\n"
                + "VALS INTEGER ARRAY NOT NULL,"
                + "ID INTEGER NOT NULL)";
        String query = "SELECT VAL * 2, ID FROM " +
                "ARR_TABLE, UNNEST(VALS) AS VAL";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true)),
                        new DBSPI32Literal(6)),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true)),
                        new DBSPI32Literal(7))
                );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(new DBSPI32Literal(2, true), new DBSPI32Literal(6)),
                new DBSPTupleExpression(new DBSPI32Literal(4, true), new DBSPI32Literal(6)),
                new DBSPTupleExpression(new DBSPI32Literal(6, true), new DBSPI32Literal(6)),
                new DBSPTupleExpression(new DBSPI32Literal(2, true), new DBSPI32Literal(7)),
                new DBSPTupleExpression(new DBSPI32Literal(4, true), new DBSPI32Literal(7)),
                new DBSPTupleExpression(new DBSPI32Literal(6, true), new DBSPI32Literal(7))
        );
        this.testQuery(ddl, query, new Change("ARR_TABLE", input), result);
    }

    /** Schema for the UNNEST tests over arrays nested inside struct-typed columns. */
    static final String NESTED_ARRAY_SCHEMA = """
            CREATE TYPE ELEM AS (name VARCHAR, val INT);
            CREATE TYPE MID AS (steps ELEM ARRAY, tag VARCHAR);
            CREATE TYPE REC AS (mid MID, steps2 INT ARRAY);
            CREATE TABLE T(id INT NOT NULL, rec REC);""";

    // Row 3 has NULL collections inside the struct: an inner UNNEST produces
    // no rows for it.
    static final String NESTED_ARRAY_INSERT = """
            INSERT INTO T VALUES
              (1, ROW(ROW(ARRAY[ROW('a', 10), ROW('b', 20)], 'x'), ARRAY[5, 6])),
              (2, ROW(ROW(ARRAY[ROW('c', 30)], 'y'), ARRAY[7])),
              (3, ROW(ROW(NULL, 'z'), NULL));""";

    @Test
    public void testUnnestNestedField() {
        // Validated (modified) on Postgres
        var ccs = this.getCCS(NESTED_ARRAY_SCHEMA + """
                CREATE VIEW V AS SELECT T.id, v, x.name
                FROM T, UNNEST(T.rec.steps2) AS v, UNNEST(T.rec.mid.steps) AS x;""");
        ccs.stepWeightOne(NESTED_ARRAY_INSERT, """
                 id | v | name
                ---------------
                 1  | 5 | a
                 1  | 5 | b
                 1  | 6 | a
                 1  | 6 | b
                 2  | 7 | c""");
    }

    @Test
    public void testUnnestCallOverNestedField() {
        // Validated (modified) on postgres
        var ccs = this.getCCS(NESTED_ARRAY_SCHEMA + """
                CREATE VIEW V AS SELECT T.id, x.v, x.o
                FROM T CROSS APPLY UNNEST(COALESCE(T.rec.steps2, ARRAY[NULL::INT]))
                WITH ORDINALITY AS x(v, o);""");
        ccs.stepWeightOne(NESTED_ARRAY_INSERT, """
                 id | v  | o
                -------------
                 1  | 5  | 1
                 1  | 6  | 2
                 2  | 7  | 1
                 3  |NULL| 1""");
    }

    @Test
    public void testUnnestCoalesce() {
        var ccs = this.getCCS("""
                CREATE TABLE data(cities VARCHAR ARRAY, country VARCHAR);
                CREATE VIEW V AS SELECT city, country
                FROM data, UNNEST(COALESCE(cities, ARRAY[NULL])) AS t (city);""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO data VALUES (ARRAY['Boston', 'Seattle'], 'US'), (NULL, 'CH');""", """
                 city    | country
                ----------------
                 Boston  | US
                 Seattle | US
                NULL     | CH""");
    }

    @Test
    public void testUnnestNestedFieldOrdinality() {
        // Validated (modified) on Postgres
        var ccs = this.getCCS(NESTED_ARRAY_SCHEMA + """
                CREATE VIEW V AS SELECT T.id, x.v, x.o
                FROM T, UNNEST(T.rec.steps2) WITH ORDINALITY AS x(v, o);""");
        ccs.stepWeightOne(NESTED_ARRAY_INSERT, """
                 id | v | o
                ------------
                 1  | 5 | 1
                 1  | 6 | 2
                 2  | 7 | 1""");
    }

    @Test
    public void testLeftJoinUnnest() {
        // Validated on Postgres, with OUTER APPLY written as LEFT JOIN LATERAL
        var ccs = this.getCCS("""
                CREATE TABLE data(id INT NOT NULL, arr INT ARRAY);
                CREATE VIEW v AS SELECT d.id, m.x FROM data d LEFT JOIN UNNEST(d.arr) AS m(x) ON TRUE;
                CREATE VIEW vo AS SELECT d.id, m.x, m.o
                FROM data d LEFT JOIN UNNEST(d.arr) WITH ORDINALITY AS m(x, o) ON TRUE;
                CREATE VIEW va AS SELECT d.id, x FROM data d OUTER APPLY UNNEST(d.arr) AS x;
                CREATE VIEW ve AS SELECT m.x FROM data d LEFT JOIN UNNEST(d.arr) AS m(x) ON TRUE;""");
        String idX = """
                 id | x   | weight
                -------------------
                 1  | 10  | 1
                 1  | 20  | 1
                 2  |NULL | 1
                 3  |NULL | 1
                 4  |NULL | 1
                 4  | 40  | 1""";
        ccs.stepMultiView("""
                INSERT INTO data VALUES (1, ARRAY[10, 20]), (2, ARRAY()), (3, NULL), (4, ARRAY[NULL, 40]);""",
                Map.of("v", idX, "va", idX,
                        "vo", """
                         id | x   | o    | weight
                        --------------------------
                         1  | 10  | 1    | 1
                         1  | 20  | 2    | 1
                         2  |NULL |NULL  | 1
                         3  |NULL |NULL  | 1
                         4  |NULL | 1    | 1
                         4  | 40  | 2    | 1""",
                        "ve", """
                         x   | weight
                        --------------
                         10  | 1
                         20  | 1
                        NULL | 3
                         40  | 1"""));
        // An array that becomes NULL produces a NULL row; an array that becomes non-empty retracts it
        String idXDelta = """
                 id | x   | weight
                -------------------
                 1  | 10  | -1
                 1  | 20  | -1
                 1  |NULL | 1
                 2  |NULL | -1
                 2  | 5   | 1""";
        ccs.stepMultiView("""
                REMOVE FROM data VALUES (1, ARRAY[10, 20]), (2, ARRAY());
                INSERT INTO data VALUES (1, NULL), (2, ARRAY[5]);""",
                Map.of("v", idXDelta, "va", idXDelta,
                        "vo", """
                         id | x   | o    | weight
                        --------------------------
                         1  | 10  | 1    | -1
                         1  | 20  | 2    | -1
                         1  |NULL |NULL  | 1
                         2  |NULL |NULL  | -1
                         2  | 5   | 1    | 1""",
                        "ve", """
                         x   | weight
                        --------------
                         10  | -1
                         20  | -1
                         5   | 1"""));
    }

    @Test
    public void testLeftJoinUnnestRowMap() {
        var ccs = this.getCCS("""
                CREATE TYPE elem AS (a INT, b VARCHAR);
                CREATE TABLE data(id INT NOT NULL, rarr elem ARRAY, m MAP<VARCHAR, INT>);
                CREATE VIEW r AS SELECT d.id, e.a, e.b FROM data d LEFT JOIN UNNEST(d.rarr) AS e(a, b) ON TRUE;
                CREATE VIEW mv AS SELECT d.id, p.k, p.v FROM data d LEFT JOIN UNNEST(d.m) AS p(k, v) ON TRUE;""")
                .withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO data VALUES
                  (1, ARRAY[ROW(1, 'a'), NULL], MAP['k', 1, 'n', NULL]),
                  (2, ARRAY(), NULL),
                  (3, NULL, NULL);""",
                Map.of("r", """
                         id | a   | b    | weight
                        --------------------------
                         1  | 1   | a    | 1
                         1  |NULL |NULL  | 1
                         2  |NULL |NULL  | 1
                         3  |NULL |NULL  | 1""",
                        "mv", """
                         id | k    | v    | weight
                        ---------------------------
                         1  | k    | 1    | 1
                         1  | n    |NULL  | 1
                         2  |NULL  |NULL  | 1
                         3  |NULL  |NULL  | 1"""));
    }

    @Test
    public void testLeftJoinUnnestCondition() {
        this.statementsFailingInCompilation("""
                CREATE TABLE data(id INT NOT NULL, arr INT ARRAY);
                CREATE VIEW v AS SELECT d.id, m.x FROM data d LEFT JOIN UNNEST(d.arr) AS m(x) ON m.x > 1;""",
                "Not yet implemented: LEFT JOIN UNNEST with a join condition other than TRUE, " +
                        "or LEFT JOIN with a subquery over UNNEST");
    }

    @Test
    public void testDoubleUnnest1() {
        String ddl = "CREATE TABLE ARR_TABLE (\n"
                + "VALS0 INTEGER ARRAY NOT NULL,"
                + "VALS1 INTEGER ARRAY NOT NULL,"
                + "ID INTEGER NOT NULL)";
        String query = "SELECT VAL0, VAL1, ID FROM " +
                "ARR_TABLE, UNNEST(VALS0) AS VAL0, UNNEST(VALS1) AS VAL1";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true)),
                        new DBSPArrayExpression(
                                new DBSPI32Literal(4, true),
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true)),
                        new DBSPI32Literal(7)),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(8, true),
                                new DBSPI32Literal(9, true),
                                new DBSPI32Literal(10, true)),
                        new DBSPArrayExpression(
                                new DBSPI32Literal(11, true),
                                new DBSPI32Literal(12, true),
                                new DBSPI32Literal(13, true)),
                        new DBSPI32Literal(14))
        );
        DBSPZSetExpression result = DBSPZSetExpression.emptyWithElementType(
            new DBSPTypeTuple(
                    new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, true),
                    new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, true),
                    new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, false))
        );
        for (int i = 1; i < 4; i++)
            for (int j = 4; j < 7; j++) {
                DBSPExpression tuple = new DBSPTupleExpression(
                        new DBSPI32Literal(i, true),
                        new DBSPI32Literal(j, true),
                        new DBSPI32Literal(7));
                result.append(tuple);
            }
        for (int i = 8; i < 11; i++)
            for (int j = 11; j < 14; j++) {
                DBSPExpression tuple = new DBSPTupleExpression(
                        new DBSPI32Literal(i, true),
                        new DBSPI32Literal(j, true),
                        new DBSPI32Literal(14));
                result.append(tuple);
            }
        this.testQuery(ddl, query, new Change("ARR_TABLE", input), result);
    }

    @Test
    public void test2DArray() {
        String ddl = "CREATE TABLE ARR_TABLE (\n"
                + "VALS INTEGER ARRAY ARRAY)";
        String query = "SELECT *, CARDINALITY(VALS), VALS[1] FROM ARR_TABLE";
        this.testQuery(ddl, query);
    }

    @Test
    public void test2DArrayElements() {
        String ddl = "CREATE TABLE ARR_TABLE (\n"
                + "VALS INTEGER ARRAY ARRAY)";
        String query = "SELECT *, CARDINALITY(VALS), VALS[1], ELEMENT(VALS), ELEMENT(VALS[1]) FROM ARR_TABLE";
        this.testQuery(ddl, query);
    }

    @Test
    public void testConstants() {
        String query = "SELECT ARRAY[2,3][2], CARDINALITY(ARRAY[2,3]), ELEMENT(ARRAY[2])";
        this.testQuery(query, new Change(),
                new DBSPZSetExpression(
                        new DBSPTupleExpression(
                                new DBSPI32Literal(3, true),
                                new DBSPI32Literal(2),
                                new DBSPI32Literal(2, true))));
    }

    @Test
    public void testElementNull() {
        this.testQuery("", "SELECT ELEMENT(NULL)",
                new Change(),
                new DBSPZSetExpression(new DBSPTupleExpression(new DBSPNullLiteral())));
    }

    @Test
    public void testOutOfBounds() {
        this.runtimeConstantFail("SELECT ELEMENT(ARRAY [2, 3])", "array that does not have exactly 1 element");
    }

    @Test
    public void testArrayAppend() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY NOT NULL)";

        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true),
                                new DBSPI32Literal(4, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true),
                                new DBSPI32Literal(4, true))
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_APPEND(val, 4) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArrayAppendNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY)";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true),
                                new DBSPI32Literal(4, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true),
                                new DBSPI32Literal(4, true))
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_APPEND(val, 4) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArrayAppendInnerNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY NULL)";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)),
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)),
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)),
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true),
                                new DBSPI32Literal(4, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                DBSPLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true,true)),
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true),
                                new DBSPI32Literal(4, true))
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_APPEND(val, 4) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArrayMaxNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY)";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(3, true)
                ),
                new DBSPTupleExpression(
                        new DBSPI32Literal(7, true)
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_MAX(val) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArraySubquery() {
        String ddl = "CREATE TABLE PAIRS(x INT NOT NULL, s VARCHAR NOT NULL);";
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(10), new DBSPStringLiteral("hello")),
                new DBSPTupleExpression(
                        new DBSPI32Literal(5), new DBSPStringLiteral("there")));
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                    new DBSPArrayExpression(
                        new DBSPTupleExpression(
                            new DBSPI32Literal(5), new DBSPStringLiteral("there")),
                        new DBSPTupleExpression(
                            new DBSPI32Literal(10), new DBSPStringLiteral("hello"))
                    )));
        this.testQuery(ddl, "SELECT ARRAY(SELECT * FROM PAIRS)",
                new Change("PAIRS", input), result);
    }

    @Test
    public void testArrayMaxInnerNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY)";

        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                DBSPNullLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, true)),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(3, true)
                ),
                new DBSPTupleExpression(
                        new DBSPI32Literal(7, true)
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_MAX(val) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArrayMinNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY)";

        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(1, true)
                ),
                new DBSPTupleExpression(
                        new DBSPI32Literal(5, true)
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_MIN(val) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testArrayMinInnerNullable() {
        String ddl = "CREATE TABLE ARR_TBL(val INTEGER ARRAY)";

        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(1, true),
                                new DBSPI32Literal(2, true),
                                DBSPNullLiteral.none(new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, true)),
                                new DBSPI32Literal(3, true))
                ),
                new DBSPTupleExpression(
                        new DBSPArrayExpression(true,
                                new DBSPI32Literal(5, true),
                                new DBSPI32Literal(6, true),
                                new DBSPI32Literal(7, true))
                )
        );
        DBSPZSetExpression result = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(1, true)
                ),
                new DBSPTupleExpression(
                        new DBSPI32Literal(5, true)
                )
        );

        this.testQuery(ddl, "SELECT ARRAY_MIN(val) FROM ARR_TBL",
                new Change("ARR_TBL", input), result);
    }

    @Test
    public void testSafeOrdinal() {
        String sql = """
                SELECT a[SAFE_OFFSET(1)], a[SAFE_OFFSET(2)] FROM
                (SELECT ARRAY[1, 2] a)""";
        this.testQuery(sql, new Change(), new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPI32Literal(2, true),
                        new DBSPI32Literal())));
    }
}
