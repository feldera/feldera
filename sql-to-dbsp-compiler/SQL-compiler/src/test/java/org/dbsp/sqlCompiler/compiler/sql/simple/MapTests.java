package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.InputOutputChange;
import org.dbsp.sqlCompiler.compiler.sql.tools.InputOutputChangeStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.util.Linq;
import org.dbsp.util.Utf8String;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;


public class MapTests extends SqlIoTest {
    public DBSPCompiler compileQuery(String statements, String query) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.optimizationLevel = 0;
        compiler.options.ioOptions.quiet = false;
        compiler.submitStatementsForCompilation(statements);
        compiler.submitStatementForCompilation(query);
        return compiler;
    }

    void testQuery(String query, InputOutputChangeStream streams) {
        query = "CREATE VIEW V AS " + query;
        DBSPCompiler compiler = this.compileQuery("", query);
        this.getCCS(compiler, streams);
    }

    private void testQuery(String query, DBSPZSetExpression expression) {
        this.testQuery(query,
                new InputOutputChangeStream().addChange(
                        new InputOutputChange(new Change(), new Change("V", expression))));
    }

    @Test
    public void testDuplicateKeys() {
        var compiler = this.compileQuery("", "CREATE VIEW V AS SELECT MAP['hi', 1, 'hi', 2]");
        TestUtil.assertMessagesContain(compiler, "warning: Duplicate MAP key");
    }

    @Test
    public void mapLiteralTest() {
        this.qst("""
                 SELECT MAP['hi',2];
                  r
                 ---
                  { hi: 2 }
                 (1 row)""");
    }

    @Test
    public void mapIndexTest() {
        this.qst(""" 
                 SELECT MAP['hi',2]['hi'], MAP['hi',2]['x'];
                  e0 | e1
                 ---------
                  2  |
                 (1 row)""");
    }

    @Test
    public void mapBlackboxTest() {
        String query = "SELECT blackbox(MAP['hi',2])";
        DBSPType str = DBSPTypeString.varchar(false);
        this.testQuery(query, new DBSPZSetExpression(
                new DBSPTupleExpression(new DBSPMapExpression(
                        new DBSPTypeMap(
                                str,
                                new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, false),
                                false),
                        Linq.list(new DBSPStringLiteral(CalciteObject.EMPTY, str, Utf8String.fromJava("hi")),
                                new DBSPI32Literal(2))))));
    }

    @Test
    public void mapCardinalityTest() {
        this.qst("""
                SELECT CARDINALITY(MAP['hi',2]);
                 r
                ---
                 1
                (1 row)""");
    }

    @Test
    public void testMapSubquery() {
        var ccs = this.getCCS("""
               CREATE TABLE T(v varchar, x int);
               CREATE VIEW V AS SELECT MAP(SELECT * FROM T);""");
        ccs.stepWeightOne("INSERT INTO T VALUES('hello', 10), ('there', 5)", """
          map
        -------
         { hello: 10, there: 5 }""");
    }

    @Test
    public void testUnnestMap() {
        this.qst("""
                 select * from UNNEST(map['a', 12]);
                  k | v
                 -------
                  a | 12
                 (1 row)
                 
                 select * from UNNEST(map['a', 12, 'b', 15, 'c', NULL]);
                  k | v
                 -------
                  a | 12
                  b | 15
                  c |
                 (3 rows)
                 
                 WITH T(i, m) as (VALUES(1, MAP[1, 2, 3, 4]), (2, MAP[5, NULL]))
                 SELECT T.i, k, v FROM T CROSS JOIN UNNEST(T.m) AS pair(k, v);
                  i | k | v
                 -----------
                  1 | 1 | 2
                  1 | 3 | 4
                  2 | 5 |
                 (3 rows)""");
    }

    @Test
    public void nullMapKey() {
        this.statementsFailingInCompilation("CREATE VIEW V AS SELECT MAP[NULL, NULL]",
                "MAP key type cannot be NULL");
    }

    @Test
    public void testMapKeys() {
        this.qst("""
                SELECT map_keys(map['foo', 1, 'bar', 2]);
                 keys
                --------------
                 { bar, foo }
                (1 row)""");
    }

    @Test
    public void mapKeyVariant() {
        var ccs = this.getCCS("""
                create table j(j VARCHAR);
                
                create LOCAL view user_props AS
                SELECT PARSE_JSON(j) AS contacts FROM j;
                
                create view abc as
                WITH ref_profile AS (
                SELECT cast(contacts as MAP<varchar, variant>) contacts
                    FROM user_props
                ) SELECT key
                FROM ref_profile profile_0, UNNEST(MAP_KEYS(profile_0.contacts)) AS t(key)""");
        ccs.stepWeightOne("""
                INSERT INTO j VALUES('{ "a": "1", "b": 2, "c": [1, 2, 3], "d": null, "e": { "f": 1 } }');""", """
                 key
                -----
                 a
                 b
                 c
                 d
                 e""");
    }

    @Test
    public void testMapValues() {
        this.qst("""
                 SELECT map_values(map['foo', 1, 'bar', 2]);
                  r
                 --------
                  { 2, 1 }
                 (1 row)""");
    }

    @Test
    public void mapValuesVariant() {
        var ccs = this.getCCS("""
                create table j(j VARCHAR);
                
                create LOCAL view user_props AS
                SELECT PARSE_JSON(j) AS contacts FROM j;
                
                create view abc as
                WITH ref_profile AS (
                SELECT cast(contacts as MAP<varchar, variant>) contacts
                    FROM user_props
                ) SELECT TO_JSON(value)
                FROM ref_profile profile_0, UNNEST(MAP_VALUES(profile_0.contacts)) AS t(value)""");
        ccs.stepWeightOne("""
                INSERT INTO j VALUES('{ "a": "1", "b": 2, "c": [1, 2, 3], "d": null, "e": { "f": 1 } }');""", """
                 key
                -----
                 "1"
                 2
                 [1,2,3]
                 null
                 {"f":1}""");
    }

    @Test
    public void testMapConcat() {
        this.qst("""
                SELECT MAP_CONCAT(
                  MAP[ 1, 'a' ],
                  MAP[ 2, 'b' ]
                );
                +--------------+
                | EXPR$0       |
                +--------------+
                | {1: a, 2: b} |
                +--------------+
                (1 row)
                
                SELECT MAP_CONCAT(CAST(NULL AS MAP<INT, INT>), MAP[1, 2]);
                 r
                ----
                NULL
                (1 row)
                
                SELECT MAP_CONCAT(MAP[1, 'a'], MAP[1, 'b']);
                 r
                ----
                 {1: b}
                (1 row)
                
                SELECT MAP_CONCAT(MAP[1, 2], MAP[1.0, NULL]);
                 r
                ---
                 {1.0: NULL}
                (1 row)
                
                SELECT MAP_CONCAT(MAP[1, 2]);
                 r
                ---
                 {1: 2}
                (1 row)
                
                SELECT MAP_CONCAT(MAP[1, 2], MAP[1, 3], MAP[1, 4]);
                 r
                ---
                 {1: 4}
                (1 row)""");
    }

    @Test
    public void testCastMapKeyWithRowValue() {
        // A ROW, ARRAY or MAP value is copied out of the map before its conversion
        var ccs = this.getCCS("""
                CREATE TYPE cd AS (kind VARCHAR, status VARCHAR);
                CREATE TABLE DATA(m MAP<VARCHAR, INT ARRAY>, mm MAP<VARCHAR, MAP<VARCHAR, INT>>, am MAP<VARCHAR, INT> ARRAY);
                CREATE VIEW OUT AS SELECT
                  (CAST(MAP['k', CAST(ROW('a', 'on') AS cd)] AS MAP<VARCHAR, cd>)['k']).kind AS k,
                  SAFE_CAST(m AS MAP<CHAR(2), INT ARRAY>)['ab'][1] AS s,
                  SAFE_CAST(mm AS MAP<VARCHAR, MAP<VARCHAR, BIGINT>>)['a']['b'] AS sm,
                  SAFE_CAST(am AS MAP<VARCHAR, BIGINT> ARRAY)[1]['b'] AS sa
                FROM DATA;""").withStringTrim();
        ccs.stepWeightOne("INSERT INTO DATA VALUES (MAP['ab', ARRAY[1]], MAP['a', MAP['b', 1]], ARRAY[MAP['b', 1]])", """
                 k | s | sm | sa
                -----------------
                 a | 1 | 1  | 1""");
    }

    /** Lookups in maps with nullable keys.  Validated on DuckDB */
    @Test
    public void lookupNullableKeys() {
        var ccs = this.getCCS("""
                CREATE TABLE T(I INT, K VARCHAR, N INT NOT NULL, J INT);
                CREATE VIEW V AS SELECT
                  I, K, N, J,
                  MAP[I, 1][N] AS A,
                  MAP[I, 1][J] AS B,
                  MAP[K, J]['x'] AS C,
                  (CASE WHEN N > 1 THEN MAP[I, J] END)[N] AS D,
                  (CASE WHEN N > 1 THEN MAP[I, 1] END)[J] AS E,
                  MAP_CONTAINS_KEY(MAP[I, 1], N) AS F,
                  MAP_CONTAINS_KEY(MAP[I, 1], J) AS G
                FROM T;""");
        ccs.step("INSERT INTO T VALUES (1, 'x', 1, 1), (2, 'x', 2, 2), (2, 'y', 1, NULL), (3, 'x', 3, NULL);", """
                 I | K | N | J | A | B | C | D | E | F     | G    | weight
                -----------------------------------------------------------
                 1 | x| 1 | 1 | 1 | 1 | 1 |   |   | true  | true | 1
                 2 | x| 2 | 2 | 1 | 1 | 2 | 2 | 1 | true  | true | 1
                 2 | y| 1 |   |   |   |   |   |   | false |      | 1
                 3 | x| 3 |   | 1 |   |   |   |   | true  |      | 1""");
    }

    /** Lookups with an index type that has values which the key type does not have.  Validated on DuckDB */
    @Test
    public void lookupWiderIndex() {
        var ccs = this.getCCS("""
                CREATE TABLE T(K VARCHAR, B BIGINT, D DOUBLE, C DECIMAL(10, 2), I INT);
                CREATE VIEW V AS SELECT
                  K, B, C, I,
                  MAP['x', 1, 'y', 2][K] AS S,
                  MAP['x', 1, 'yy', 2][K] AS P,
                  MAP[1, 1, 2, 2][B] AS IB,
                  MAP[1, 1, 2, 2][D] AS ID,
                  MAP[1, 1, 2, 2][C] AS IC,
                  MAP[1.5, 1, 2.0, 2][C] AS DC,
                  MAP[1.5, 1, 2.0, 2][B] AS DB,
                  MAP[ARRAY[1], 1, ARRAY[2], 2][ARRAY[B]] AS AB,
                  MAP[INTERVAL '1' DAY, 1, INTERVAL '2' DAYS, 2][INTERVAL '1' HOUR * I] AS H
                FROM T;""");
        ccs.step("""
                INSERT INTO T VALUES
                  ('x', 1, 1.0, 1.0, 24),
                  ('xy', 3000000000, 1.5, 1.5, 25),
                  ('yy', 2, 2.0, 2.0, 48),
                  ('x ', -1, 1e20, 1.01, 0),
                  (NULL, NULL, NULL, NULL, NULL);""", """
                 K | B          | C    | I  | S | P | IB | ID | IC | DC | DB | AB | H | weight
                ------------------------------------------------------------------------------
                 x| 1           | 1.00 | 24 | 1 | 1 | 1  | 1  | 1  |    |    | 1  | 1 | 1
                 xy| 3000000000 | 1.50 | 25 |   |   |    |    |    | 1  |    |    |   | 1
                 yy| 2          | 2.00 | 48 |   | 2 | 2  | 2  | 2  | 2  | 2  | 2  | 2 | 1
                 x | -1         | 1.01 | 0  |   |   |    |    |    |    |    |    |   | 1
                NULL|           |      |    |   |   |    |    |    |    |    |    |   | 1""");
    }

    /** Lookups in map columns, mostly with constants.  Validated on DuckDB */
    @Test
    public void lookupConstantIndex() {
        var ccs = this.getCCS("""
                CREATE TABLE T(S MAP<SMALLINT, INT>, V MAP<VARCHAR(2), INT>, D MAP<DECIMAL(5, 2), INT>, I INT);
                CREATE VIEW W AS SELECT
                  I, S[I] AS SI, S[1] AS S1, S[100000] AS SB, S[1.5] AS SD,
                  V['ab'] AS V2, V['abc'] AS V3,
                  D[I] AS DI, D[2] AS D2, D[1.5] AS D1, D[1.501] AS DL, D[12345] AS DB
                FROM T;""");
        ccs.step("""
                INSERT INTO T VALUES
                  (MAP[1, 1, 2, 2], MAP['ab', 1, 'c', 2], MAP[1.5, 1, 2.0, 2], 2),
                  (MAP[1, 1, 2, 2], MAP['ab', 1, 'c', 2], MAP[1.5, 1, 2.0, 2], 2000000000),
                  (NULL, NULL, NULL, 1);""", """
                 I          | SI | S1 | SB | SD | V2 | V3 | DI | D2 | D1 | DL | DB | weight
                ---------------------------------------------------------------------------
                 2          | 2  | 1  |    |    | 1  |    | 2  | 2  | 1  |    |    | 1
                 2000000000 |    | 1  |    |    | 1  |    |    | 2  | 1  |    |    | 1
                 1          |    |    |    |    |    |    |    |    |    |    |    | 1""");
    }

    /** Like '=', a lookup compares a REAL and a DECIMAL as REAL.  Validated on DuckDB */
    @Test
    public void lookupReal() {
        var ccs = this.getCCS("""
                CREATE TABLE T(C DECIMAL(10, 2), R REAL, MR MAP<REAL, INT>, MC MAP<DECIMAL(10, 2), INT>);
                CREATE VIEW V AS SELECT
                  C, C = R AS E,
                  MAP[CAST(0.1 AS REAL), 1][C] AS RC, MAP[0.1, 1][R] AS CR,
                  MR[C] AS IR, MC[R] AS IC,
                  MAP_CONTAINS_KEY(MAP[CAST(0.1 AS REAL), 1], C) AS KR, MAP_CONTAINS_KEY(MAP[0.1, 1], R) AS KC,
                  MAP_CONTAINS_KEY(MR, C) AS HR, MAP_CONTAINS_KEY(MC, R) AS HC
                FROM T;""");
        ccs.step("""
                INSERT INTO T VALUES
                  (0.1, 0.1, MAP[CAST(0.1 AS REAL), 1], MAP[0.1, 1]),
                  (0.11, 0.11, MAP[CAST(0.1 AS REAL), 1], MAP[0.1, 1]),
                  (NULL, NULL, MAP[CAST(0.1 AS REAL), 1], MAP[0.1, 1]);""", """
                 C    | E    | RC | CR | IR | IC | KR    | KC    | HR    | HC    | weight
                --------------------------------------------------------------------------
                 0.10 | true | 1  | 1  | 1  | 1  | true  | true  | true  | true  | 1
                 0.11 | true |    |    |    |    | false | false | false | false | 1
                      |      |    |    |    |    |       |       |       |       | 1""");
    }

    /** Lookups with constant maps and indexes.  Validated on DuckDB */
    @Test
    public void constantLookups() {
        var ccs = this.getCCS("""
                CREATE VIEW V AS SELECT
                  MAP['x', 1]['x'] AS A, MAP['x', 1]['xy'] AS B,
                  MAP[1, 10][1.0] AS C, MAP[1, 10][1.5] AS D, MAP[1, 10][3000000000] AS E,
                  MAP[1, 10][CAST(1 AS SMALLINT)] AS F, MAP[1.5, 10, 2.25, 20][1.50] AS G,
                  MAP_CONTAINS_KEY(MAP[1, 10], 1.0) AS H, MAP_CONTAINS_KEY(MAP[1, 10], 1.5) AS I;""");
        ccs.step("", """
                 A | B | C  | D | E | F  | G  | H    | I     | weight
                ------------------------------------------------------
                 1 |   | 10 |   |   | 10 | 10 | true | false | 1""");
    }

    @Test
    public void searchedValueTypeWarning() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(M MAP<SMALLINT, INT>, F MAP<DOUBLE, INT>, A SMALLINT ARRAY, B BIGINT, S SMALLINT);
                CREATE VIEW V AS SELECT M[B] AS A, M[1.5] AS C, ARRAY_REMOVE(A, B) AS R FROM T;
                CREATE VIEW U AS SELECT ARRAY_CONTAINS(A, B) AS C, ARRAY_POSITION(A, B) AS P, MAP_CONTAINS_KEY(M, B) AS K FROM T;
                CREATE VIEW W AS SELECT M[S] AS A, M[1] AS C, M[1.0] AS D, F[B] AS E, ARRAY_REMOVE(A, S) AS R,
                  ARRAY_CONTAINS(ARRAY[1, 2], B) AS K FROM T;""");
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: Searched value type: The value has type BIGINT, but the keys of the MAP have type SMALLINT; \
                a value that SMALLINT cannot represent is not found
                    2|CREATE VIEW V AS SELECT M[B] AS A, M[1.5] AS C, ARRAY_REMOVE(A, B) AS R FROM T;
                                              ^^^^""");
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: Searched value type: The value has type DECIMAL(2, 1), but the keys of the MAP have type SMALLINT; \
                a value that SMALLINT cannot represent is not found
                    2|CREATE VIEW V AS SELECT M[B] AS A, M[1.5] AS C, ARRAY_REMOVE(A, B) AS R FROM T;
                                                         ^^^^^^""");
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: Searched value type: The value has type BIGINT, but the elements of the ARRAY have type SMALLINT; \
                a value that SMALLINT cannot represent is not found
                    2|CREATE VIEW V AS SELECT M[B] AS A, M[1.5] AS C, ARRAY_REMOVE(A, B) AS R FROM T;
                                                                      ^^^^^^^^^^^^^^^^^^""");
        // Three in V, and three in U; the searches in W find all values
        Assert.assertEquals(6, Utilities.countMatches(compiler.messages.toString(), "warning: Searched value type"));
    }
}
