package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.util.Linq;
import org.junit.Test;

import java.util.List;

public class StructTests extends SqlIoTest {
    @Test
    public void issue3262() {
        // Duplicates a test from CatalogTests, since programs with handles cannot be used to generate Rust tests.
        var ccs = this.getCCS("""
                        CREATE TABLE fails (named_pairs MAP<VARCHAR, ROW(k VARCHAR, v VARCHAR)>);
                        CREATE VIEW V AS SELECT named_pairs['a'].k FROM fails;""");
        ccs.stepWeightOne("INSERT INTO fails VALUES(MAP['a', ROW('2', '3'), 'b', NULL])",
                """
                 result
                --------
                 2""");
    }

    @Test
    public void issue7037() {
        var ccs = this.getCCS("""
                CREATE TYPE k AS (a VARCHAR NULL, b VARCHAR NULL);
                CREATE TABLE t(before_json VARCHAR, after_json VARCHAR);
                CREATE LOCAL VIEW typed AS
                SELECT CAST(PARSE_JSON(t.after_json) AS k) AS after_key,
                       CAST(PARSE_JSON(t.before_json) AS k) AS before_key
                FROM t;
                CREATE VIEW v AS
                SELECT COALESCE(x.after_key.a, x.before_key.a) AS c,
                       CASE WHEN x.after_key.a IS NULL THEN x.before_key.a ELSE x.after_key.a END AS w
                FROM typed x;""");
        // Results validated using postgres, with jsonb extraction standing in for the struct cast:
        // WITH t(before_json, after_json) AS (VALUES ('{"a": "b1"}', '{"a": "a1"}'),
        //   ('{"a": "b2"}', '{"b": "y"}'), (NULL, '{"a": "a3"}'), ('{"a": "b4"}', NULL), (NULL, NULL))
        // SELECT COALESCE(after_json::jsonb->>'a', before_json::jsonb->>'a') AS c,
        //   CASE WHEN after_json::jsonb->>'a' IS NULL THEN before_json::jsonb->>'a'
        //        ELSE after_json::jsonb->>'a' END AS w
        // FROM t;
        ccs.withStringTrim().stepWeightOne("""
                INSERT INTO t VALUES ('{"a": "b1"}', '{"a": "a1"}'),
                                     ('{"a": "b2"}', '{"b": "y"}'),
                                     (NULL, '{"a": "a3"}'),
                                     ('{"a": "b4"}', NULL),
                                     (NULL, NULL);""", """
                 c  | w
                ---------
                 a1 | a1
                 b2 | b2
                 a3 | a3
                 b4 | b4
                NULL|NULL""");
    }

    @Test
    public void insertNullStructAmongConstructedRows() {
        var ccs = this.getCCS("""
                CREATE TYPE point AS (x INT, y INT);
                CREATE TABLE T(p point);
                CREATE VIEW V AS SELECT p.x AS x FROM T;""");
        ccs.step("INSERT INTO T VALUES(point(1, 2)), (NULL), (point(3, 4))", """
                 x | weight
                ------------
                 1 | 1
                 3 | 1
                   | 1""");
    }

    @Test
    public void rowTest() {
        String sql = """
                CREATE TABLE t(
                    group_id bigint,
                    x bigint,
                    y bigint,
                    z bigint
                );

                CREATE VIEW v2 AS
                    SELECT group_id,
                        ARG_MAX(z, (x,y))
                    FROM t
                    group by group_id;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("INSERT INTO T VALUES(0, 1, 2, 3), (0, 1, 1, 1), (4, 5, 6, 7);",
                """
                 group_id | z
                --------------
                 0        | 3
                 4        | 7""");
    }

    @Test
    public void nestedStructTest() {
        String sql = """
            CREATE TYPE address_typ AS (
               street          VARCHAR(30),
               city            VARCHAR(30),
               state           CHAR(2),
               postal_code     VARCHAR(6));
            CREATE TYPE person_typ AS (
               firstname       VARCHAR(30),
               lastname        VARCHAR(30),
               address         ADDRESS_TYP);
            CREATE TABLE PERS(p0 PERSON_TYP, p1 PERSON_TYP);
            CREATE VIEW V AS
            SELECT PERS.p0.address FROM PERS
            WHERE PERS.p0.firstname = 'Mike'""";
        CompilerCircuitStream ccs = this.getCCS(sql);
        DBSPExpression address0 = new DBSPTupleExpression(true,
                new DBSPStringLiteral("Broadway", true),
                new DBSPStringLiteral("New York", true),
                new DBSPStringLiteral("NY", true),
                new DBSPStringLiteral("10000", true)
        );
        DBSPExpression person0 = new DBSPTupleExpression(true,
                new DBSPStringLiteral("Mike", true),
                new DBSPStringLiteral("John", true),
                address0
        );
        DBSPExpression pair = new DBSPTupleExpression(person0, person0);
        DBSPZSetExpression input = new DBSPZSetExpression(pair);
        DBSPZSetExpression output = new DBSPZSetExpression(new DBSPTupleExpression(address0));
        ccs.addPair(new Change("PERS", input), new Change("V", output));
    }

    @Test
    public void structConstructorTest() {
        String ddl = """
            CREATE TYPE address_typ AS (
               street          VARCHAR(30),
               city            VARCHAR(30),
               state           CHAR(2),
               postal_code     VARCHAR(6));
            CREATE TYPE person_typ AS (
               firstname       VARCHAR(30),
               lastname        VARCHAR(30),
               address         ADDRESS_TYP);
            CREATE TABLE PERS(p0 PERSON_TYP, p1 PERSON_TYP);
            CREATE VIEW V0 AS
            SELECT address_typ(PERS.p0.address.street, PERS.p1.address.city, 'CA', '90000') FROM PERS;
            """;
        CompilerCircuitStream ccs = this.getCCS(ddl);
        DBSPExpression address0 = new DBSPTupleExpression(true,
                new DBSPStringLiteral("Broadway", true),
                new DBSPStringLiteral("New York", true),
                new DBSPStringLiteral("NY", true),
                new DBSPStringLiteral("10000", true)
        );
        DBSPExpression person0 = new DBSPTupleExpression( true,
                new DBSPStringLiteral("Mike", true),
                new DBSPStringLiteral("John", true),
                address0
        );
        DBSPExpression pair = new DBSPTupleExpression(person0, person0);
        DBSPZSetExpression input = new DBSPZSetExpression(pair);
        DBSPZSetExpression output = new DBSPZSetExpression(new DBSPTupleExpression(
                new DBSPTupleExpression(
                        new DBSPStringLiteral("Broadway", true),
                        new DBSPStringLiteral("New York", true),
                        new DBSPStringLiteral("CA", true),
                        new DBSPStringLiteral("90000", true))));
        ccs.addPair(new Change("PERS", input), new Change("V0", output));
    }

    @Test
    public void issue3671() {
        this.getCCS("""
                CREATE TABLE row_of_arr_tbl(
                c2 ROW(i2 INT ARRAY NULL, v2 VARCHAR ARRAY NOT NULL));

                CREATE VIEW v AS SELECT
                row_of_arr_tbl.c2.i2[2],
                row_of_arr_tbl.c2.v2[2],
                row_of_arr_tbl.c2[2][2]
                FROM row_of_arr_tbl;""");
    }

    @Test
    public void structArrayTest() {
        String ddl = """
            CREATE TYPE address_typ AS (street VARCHAR ARRAY);
            CREATE TABLE PERS(p0 address_typ);
            CREATE VIEW V AS SELECT PERS.p0.street[1] FROM PERS;
            """;
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPExpression pers = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                    new DBSPStringLiteral("Broadway", true),
                    new DBSPStringLiteral("5th Avenue", true),
                    new DBSPStringLiteral("1st Street", true)));
        DBSPZSetExpression input = new DBSPZSetExpression(new DBSPTupleExpression(pers));
        DBSPZSetExpression output = new DBSPZSetExpression(new DBSPTupleExpression(
                        new DBSPStringLiteral("Broadway", true)));
        ccs.addPair(new Change("PERS", input), new Change("V", output));
    }

    @Test
    public void unnestStructTest() {
        String ddl = """
            CREATE TYPE address_typ AS (
               street          VARCHAR ARRAY);
            CREATE TABLE PERS(p0 address_typ);
            CREATE VIEW V AS SELECT st FROM PERS, UNNEST(PERS.p0.street) AS st;""";
        CompilerCircuitStream ccs = this.getCCS(ddl);
        DBSPExpression pers = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPStringLiteral("Broadway", true),
                        new DBSPStringLiteral("5th Avenue", true),
                        new DBSPStringLiteral("1st Street", true)));
        DBSPZSetExpression input = new DBSPZSetExpression(new DBSPTupleExpression(pers));
        DBSPZSetExpression output = new DBSPZSetExpression(
                new DBSPTupleExpression(
                        new DBSPStringLiteral("Broadway", true)),
                new DBSPTupleExpression(
                        new DBSPStringLiteral("5th Avenue", true)),
                new DBSPTupleExpression(
                        new DBSPStringLiteral("1st Street", true)));
        ccs.addPair(new Change("PERS", input), new Change("V", output));
    }

    @Test
    public void unnestStructVecStructTest() {
        String ddl = """
            CREATE TYPE simple AS (s INT, t BOOLEAN);
            CREATE TYPE vec AS (fields SIMPLE ARRAY);
            CREATE TABLE T(col vec);
            CREATE VIEW V AS SELECT A.* FROM (T CROSS JOIN UNNEST(T.col.fields) A)""";
        CompilerCircuitStream ccs = this.getCCS(ddl);
        DBSPBoolLiteral t = new DBSPBoolLiteral(true, true);
        DBSPExpression t0 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(0, true), t),
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(1, true), t),
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(2, true), t)));
        DBSPExpression t1 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(3, true), t),
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(4, true), t),
                        new DBSPTupleExpression(
                                true, new DBSPI32Literal(5, true), t)));
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(t0),
                new DBSPTupleExpression(t1));
        DBSPZSetExpression output = new DBSPZSetExpression(
                new DBSPTupleExpression(new DBSPI32Literal(0, true), t),
                new DBSPTupleExpression(new DBSPI32Literal(1, true), t),
                new DBSPTupleExpression(new DBSPI32Literal(2, true), t),
                new DBSPTupleExpression(new DBSPI32Literal(3, true), t),
                new DBSPTupleExpression(new DBSPI32Literal(4, true), t),
                new DBSPTupleExpression(new DBSPI32Literal(5, true), t));
        ccs.addPair(new Change("T", input), new Change("V", output));
    }

    @Test
    public void selectiveUnnestStructVecStructTest() {
        String ddl = """
            CREATE TYPE simple AS (s INT, t BOOLEAN);
            CREATE TYPE vec AS (fields SIMPLE ARRAY);
            CREATE TABLE T(col vec);
            CREATE VIEW V AS SELECT A.s + 1 FROM (T CROSS JOIN UNNEST(T.col.fields) A)""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPBoolLiteral t = new DBSPBoolLiteral(true, true);
        DBSPExpression t0 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(0, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(1, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(2, true), t), true)));
        DBSPExpression t1 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(3, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(4, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(5, true), t), true)));
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(t0),
                new DBSPTupleExpression(t1));
        DBSPZSetExpression output = new DBSPZSetExpression(
                new DBSPTupleExpression(new DBSPI32Literal(1, true)),
                new DBSPTupleExpression(new DBSPI32Literal(2, true)),
                new DBSPTupleExpression(new DBSPI32Literal(3, true)),
                new DBSPTupleExpression(new DBSPI32Literal(4, true)),
                new DBSPTupleExpression(new DBSPI32Literal(5, true)),
                new DBSPTupleExpression(new DBSPI32Literal(6, true)));
        ccs.addPair(new Change("T", input), new Change("V", output));
    }

    @Test
    public void selectiveUnnestStructVecStructTestOrdinality() {
        String ddl = """
            CREATE TYPE simple AS (s INT, t BOOLEAN);
            CREATE TYPE vec AS (fields SIMPLE ARRAY);
            CREATE TABLE T(col vec);
            CREATE VIEW V AS SELECT A.s + 1 FROM (T CROSS JOIN UNNEST(T.col.fields) WITH ORDINALITY A)""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPBoolLiteral t = new DBSPBoolLiteral(true, true);
        DBSPExpression t0 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(0, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(1, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(2, true), t), true)));
        DBSPExpression t1 = new DBSPTupleExpression(true,
                new DBSPArrayExpression(true,
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(3, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(4, true), t), true),
                        new DBSPTupleExpression(Linq.list(new DBSPI32Literal(5, true), t), true)));
        DBSPZSetExpression input = new DBSPZSetExpression(
                new DBSPTupleExpression(t0),
                new DBSPTupleExpression(t1));
        DBSPZSetExpression output = new DBSPZSetExpression(
                new DBSPTupleExpression(new DBSPI32Literal(1, true)),
                new DBSPTupleExpression(new DBSPI32Literal(2, true)),
                new DBSPTupleExpression(new DBSPI32Literal(3, true)),
                new DBSPTupleExpression(new DBSPI32Literal(4, true)),
                new DBSPTupleExpression(new DBSPI32Literal(5, true)),
                new DBSPTupleExpression(new DBSPI32Literal(6, true)));
        ccs.addPair(new Change("T", input), new Change("V", output));
    }

    @Test
    public void structArrayStructTest() {
        String ddl = """
            CREATE TYPE address_typ AS (
               street          VARCHAR(30),
               city            VARCHAR(30),
               state           CHAR(2),
               postal_code     VARCHAR(6));
            CREATE TYPE person_typ AS (
               firstname       VARCHAR(30),
               lastname        VARCHAR(30),
               address         ADDRESS_TYP ARRAY);
            CREATE TABLE PERS(p0 PERSON_TYP);
            CREATE VIEW V AS SELECT PERS.p0.address[1] FROM PERS WHERE PERS.p0.firstname = 'Mike';
            """;
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPExpression address0 = new DBSPTupleExpression(true,
                new DBSPStringLiteral("Broadway", true),
                new DBSPStringLiteral("New York", true),
                new DBSPStringLiteral("NY", true),
                new DBSPStringLiteral("10000", true)
        );
        DBSPExpression person0 = new DBSPTupleExpression(true,
                new DBSPStringLiteral("Mike", true),
                new DBSPStringLiteral("John", true),
                new DBSPArrayExpression(true, address0, address0)
        );
        DBSPExpression data = new DBSPTupleExpression(person0);
        DBSPZSetExpression input = new DBSPZSetExpression(data);
        DBSPZSetExpression output = new DBSPZSetExpression(new DBSPTupleExpression(address0));
        ccs.addPair(new Change("PERS", input), new Change("V", output));
    }

    @Test
    public void nullableStruct() {
        String ddl = """
            CREATE TYPE address_typ AS (
               id       INTEGER,
               code     VARCHAR);
            CREATE TABLE Address(a ADDRESS_TYP);
            CREATE VIEW V AS SELECT Address.a.code FROM Address WHERE Address.a.id = 1;
            """;
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        DBSPType tuple = new DBSPTypeTuple(
                new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, true),
                DBSPTypeString.varchar(true)
        ).withMayBeNull(true);
        DBSPExpression address0 = tuple.none();
        DBSPZSetExpression input = new DBSPZSetExpression(new DBSPTupleExpression(address0));
        ccs.addPair(new Change("Address", input), new Change());
    }

    @Test
    public void constructorWithNullFieldsIsNotNull() {
        // As for ROW, a value of a user-defined type whose fields are all NULL is not NULL
        var ccs = this.getCCS("""
                CREATE TYPE sx AS (i INT, s VARCHAR, a INT ARRAY);
                CREATE VIEW V AS SELECT sx(NULL, NULL, NULL) IS NULL AS n;""");
        ccs.stepWeightOne("", """
                 n
                ---
                 false""");
    }

    @Test
    public void unnestSingleFieldRowColumnName() {
        // The column of an aliased UNNEST over an array of ROW values with one field
        // has the name of the field, not the name of the alias
        var ccs = this.getCCS("""
                CREATE TABLE data(arr ROW(name VARCHAR) ARRAY, country VARCHAR);
                CREATE LOCAL VIEW u AS SELECT * FROM data, UNNEST(arr) AS city;
                CREATE VIEW v AS SELECT name, country FROM u;""");
        ccs.withStringTrim().stepWeightOne(
                "INSERT INTO data VALUES(ARRAY[ROW('Paris'), ROW('Lyon')], 'France')", """
                 name  | country
                -----------------
                 Paris | France
                 Lyon  | France""");
    }

    @Test
    public void issue8636() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE orders (id INT, qty INT, item ROW(name VARCHAR, "Size" INT));
                CREATE VIEW v AS
                SELECT id,
                       CAST(ROW(qty) AS ROW(q INT NULL))['q'] AS q,
                       CAST(ROW(id, qty) AS ROW(i INT, q INT NULL))[2] AS second,
                       s['Q'] AS upper_case,
                       item['NAME'] AS name,
                       item['size'] AS size
                FROM (SELECT *, CAST(ROW(qty) AS ROW(q INT NULL)) AS s FROM orders) AS o;""");
        ccs.withStringTrim().stepWeightOne(
                "INSERT INTO orders VALUES (1, 5, ROW('pen', 7)), (2, NULL, NULL)", """
                 id | q | second | upper_case | name | size
                --------------------------------------------
                 1  | 5 | 5      | 5          | pen  | 7
                 2  |   |        |            |NULL  |""");
    }

    /** The names of the fields of a ROW must differ in more than case, like in DuckDB */
    @Test
    public void rowFieldsWithTheSameName() {
        String error = "ROW type with two fields named 'A'; the names must differ in more than case";
        for (String type : List.of("ROW(\"a\" INT, \"A\" INT)", "ROW(\"a\" INT, \"A\" INT) ARRAY",
                "MAP<INT, ROW(x ROW(\"a\" INT, \"A\" INT))>")) {
            this.statementsFailingInCompilation("CREATE TABLE t (r " + type + ")", error);
            this.statementsFailingInCompilation("CREATE VIEW v AS SELECT CAST(NULL AS " + type + ") AS r", error);
            this.statementsFailingInCompilation("CREATE VIEW v AS SELECT SAFE_CAST(NULL AS " + type + ") AS r", error);
        }
        this.statementsFailingInCompilation("CREATE TYPE q AS (\"a\" INT, \"A\" INT)", error);
        this.statementsFailingInCompilation("CREATE VIEW v AS SELECT ROW(1 AS \"a\", 2 AS \"A\") AS r", error);
        this.statementsFailingInCompilation("CREATE TABLE t (r ROW(a INT, A INT))",
                "ROW type with two fields named 'a'");
        // The columns of tables and views have no such limit
        this.getCC("""
                CREATE TABLE t ("a" INT, "A" INT);
                CREATE VIEW v AS SELECT ROW("a", "A") AS r, "a", "A" FROM t;""");
    }
}
