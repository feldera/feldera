package org.dbsp.sqlCompiler.compiler.sql;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPInputMapWithWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeStruct;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/** Tests that emit Rust code using the catalog. */
public class CatalogTests extends BaseSQLTests {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions result = super.testOptions();
        // result.ioOptions.sqlNames = true;
        result.ioOptions.emitHandles = false;
        result.languageOptions.unrestrictedIOTypes = false;
        return result;
    }

    @Test
    public void issue5957() {
        var ccs = this.getCCS("CREATE TABLE T(used INTEGER, unused INTEGER)" +
                " with ('skip_unused_columns' = 'true', 'connectors' = '[]');");
        String rust = ccs.getRustSources();
        Assert.assertTrue(rust.contains("\"skip_unused_columns\":{\"value\":\"true\""));
    }

    @Test
    public void issue5350() {
        this.getCCS("""
                CREATE TABLE test_data (
                    username VARCHAR NOT NULL,
                    kafka_timestamp VARIANT DEFAULT CONNECTOR_METADATA()
                ) WITH ('connectors' = '[
                    {
                        "format":{
                            "name":"avro",
                            "config": {
                                "update_format":"raw",
                                "registry_urls": ["http://localhost:18081/"]
                            }
                        },
                        "transport":{
                            "name":"kafka_input",
                            "config": {
                                "topic":"test_topic",
                                "start_from":"latest",
                                "bootstrap.servers":"localhost:19092",
                                "include_timestamp": true
                            }
                        }
                    }
                    ]',
                    'append_only'='false',
                    'materialized' = 'true'
                );""");
    }

    @Test
    public void issue6957() {
        var ccs = this.getCCS("""
                CREATE TABLE T(
                  W VARCHAR NOT NULL DEFAULT COALESCE(CAST(CONNECTOR_METADATA()['topic'] AS VARCHAR), '')
                );""");
        String rust = ccs.getRustSources();
        Assert.assertTrue(rust.contains("connector_metadata: &Option<SqlVariant>"));
    }

    /** The parts of a default value that do not depend on the connector metadata are computed once,
     * in the initializer of a static. */
    @Test
    public void issue8525() {
        // The primary key adds a second struct with the same default values
        var ccs = this.getCCS("""
                CREATE TABLE T(
                  ID INT NOT NULL PRIMARY KEY,
                  J VARIANT DEFAULT PARSE_JSON('{"a": 1}'),
                  C VARIANT DEFAULT COALESCE(CONNECTOR_METADATA()['topic'], PARSE_JSON('"none"')),
                  R VARIANT DEFAULT CONNECTOR_METADATA()[TO_JSON(PARSE_JSON('1'))][TO_JSON(PARSE_JSON('1'))],
                  M VARIANT DEFAULT CONNECTOR_METADATA()
                );""");
        int initializers = 0;
        for (String line : ccs.getRustSources().split("\n")) {
            boolean initializer = line.contains(".init(move || ");
            if (line.contains("parse_json_")) {
                Assert.assertTrue(line, initializer);
                initializers++;
            }
            if (line.contains("*connector_metadata"))
                Assert.assertFalse(line, initializer);
        }
        // J, C, and R have one static each, in two structs
        Assert.assertEquals(6, initializers);
    }

    /** CI compiles this program to several crates: the crate of each table needs the functions
     * and the tuples that only the default values use. */
    @Test
    public void functionsInDefaultValues() {
        this.getCCS("""
                CREATE TYPE S AS (a0 INT, a1 INT, a2 INT, a3 INT, a4 INT, a5 INT,
                                  a6 INT, a7 INT, a8 INT, a9 INT, a10 INT, a11 INT);
                CREATE FUNCTION G(x INT) RETURNS INT AS x + 1;
                CREATE FUNCTION H(s S) RETURNS INT AS s.a1;
                CREATE TABLE T(A INT, D INT DEFAULT G(4));
                CREATE TABLE U(A INT, D INT DEFAULT H(S(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)));
                CREATE TABLE P(A INT NOT NULL PRIMARY KEY, D INT DEFAULT G(4));
                CREATE TABLE L(A INT NOT NULL PRIMARY KEY LATENESS 5, D INT DEFAULT G(4));""");
    }

    /** Default values of columns with structured types */
    @Test
    public void structuredDefaultValues() {
        String columns = """
                  N S DEFAULT NULL,
                  D S DEFAULT S(1, 'x'),
                  R S NOT NULL DEFAULT S(1, 'x'),
                  W ROW(P INT, Q ROW(X INT, Y INT)) DEFAULT ROW(1, ROW(2, 3)),
                  L S ARRAY DEFAULT ARRAY[S(1, 'x'), S(2, 'y')],
                  M MAP<VARCHAR, S> DEFAULT MAP['k', S(1, 'x')],
                  C S DEFAULT S(CAST(CONNECTOR_METADATA()['x'] AS INT), 'x'));
                """;
        // The primary key adds a struct where each column is optional
        this.getCCS("CREATE TYPE S AS (P INT, Q VARCHAR);\n" +
                "CREATE TABLE T(A INT, " + columns +
                "CREATE TABLE K(A INT NOT NULL PRIMARY KEY, " + columns);
    }

    @Test
    public void issue4019a() {
        this.getCCS("""
                CREATE TABLE row_tbl(
                id INT,
                c1 INT NOT NULL,
                c2 VARCHAR,
                c3 VARCHAR);
                
                CREATE VIEW row_arg_max_distinct AS SELECT
                ARG_MAX(DISTINCT ROW(c1, c2, c3), c2) AS c1
                FROM row_tbl;""");
    }

    @Test
    public void issue4019b() {
        this.getCCS("""
                CREATE TABLE row_tbl(
                id INT,
                c1 INT NOT NULL,
                c2 VARCHAR,
                c3 VARCHAR);
                
                CREATE MATERIALIZED VIEW row_array_agg_distinct AS SELECT
                ARRAY_AGG(DISTINCT ROW(c2, c3)) AS c1, ARRAY_AGG(DISTINCT c1) AS c2
                FROM row_tbl;""");
    }

    @Test
    public void issue4019() {
        var ccs = this.getCCS("""
                CREATE TABLE input (
                  "someField" VARCHAR NOT NULL
                ) WITH (
                  'connectors' = '[
                    {
                      "transport": {
                          "name": "kafka_input",
                          "config": {
                              "topic": "input-topic",
                              "start_from": "earliest",
                              "bootstrap.servers": "broker:29092"
                          }
                      },
                    "format": {
                      "name": "avro",
                      "config": {
                        "registry_urls": ["http://schema-registry:8082"],
                        "update_format": "raw"
                      }
                    }
                  }]',
                  'materialized' = 'true'
                );
                
                CREATE VIEW output ("someField")
                WITH (
                  'connectors' = '[
                  {
                    "transport": {
                        "name": "kafka_output",
                        "config": {
                            "topic": "output-topic",
                            "auto.offset.reset": "earliest",
                            "bootstrap.servers": "broker:29092"
                        }
                    },
                    "format": {
                      "name": "avro",
                      "config": {
                        "registry_urls": ["http://schema-registry:8082"],
                        "update_format": "raw"
                      }
                    }
                  }
                  ]'
                )
                AS SELECT
                  "someField" AS "someField"
                FROM input;""");
        var node = ccs.compiler.getIOMetadataAsJson();
        ArrayNode outputs = (ArrayNode) node.get("outputs");
        for (var out: outputs) {
            if (out.get("name").asText().equals("output")) {
                ArrayNode fields = (ArrayNode) out.get("fields");
                Assert.assertEquals(1, fields.size());
                JsonNode field = fields.get(0);
                Assert.assertTrue(field.get("case_sensitive").asBoolean());
                Assert.assertEquals("someField", field.get("name").asText());
            }
        }
    }

    @Test
    public void cloudIssue818() {
        this.getCCS("""
                create table data(
                    id int,
                    name varchar
                ) with (
                    'connectors' = '[{
                        "transport": {
                            "name": "datagen",
                            "config": {
                                "plan": [{
                                    "rate": 1000,
                                    "limit": 20000
                                }]
                            }
                        }
                    }]'
                );
                create view v0 as select * from data;""");
    }

    @Test
    public void issue3902() {
        var ccs = this.getCCS("""
                CREATE TABLE tbl(row_row ROW(v1 ROW(v11 VARCHAR NULL), v2 ROW(v21 VARCHAR NULL)));
                CREATE MATERIALIZED VIEW v AS SELECT *  FROM tbl;""");
        InnerVisitor checkStruct = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPTypeStruct type) {
                if (type.fields.size() == 2) {
                    // Before the bug was fixes the two fields had the same type
                    List<ProgramIdentifier> names = Linq.list(type.getFieldNames());
                    Assert.assertEquals(2, names.size());
                    DBSPType f0 = type.getFieldType(names.get(0));
                    DBSPType f1 = type.getFieldType(names.get(1));
                    Assert.assertFalse(f0.sameType(f1));
                }
            }
        };
        ccs.visit(checkStruct.getCircuitVisitor(false));
    }

    @Test
    public void testOver() {
        var ccs = this.getCCS("""
                CREATE TABLE table_name (
                    id INT NOT NULL PRIMARY KEY,
                    customer_id INT NOT NULL,
                    timestamp_column TIMESTAMP NOT NULL LATENESS INTERVAL 0 DAYS,
                    column_name DECIMAL(10, 2) NOT NULL
                );

                CREATE VIEW V AS SELECT
                    customer_id,
                    timestamp_column,
                    column_name,
                    SUM(column_name) OVER (
                        PARTITION BY customer_id, DATE_TRUNC(timestamp_column, MONTH)
                        ORDER BY timestamp_column
                        RANGE BETWEEN INTERVAL 31 DAYS PRECEDING AND CURRENT ROW
                    ) AS cumulative_sum
                FROM
                    table_name;
                """);
        // Note: we compile without -i, so there are fewer GC operators than expected
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int imww = 0;
            int retain = 0;

            // Check that InputMapWithWaterline is NOT GC-ed: the LATENESS
            // column is not part of the primary key, so every key can still be
            // updated and the input trace must retain all rows.
            @Override
            public void postorder(DBSPIntegrateTraceRetainValuesOperator node) {
                this.retain++;
            }

            @Override
            public void postorder(DBSPInputMapWithWaterlineOperator operator) {
                this.imww++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.imww);
                Assert.assertEquals(0, this.retain);
            }
        });
    }

    @Test
    public void issue3615() {
        this.statementsFailingInCompilation("""
                CREATE TABLE example (
                    inserted_xid BIGINT not null,
                    deleted_xid BIGINT not null default null
                );""", "Nullable default value assigned to non-null column 'deleted_xid'");
    }

    @Test
    public void issue3262() {
        this.getCCS("""
                  CREATE TABLE T(p MAP<VARCHAR, ROW(k VARCHAR, v VARCHAR)>);
                  CREATE VIEW V AS SELECT p['a'].k FROM T;""");
    }

    @Test
    public void testArray() {
        this.getCCS("""
                  CREATE TYPE X AS (x INT);
                  CREATE FUNCTION R() RETURNS X NOT NULL AS X(1);
                  CREATE TABLE T(p int array, m MAP<INT, X ARRAY>);
                  CREATE VIEW V AS SELECT p[1], m[2][3] FROM T;""");
    }

    @Test
    public void nullableRow() {
        this.getCCS("""
                  CREATE TABLE T(p ROW(k VARCHAR, v VARCHAR));
                  CREATE VIEW V AS SELECT t.p.k FROM T;""");
    }

    @Test
    public void issue3263() {
        this.statementsFailingInCompilation(
                "CREATE TYPE BOXED_VALUE AS ROW(Value VARCHAR);",
                "User-defined types cannot be defined to be ROW types");
    }

    @Test
    public void issue3635() {
        this.compileRustTestCase("""
                CREATE TABLE t (
                    id VARCHAR,
                    state VARCHAR,
                    r ROW(
                        a ROW(
                            d VARCHAR
                        ),
                        b ROW(
                            e ROW(
                                f ROW(
                                    h VARCHAR,
                                    i VARCHAR
                                ),
                                g VARCHAR
                            )
                        ),
                        c MAP<VARCHAR, VARCHAR>
                    )
                );
                
                CREATE MATERIALIZED VIEW v
                AS
                SELECT t.r.b -- or t.r.b.e, or t.r.b.e.g
                FROM t
                WHERE state = 'ACTIVE' -- this is necessary
                ;""");
    }

    @Test
    public void issue3262a() {
        this.compileRustTestCase("""
                CREATE TABLE T (
                        h VARCHAR,
                        i MAP<VARCHAR, VARCHAR>,
                        j ROW(
                            k ROW(
                                l VARCHAR
                            ),
                            m ROW(
                                n ROW(
                                    o ROW(
                                        p VARCHAR,
                                        q VARCHAR
                                    ),
                                    r VARCHAR
                                ) NULL
                            ),
                            s MAP<VARCHAR, ROW(
                                t VARCHAR
                            )>
                        ),
                        x BIGINT
                    );
                CREATE VIEW V AS SELECT h, t.i['b'], t.j.k.l, t.j.m, t.j.m.n FROM T;""");
    }

    @Test
    public void issue3219() {
        this.statementsFailingInCompilation("""
                CREATE TABLE CUSTOMER (
                    "cc_NUM" BIGINT NOT NULL PRIMARY KEY
                );
                CREATE TABLE TRANSACTION (
                    "cc_NUM" BIGINT NOT NULL,
                    FOREIGN KEY ("cc_NUM") REFERENCES CUSTOMER(cc_NUM)
                )""", """
                    6|    FOREIGN KEY ("cc_NUM") REFERENCES CUSTOMER(cc_NUM)
                                                                     ^^^^^^
                """);
    }

    @Test
    public void issue3056() {
        this.statementsFailingInCompilation("""
                CREATE FUNCTION ZERO() RETURNS INT AS 0;
                CREATE FUNCTION PLUSONE(x integer) RETURNS INT AS x + 1;
                CREATE FUNCTION NONCONSTANT() RETURNS TIMESTAMP AS NOW();
                CREATE TABLE t (
                        r INT DEFAULT ZERO(),
                        r1 TIMESTAMP DEFAULT NONCONSTANT(),
                        r2 INT DEFAULT PLUSONE(ZERO()),
                        insert_time TIMESTAMP DEFAULT NOW()
                    )""",
                "Default value for column 'r1' must be a compile-time constant.*" +
                "Default value for column 'insert_time' must be a compile-time constant", true);
        this.statementsFailingInCompilation("""
                CREATE FUNCTION ZERO() RETURNS INT AS 0;
                CREATE FUNCTION PLUSONE(x integer) RETURNS INT AS x + 1;
                CREATE FUNCTION NONCONSTANT() RETURNS TIMESTAMP AS NOW();
                CREATE TABLE t (
                        r INT DEFAULT ZERO(),
                        r2 INT DEFAULT PLUSONE(ZERO())
                    )""", "Non-deterministic user-defined functions are not supported");
    }

    @Test
    public void issue2946() {
        this.compileRustTestCase("CREATE VIEW v(c0) AS (SELECT NULL);");
    }

    @Test
    public void issue2939() {
        String sql = """
                CREATE TABLE T(id int);
                CREATE VIEW V(x, y) AS SELECT id, id FROM T;""";
        var ccs = this.getCCS(sql);
        Assert.assertTrue(ccs.compiler.messages.messages.isEmpty());
    }

    @Test
    public void duplicateViewExplicitColumnName() {
        String sql = """
                CREATE TABLE T(id int);
                CREATE VIEW V AS SELECT id as col0, cast(id AS BIGINT) as col0 FROM T;""";
        var ccs = this.getCCS(sql);
        Assert.assertTrue(ccs.compiler.messages.messages.isEmpty());
    }

    @Test
    public void issue2949() {
        String sql = """
                CREATE TABLE t4(c0 BOOLEAN, c1 DOUBLE, c2 VARCHAR);
                CREATE MATERIALIZED VIEW v1(c0, c1, c2) AS (SELECT t4.c2, t4.c0, t4.c0 FROM t4 WHERE t4.c0);""";
        var cc = this.getCC(sql);
        // TestUtil.assertMessagesContain does not work for warnings is 'quiet' = true.
        Assert.assertTrue(cc.compiler.messages.messages.toString()
                .contains("Column 'c1' of table 't4' is unused"));
    }

    @Test
    public void duplicatedViewColumnName() {
        String sql = """
                CREATE TABLE T(id int);
                CREATE VIEW V(x, x) AS SELECT id, id+1 FROM T;""";
        this.statementsFailingInCompilation(sql, "Column with name 'x' already defined");
    }

    @Test
    public void negativeIndexTests() {
        String sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON V(id, id);""";
        this.statementsFailingInCompilation(sql,
                "Column 'id' duplicated in index");
        sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON V(unknown);""";
        this.statementsFailingInCompilation(sql,
                "Column 'unknown' used in CREATE INDEX statement 'ix' does not exist in view 'v'");
        sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON Z(id);""";
        this.statementsFailingInCompilation(sql,
                "Object with name 'z' used in CREATE INDEX statement 'ix' does not exist.");
        sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON V(z);""";
        this.statementsFailingInCompilation(sql,
                "Cannot index on column 'z' because it has type INT ARRAY");
        sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE INDEX IX ON T(id);""";
        this.shouldWarn(sql, "INDEX 'ix' refers to TABLE 't'; this has no effect.");
    }


    @Test
    public void indexTest() {
        String sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON V(id, v);
                CREATE INDEX IX2 ON V(id);""";
        var ccs = this.getCCS(sql);
        String sources = ccs.getRustSources();
        Assert.assertEquals(1, Utilities.countMatches(sources, "register_input_zset"));
        // One extra for the error_view
        Assert.assertEquals(2, Utilities.countMatches(sources, "register_output_zset_persistent"));
        // Indexes of a non-materialized view keep no integral
        Assert.assertEquals(2, Utilities.countMatches(sources, "register_index_persistent"));
        Assert.assertEquals(0, Utilities.countMatches(sources, "register_materialized_index_persistent"));
    }

    @Test
    public void indexTest2() {
        // Same as above, but the view is materialized
        String sql = """
                CREATE TABLE T(id int, v VARCHAR, z INT ARRAY);
                CREATE MATERIALIZED VIEW V AS SELECT * FROM T;
                CREATE INDEX IX ON V(id, v);
                CREATE INDEX IX2 ON V(id);""";
        var ccs = this.getCCS(sql);
        String sources = ccs.getRustSources();
        Assert.assertEquals(1, Utilities.countMatches(sources, "register_input_zset"));
        Assert.assertEquals(1, Utilities.countMatches(sources, "register_output_zset_persistent"));
        Assert.assertEquals(1, Utilities.countMatches(sources, "register_materialized_output_map_persistent"));
        // The second index of a materialized view keeps its own integral
        Assert.assertEquals(1, Utilities.countMatches(sources, "register_materialized_index_persistent"));
        Assert.assertEquals(0, Utilities.countMatches(sources, "register_index_persistent"));
        // When the view is materialized and indexed, it is no longer registered as an output at all
        // That's why there are only 4 outputs instead of 5
    }

    @Test
    public void identifierEscaping() {
        // Quoted names that end a Rust string literal when the compiler does not escape them.
        // The name of index x injects a statement into the circuit.
        String sql = """
                CREATE TABLE T("a""#b" INT, "c\\{}" INT);
                CREATE MATERIALIZED VIEW "m""#" AS SELECT * FROM T;
                CREATE INDEX "x"")),{println!(""INJECTED"");""\""},&[]);let _=(r#" ON "m""#"("a""#b");
                CREATE INDEX "i""2" ON "m""#"("c\\{}");
                CREATE VIEW "v""\" AS SELECT * FROM T;
                CREATE INDEX "i""3" ON "v""\"("a""#b");""";
        var ccs = this.getCCS(sql);
        String sources = ccs.getRustSources();
        Assert.assertTrue(sources.contains("""
                Some(SqlIdentifier::from("x\\")),{println!(\\"INJECTED\\");\\"\\"},&[]);let _=(r#")),"""));
    }

    @Test
    public void issue2028() {
        String sql = """
                CREATE TABLE varchar_pk (
                    pk VARCHAR NOT NULL PRIMARY KEY
                );

                CREATE VIEW V AS SELECT * FROM varchar_pk;""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void testNulls() {
        // Test for nullability of array elements and structure fields
        String sql = """
                CREATE TYPE s AS (
                    xN INT,
                    x INT NOT NULL,
                    aN INT ARRAY,
                    -- aNN INT NOT NULL ARRAY NOT NULL, -- not allowed
                    a INT ARRAY NOT NULL
                );

                CREATE TYPE n AS (
                    svN s,
                    sv s NOT NULL,
                    svAN s ARRAY -- vec of nullable s
                );

                CREATE TABLE T (
                   f s,
                   g n,
                   h s NOT NULL,
                   i n NOT NULL,
                   r ROW(le s, ri INT)
                );

                CREATE VIEW V AS SELECT * FROM T;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        DBSPCircuit circuit = getCircuit(compiler);
        compiler.showErrors(System.err);
        Assert.assertNotNull(circuit);
        DBSPType type = circuit.getSingleOutputType().to(DBSPTypeZSet.class).elementType;
        Assert.assertTrue(type.is(DBSPTypeTuple.class));
        DBSPTypeTuple t = type.to(DBSPTypeTuple.class);
        Assert.assertEquals(5, t.size());
        DBSPType t0 = t.getFieldType(0);
        Assert.assertTrue(t0.is(DBSPTypeTuple.class));

        DBSPTypeTuple sN = t0.to(DBSPTypeTuple.class);
        Assert.assertEquals(4, sN.size());
        DBSPType i32 = new DBSPTypeInteger(CalciteObject.EMPTY, 32, true, false);
        DBSPType i32N = i32.withMayBeNull(true);
        Assert.assertTrue(sN.mayBeNull);
        Assert.assertTrue(sN.getFieldType(0).sameType(i32N));
        Assert.assertTrue(sN.getFieldType(1).sameType(i32));
        Assert.assertTrue(sN.getFieldType(2).sameType(new DBSPTypeArray(i32N, true)));
        Assert.assertTrue(sN.getFieldType(3).sameType(new DBSPTypeArray(i32N, false)));

        DBSPType t1 = t.getFieldType(1);
        Assert.assertTrue(t1.is(DBSPTypeTuple.class));
        DBSPTypeTuple nN = t1.to(DBSPTypeTuple.class);
        Assert.assertEquals(3, nN.size());
        DBSPType vecS = new DBSPTypeArray(sN.withMayBeNull(true), true);
        Assert.assertTrue(nN.mayBeNull);
        Assert.assertTrue(nN.getFieldType(0).sameType(sN));
        Assert.assertTrue(nN.getFieldType(1).sameType(sN.withMayBeNull(false)));
        Assert.assertTrue(nN.getFieldType(2).sameType(vecS));

        DBSPType t2 = t.getFieldType(2);
        Assert.assertTrue(t2.sameType(sN.withMayBeNull(false)));

        DBSPType t3 = t.getFieldType(3);
        Assert.assertTrue(t3.sameType(nN.withMayBeNull(false)));

        DBSPType t4 = t.getFieldType(4);
        Assert.assertTrue(t4.is(DBSPTypeTuple.class));
    }

    @Test
    public void issue1894() {
        String sql = """
                CREATE TYPE trans AS (
                    category STRING
                );
                """;
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue1755() {
        String sql = """
                CREATE TYPE CustomType AS (
                    version TINYINT not null
                );

                CREATE TABLE Data (
                    id BIGINT not null primary key,
                    msg CustomType
                );
                
                CREATE VIEW V AS SELECT * FROM Data;""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue1755_2() {
        String sql = """
                CREATE TYPE ADDRESS AS (
                   address_type    VARCHAR,
                   address         VARCHAR
                );

                CREATE TYPE CustomType AS (
                    version TINYINT not null,
                    address ADDRESS
                );

                CREATE TABLE Data (
                    id BIGINT not null primary key,
                    msg CustomType
                );""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue1941() {
        String sql = """
                CREATE TABLE Data (
                    map MAP<INT, INT>
                );""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void testSanitizeNames() {
        String sql = """
                create table t1(
                c1 integer,
                "col" boolean,
                "SPACES INSIDE" CHAR,
                "CC" CHAR,
                "quoted "" with quote" CHAR,
                U&"d\\0061t\\0061" CHAR, -- 'data' spelled in Unicode
                José CHAR,
                "Gosé" CHAR,
                "\uD83D\uDE00❤" varchar not null,
                "αβγ" boolean not null,
                ΔΘ boolean not null);
                create view v1 as select * from t1;""";
        this.getCCS(sql);
    }

    @Test
    public void testComplex() {
        String statements = """
                -- Git repository.
                create table repository (
                    repository_id bigint not null primary key,
                    type varchar not null,
                    url varchar not null,
                    name varchar not null
                );

                -- Commit inside a Git repo.
                create table git_commit (
                    git_commit_id bigint not null,
                    repository_id bigint not null,
                    commit_id varchar not null,
                    commit_date timestamp not null,
                    commit_owner varchar not null
                );

                -- CI pipeline.
                create table pipeline (
                    pipeline_id bigint not null,
                    name varchar not null,
                    create_date timestamp not null,
                    createdby_user_id bigint not null,
                    update_date timestamp,
                    updatedby_user_id bigint
                );


                -- Git commits used by each pipeline.
                create table pipeline_sources (
                    git_commit_id bigint not null,
                    pipeline_id bigint not null
                );

                -- Binary artifact created by a CI pipeline.
                create table artifact (
                    artifact_id bigint not null,
                    artifact_uri varchar not null,
                    path varchar not null,
                    create_date timestamp not null,
                    createdby_user_id bigint not null,
                    update_date timestamp,
                    updatedby_user_id bigint,
                    checksum varchar not null,
                    checksum_type varchar not null,
                    artifact_size_in_bytes bigint not null,
                    artifact_type varchar not null,
                    builtby_pipeline_id bigint not null,
                    parent_artifact_id bigint
                );

                -- Vulnerabilities discovered in source code.
                create table vulnerability (
                    vulnerability_id bigint not null,
                    discovery_date timestamp not null,
                    discovered_by varchar not null,
                    discovered_in bigint not null /*git_commit_id*/,
                    update_date timestamp,
                    updatedby_user_id bigint,
                    checksum varchar not null,
                    checksum_type varchar not null,
                    vulnerability_reference_id varchar not null,
                    severity varchar,
                    priority varchar
                );

                -- Deployed k8s objects.
                create table k8sobject (
                    k8sobject_id bigint not null,
                    create_date timestamp not null,
                    createdby_user_id bigint not null,
                    update_date timestamp,
                    updatedby_user_id bigint,
                    checksum varchar not null,
                    checksum_type varchar not null,
                    deployed_id bigint not null /*k8scluster_id*/,
                    deployment_type varchar not null,
                    k8snamespace varchar not null
                );

                -- Binary artifacts used to construct k8s objects.
                create table k8sartifact (
                    artifact_id bigint not null,
                    k8sobject_id bigint not null
                );

                -- K8s clusters.
                create table k8scluster (
                    k8scluster_id bigint not null,
                    k8s_uri varchar not null,
                    path varchar not null,
                    name varchar not null,
                    k8s_serivce_provider varchar not null
                );

                -- Vulnerabilities that affect each pipeline.
                create view pipeline_vulnerability (
                    pipeline_id,
                    vulnerability_id
                ) as
                    SELECT pipeline_sources.pipeline_id as pipeline_id, vulnerability.vulnerability_id as vulnerability_id FROM
                    pipeline_sources
                    INNER JOIN
                    vulnerability
                    ON pipeline_sources.git_commit_id = vulnerability.discovered_in;

                -- Vulnerabilities that could propagate to each artifact.
                create view artifact_vulnerability (
                    artifact_id,
                    vulnerability_id
                ) as
                    SELECT artifact.artifact_id as artifact_id, pipeline_vulnerability.vulnerability_id as vulnerability_id FROM
                    artifact
                    INNER JOIN
                    pipeline_vulnerability
                    ON artifact.builtby_pipeline_id = pipeline_vulnerability.pipeline_id;

                -- Vulnerabilities in the artifact or any of its children.
                create view transitive_vulnerability(
                    artifact_id,
                    via_artifact_id,
                    vulnerability_id
                ) as
                    SELECT artifact_id, artifact_id as via_artifact_id, vulnerability_id from artifact_vulnerability
                    UNION
                    (
                        SELECT
                            artifact.parent_artifact_id as artifact_id,
                            artifact.artifact_id as via_artifact_id,
                            artifact_vulnerability.vulnerability_id as vulnerability_id FROM
                        artifact
                        INNER JOIN
                        artifact_vulnerability
                        ON artifact.artifact_id = artifact_vulnerability.artifact_id
                        WHERE artifact.parent_artifact_id IS NOT NULL
                    );

                -- create view k8sobject_vulnerability ();

                -- create view k8scluster_vulnerability ();

                -- Number of vulnerabilities.
                -- Most severe vulnerability.
                -- create view k8scluster_vulnerability_stats ();""";
        this.getCCS(statements);
    }

    // Test for https://github.com/feldera/feldera/issues/1151
    @Test
    public void primaryKeyTest() {
        // This is identical to ComplexQueriesTest.primaryKeyTest, but here
        // we generate code in a different way.
        String sql = "CREATE TABLE event_t ( id BIGINT NOT NULL PRIMARY KEY, local_event_dt DATE )";
        this.getCCS(sql);
    }

    @Test
    public void issue5351() {
        this.getCCS("""
                CREATE TABLE test_data (
                    username VARCHAR NOT NULL PRIMARY KEY,
                    kafka_timestamp VARIANT DEFAULT CONNECTOR_METADATA()
                ) WITH ('connectors' = '[
                    {
                        "format":{
                            "name":"avro",
                            "config": {
                                "update_format":"raw",
                                "registry_urls": ["http://localhost:18081"]
                            }
                        },
                        "transport":{
                            "name":"kafka_input",
                            "config": {
                                "topic":"test_topic",
                                "start_from":"latest",
                                "bootstrap.servers":"localhost:19092",
                                "include_timestamp": true
                            }
                        }
                    }
                    ]',
                    'append_only'='false',
                    'materialized' = 'true'
                );""");
    }

    @Test
    public void primaryKeyTest2() {
        String sql = """
                create table t1(
                   id1 bigint not null,
                   id2 bigint not null,
                   str1 varchar not null,
                   str2 varchar,
                   int1 bigint not null,
                   int2 bigint,
                   primary key(id1, id2)
                )""";
        this.getCCS(sql);
    }

    @Test
    public void issue3637() {
        var ccs = this.getCCS("""
                CREATE TABLE t (id VARCHAR);
                
                DECLARE RECURSIVE VIEW v(
                    id VARCHAR,
                    parent_id VARCHAR
                );
                
                CREATE MATERIALIZED VIEW v
                AS SELECT id,
                    -- Delta lake output connector using field type Null instead of using the explicit VARCHAR
                    NULL AS parent_id
                FROM t;""");
        var circuit = ccs.getCircuit();
        DBSPSinkOperator v = circuit.getSink(new ProgramIdentifier("v", false));
        Assert.assertNotNull(v);
        DBSPType rowType = v.getOutputZSetElementType();
        Assert.assertTrue(rowType.is(DBSPTypeTuple.class));
        DBSPTypeTuple tuple = rowType.to(DBSPTypeTuple.class);
        Assert.assertEquals(2, tuple.size());
        DBSPType second = tuple.getFieldType(1);
        Assert.assertEquals(second, DBSPTypeString.varchar(true));
    }

    @Test
    public void materializedTest2() {
        String sql = """
                create table T(
                   I int not null
                ) with (
                   'materialized' = 'true'
                );
                create materialized view V as SELECT * FROM T;""";
        this.getCCS(sql);
    }

    @Test
    public void issue3892() {
        String sql = """
                create type ty0 as (
                    id int,
                    v varchar
                );
                create table t0 (id int, s MAP<ty0, int>);
                create materialized view v1 as select id, s from t0;""";
        this.getCCS(sql);
    }

    @Test
    public void defaultValueRow() {
        this.getCCS("""
                CREATE TABLE example (
                    inserted_xid BIGINT not null,
                    deleted_xid BIGINT not null default '9223372036854775807',
                    y BIGINT default 0,
                    w BIGINT default NULL,
                    z ROW(x INT, y INT) NOT NULL default ROW(1, 2)
                );""");
    }


    @Test
    public void issue5390() {
        this.getCCS("""
                CREATE TYPE user_def AS(i1 INT);
                CREATE TYPE user_def_row AS (val ROW(i1 INT));
                CREATE TYPE user_def_udt AS (val user_def);
                
                CREATE MATERIALIZED VIEW v AS SELECT
                SAFE_CAST(NULL AS user_def_row) AS to_row,
                SAFE_CAST(NULL AS user_def_udt) AS to_udt
                ;""");
    }

    /** Check the case sensitivity flag of each field in 'node'; return the number of fields named 'Leaf' */
    static int checkCaseSensitivity(JsonNode node) {
        int leaves = 0;
        JsonNode fields = node.get("fields");
        if (fields != null) {
            for (JsonNode field : fields) {
                String name = field.get("name").asText();
                JsonNode caseSensitive = field.get("case_sensitive");
                Assert.assertNotNull("No case sensitivity for field " + name, caseSensitive);
                Assert.assertEquals(ProgramIdentifier.needsQuotes(name), caseSensitive.asBoolean());
                if (name.equals("Leaf"))
                    leaves++;
            }
        }
        for (JsonNode child : node)
            leaves += checkCaseSensitivity(child);
        return leaves;
    }

    /** A table and a view with a field named 'Leaf' in five kinds of nested positions. */
    static final String NESTED_FIELDS = """
            CREATE TYPE user_def AS ("Leaf" INT, plain INT);
            CREATE TABLE T (
                in_row ROW("Mid" ROW("Leaf" INT)),
                in_array ROW("Leaf" INT) ARRAY,
                in_map MAP<VARCHAR, ROW("Leaf" INT)>,
                in_map_array MAP<VARCHAR, ROW("Leaf" INT) ARRAY>,
                in_type user_def
            );
            CREATE VIEW V AS SELECT * FROM T;""";

    /** The number of fields named 'Leaf' in the columns of a relation, checking the case
     * sensitivity flag of every nested field. */
    static int countLeaves(JsonNode relation) {
        int leaves = 0;
        for (JsonNode column : relation.get("fields"))
            leaves += checkCaseSensitivity(column.get("columntype"));
        return leaves;
    }

    @Test
    public void nestedCaseSensitivity() {
        var cc = this.getCC(NESTED_FIELDS);
        JsonNode table = cc.compiler.metadata.getTableDescription(new ProgramIdentifier("t"))
                .asJson(true);
        Assert.assertEquals(table.toPrettyString(), 5, countLeaves(table));
    }

    /** The program schema that the compiler writes with -js marks the nested fields too, in
     * the tables and in the views. */
    @Test
    public void nestedCaseSensitivityInTheProgramSchema() {
        var cc = this.getCC(NESTED_FIELDS);
        JsonNode schema = cc.compiler.metadata.asJson();
        int relations = 0;
        for (String kind : new String[] { "inputs", "outputs" }) {
            for (JsonNode relation : schema.get(kind)) {
                String name = relation.get("name").asText();
                if (!name.equals("t") && !name.equals("v"))
                    continue;
                relations++;
                Assert.assertEquals(relation.toPrettyString(), 5, countLeaves(relation));
            }
        }
        Assert.assertEquals(2, relations);
    }
}
