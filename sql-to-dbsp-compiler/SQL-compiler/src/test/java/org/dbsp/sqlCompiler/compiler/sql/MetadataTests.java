package org.dbsp.sqlCompiler.compiler.sql;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.dbsp.sqlCompiler.CompilerMain;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceLazyMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.frontend.SqlComment;
import org.dbsp.sqlCompiler.compiler.frontend.SqlCommentParser;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTableStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DeclareViewStatement;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuit;
import org.dbsp.sqlCompiler.compiler.visitors.outer.TestSerialize;
import org.dbsp.sqlCompiler.compiler.visitors.outer.WindowInputStats;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.HashString;
import org.dbsp.util.Linq;
import org.dbsp.util.NullPrintStream;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Tests about table and view metadata */
public class MetadataTests extends BaseSQLTests {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.ioOptions.trimInputs = true;
        return options;
    }

    File createTempJsonFile() throws IOException {
        File file = File.createTempFile("out", ".json", new File("."));
        file.deleteOnExit();
        return file;
    }

    @Test
    public void systemView() {
        // Create a view named like a system view
        this.statementsFailingInCompilation("CREATE VIEW ERROR_VIEW AS SELECT 2;",
                "'error_view' already defined");
        // 'now' is a system table, so no view can carry that name either
        this.statementsFailingInCompilation("CREATE VIEW now AS SELECT 2;",
                "'now' already defined");
    }

    @Test
    public void noConnectorMetadata() {
        this.statementsFailingInCompilation("CREATE VIEW V AS SELECT CONNECTOR_METADATA()['a'];",
                "Calls to function 'connector_metadata' are only allowed in DEFAULT column initializers");
    }

    @Test
    public void issue3743() throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE TYPE X AS (x int);
                CREATE FUNCTION f(arg X) RETURNS X;
                CREATE FUNCTION g(x int NOT NULL) RETURNS ROW(a INT, b INT) NOT NULL;
                CREATE VIEW V AS SELECT f(X(1)), g(2).a;""");

        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        PrintWriter script = new PrintWriter(udf, StandardCharsets.UTF_8);
        script.println("""
                use crate::{Tup1, Tup2};
                use feldera_sqllib::*;
                pub fn f(x: Option<Tup1<Option<i32>>>) -> Result<Option<Tup1<Option<i32>>>, Box<dyn std::error::Error>> {
                   match x {
                      None => Ok(None),
                      Some(x) => match x.0 {
                         None => Ok(Some(Tup1::new(None))),
                         Some(x) => Ok(Some(Tup1::new(Some(x + 1)))),
                      }
                   }
                }

                pub fn g(x: i32) -> Result<Tup2<i32, i32>, Box<dyn std::error::Error>> {
                   Ok(Tup2::new(x-1, x+1))
                }""");
        script.close();
        CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        BaseSQLTests.compileAndTestRust(false);
        cleanupUdf();
    }

    @Test
    public void issue3637() throws IOException, SQLException {
        String sql = """
                CREATE TABLE t (id VARCHAR);

                DECLARE RECURSIVE VIEW v(
                    id VARCHAR,
                    parent_id VARCHAR
                );

                CREATE MATERIALIZED VIEW v
                AS SELECT id,
                    -- Delta lake output connector using field type Null instead of using the explicit VARCHAR
                    NULL AS parent_id
                FROM t""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages message = CompilerMain.execute(
                "-js", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, message.exitCode);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        for (JsonNode out: parsed.get("outputs")) {
            if (out.get("name").asText().equals("v'")) {
                ArrayNode fields = (ArrayNode)out.get("fields");
                String type = fields.get(1).get("columnType").get("type").asText();
                Assert.assertEquals("VARCHAR", type);
            }
        }
    }

    @Test
    public void issue4183() throws IOException, SQLException {
        String sql = "WRONG";
        File file = createInputScript(sql);
        File errorFile = File.createTempFile("err", ".txt", new File("."));
        errorFile.deleteOnExit();
        CompilerMain.runAndReportErrors("--noRust", file.getPath(), "--errors", errorFile.getPath());
        String str = Utilities.readFile(errorFile.getPath());
        Assert.assertTrue(str.contains("Error parsing SQL"));
    }

    @Test
    public void issue4626() {
        PrintStream savedOut = System.out;
        ByteArrayOutputStream capture = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capture));
        var result = CompilerMain.run("--version");
        System.setOut(savedOut);
        Assert.assertEquals(0, result.left.exitCode);
        String str = capture.toString();
        Assert.assertTrue(str.contains("SQL to DBSP compiler version"));
    }

    @Test
    public void lineageTest() throws SQLException, IOException {
        // Check that the calcite property in the dataflow graph is never "null" for this program
        final String file = "../../crates/pipeline-manager/demos/sql/09-fine-grained-authorization.sql";
        File json = this.createTempJsonFile();
        CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        ObjectNode df = (ObjectNode)parsed.get("mir");
        for (var prop: df.properties()) {
            JsonNode calcite = prop.getValue().get("calcite");
            if (calcite != null)
                // Nested nodes do not have this property
                Assert.assertFalse(calcite.isNull());
        }
    }

    @Test
    public void windowPositionTest() throws SQLException, IOException {
        // Check that the window operator carries position information
        String sql = """
                CREATE TABLE T(x TIMESTAMP);
                CREATE VIEW V AS SELECT * FROM T WHERE x < NOW() - INTERVAL 1 MINUTE;
                """;
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file.getPath());
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        ObjectNode df = (ObjectNode)parsed.get("mir");
        boolean found = false;
        for (var prop: df.properties()) {
            var node = prop.getValue();
            JsonNode op = node.get("operation");
            if (op != null && op.isTextual() && op.asText().equalsIgnoreCase("window")) {
                found = true;
                Assert.assertTrue(node.get("positions").isArray());
                // At least one position exists
                Assert.assertTrue(node.get("positions").elements().hasNext());
            }
        }
        Assert.assertTrue(found);
    }

    @Test
    public void issue3341() {
        String sql = """
                CREATE FUNCTION F(x INTEGER NOT NULL) RETURNS INTEGER;
                CREATE TABLE T(x INTEGER);
                CREATE VIEW V AS SELECT F(x) FROM T;""";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler,
                "Argument 0 is nullable, while 'f' expects a not nullable value");
    }

    @Test
    public void testFloatingPointAggregateWarning() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(g INT, d DOUBLE, n DECIMAL(10, 2));
                CREATE VIEW V AS SELECT g, SUM(d), AVG(n) FROM T GROUP BY g;""");
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler, """
                warning: Inefficient aggregate: SUM over DOUBLE values is inefficient because it uses floating-point arithmetic.  Consider using DECIMAL values if possible.
                    1|CREATE TABLE T(g INT, d DOUBLE, n DECIMAL(10, 2));
                    2|CREATE VIEW V AS SELECT g, SUM(d), AVG(n) FROM T GROUP BY g;
                                                 ^^^^^^""");
        // The DECIMAL aggregate is linear and produces no warning
        Assert.assertEquals(1, compiler.messages.warningCount());
    }

    @Test
    public void dateDefaultsOutsideTheSupportedYearRange() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE t(
                    zero_year DATE DEFAULT CAST('0000-01-01' AS DATE),
                    negative_year DATE DEFAULT CAST('-0001-01-01' AS DATE),
                    expanded_year DATE DEFAULT CAST('+10000-01-01' AS DATE),
                    first_date DATE DEFAULT CAST('0001-01-01' AS DATE),
                    last_date DATE DEFAULT CAST('9999-12-31' AS DATE));
                CREATE VIEW v AS SELECT * FROM t;""");
        compiler.getFinalCircuit(true);
        Assert.assertEquals(0, compiler.messages.errorCount());
        Assert.assertEquals(3, compiler.messages.warningCount());
        for (String value : List.of("0000-01-01", "-0001-01-01", "+10000-01-01")) {
            TestUtil.assertMessagesContain(compiler.messages,
                    "Suspicious argument: String '" + value + "' cannot be interpreted as a DATE");
        }
    }

    /** Only a string that the runtime cannot cast gives a warning.  Validated on the runtime. */
    @Test
    public void testDateTimeStringWarnings() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE t(ts TIMESTAMP);
                CREATE VIEW v AS SELECT * FROM t WHERE ts > '2025-02-28';
                CREATE VIEW accepted AS SELECT
                  CAST('2025-02-28 10:00:60' AS TIMESTAMP) AS a, CAST('2025-2-8 1:2:3.5' AS TIMESTAMP) AS b,
                  CAST('2025-2-8' AS DATE) AS c, CAST('+2025-02- 28' AS DATE) AS d,
                  CAST('1:2:3' AS TIME) AS e, CAST('23:59:60' AS TIME) AS f;
                CREATE VIEW refused AS SELECT
                  CAST('2025-02-30' AS TIMESTAMP) AS a, CAST('2025-2-8 24:00:00' AS TIMESTAMP) AS b,
                  CAST('2025-2-30' AS DATE) AS c, CAST('2025-002-08' AS DATE) AS d,
                  CAST('10:20' AS TIME) AS e, CAST('23:59:61' AS TIME) AS f;""");
        compiler.getFinalCircuit(true);
        Assert.assertEquals(0, compiler.messages.errorCount());
        Assert.assertEquals(6, compiler.messages.warningCount());
        for (String value : List.of("2025-02-30", "2025-2-8 24:00:00"))
            TestUtil.assertMessagesContain(compiler.messages,
                    "String '" + value + "' cannot be interpreted as a timestamp");
        for (String value : List.of("2025-2-30", "2025-002-08"))
            TestUtil.assertMessagesContain(compiler.messages,
                    "String '" + value + "' cannot be interpreted as a DATE");
        for (String value : List.of("10:20", "23:59:61"))
            TestUtil.assertMessagesContain(compiler.messages,
                    "String '" + value + "' cannot be interpreted as a time");
    }

    @Test
    public void testLongLineSnippets() {
        // Lines of 343 and 347 characters; column 'y' starts at column 180 of line 1
        String pad = "/* " + "x".repeat(150) + " */";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(
                pad + " CREATE TABLE T(x INT, y INT); " + pad + "\n" +
                pad + " CREATE VIEW V AS SELECT x FROM T; " + pad);
        compiler.getFinalCircuit(true);
        // Both lines show columns 80 to 284: 100 characters before the range and 100 after it
        TestUtil.assertMessagesContain(compiler,
                "    1|..." + "x".repeat(74) + " */ CREATE TABLE T(x INT, y INT); /* " + "x".repeat(94) + "...\n" +
                " ".repeat(109) + "^^^^^\n" +
                "    2|..." + "x".repeat(74) + " */ CREATE VIEW V AS SELECT x FROM T; /* " + "x".repeat(90) + "...\n");

        // The SUM call is 242 characters long
        compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(
                "CREATE TABLE T(g INT, d DOUBLE); CREATE VIEW V AS SELECT g, SUM(" +
                "d + ".repeat(59) + "d) FROM T GROUP BY g;");
        compiler.getFinalCircuit(true);
        // The range starts at column 61, so the line shows its first 260 characters:
        // the 60 before the range, 100 of the range, and 100 after them
        TestUtil.assertMessagesContain(compiler,
                "    1|CREATE TABLE T(g INT, d DOUBLE); CREATE VIEW V AS SELECT g, SUM(" +
                "d + ".repeat(49) + "...\n" +
                " ".repeat(66) + "^".repeat(100) + "\n");
    }

    @Test
    public void testFormatWarnings() {
        String sql = "CREATE TABLE T(d DATE);\n" +
                "CREATE VIEW V AS SELECT FORMAT_DATE(DATE '2020-10-10', '%Y-%m');";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler,
                "warning: Suspicious argument: String '%Y-%m' cannot be interpreted as a DATE");

        compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("CREATE VIEW V AS SELECT PARSE_TIMESTAMP(10, '%s');");
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler, """
                Format argument does not look like a format string.
                    1|CREATE VIEW V AS SELECT PARSE_TIMESTAMP(10, '%s');
                                              ^^^^^^^^^^^^^^^^^^^^^^^^^""");

        compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("CREATE VIEW V AS SELECT PARSE_TIMESTAMP('10', '%s');");
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler, "Suspicious argument: Format argument does not look like a format string.");
    }

    @Test
    public void propertiesTest() {
        String ddl = """
               CREATE TABLE T (
                  COL1 INT
               ) WITH (
                  'connectors' = '[{
                    "name": "kafka",
                    "url": "localhost"
                  }]'
               );
               CREATE VIEW V WITH (
                  'connectors' = '[{
                     "name": "file_input",
                     "path": "/tmp/x"
                  }]'
               ) AS SELECT * FROM T;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(ddl);
        getCircuit(compiler);
        JsonNode meta = compiler.getIOMetadataAsJson();
        JsonNode inputs = meta.get("inputs");
        Assert.assertNotNull(inputs);
        Assert.assertTrue(inputs.isArray());
        JsonNode c = inputs.get(0).get("properties");
        Assert.assertNotNull(c);
        String str = c.toPrettyString();
        Assert.assertEquals("""
                {
                  "connectors" : {
                    "value" : "[{\\n     \\"name\\": \\"kafka\\",\\n     \\"url\\": \\"localhost\\"\\n   }]",
                    "key_position" : {
                      "start_line_number" : 4,
                      "start_column" : 4,
                      "end_line_number" : 4,
                      "end_column" : 15
                    },
                    "value_position" : {
                      "start_line_number" : 4,
                      "start_column" : 19,
                      "end_line_number" : 7,
                      "end_column" : 6
                    }
                  }
                }""", str);

        JsonNode outputs = meta.get("outputs");
        Assert.assertNotNull(inputs);
        Assert.assertTrue(outputs.isArray());
        // error_view and declared view
        Assert.assertEquals(2, outputs.size());
        c = outputs.get(1).get("properties");
        Assert.assertNotNull(c);
        str = c.toPrettyString();
        Assert.assertEquals("""
                {
                  "connectors" : {
                    "value" : "[{\\n      \\"name\\": \\"file_input\\",\\n      \\"path\\": \\"/tmp/x\\"\\n   }]",
                    "key_position" : {
                      "start_line_number" : 10,
                      "start_column" : 4,
                      "end_line_number" : 10,
                      "end_column" : 15
                    },
                    "value_position" : {
                      "start_line_number" : 10,
                      "start_column" : 19,
                      "end_line_number" : 13,
                      "end_column" : 6
                    }
                  }
                }""", str);
    }

    /** Whether the generated Rust embeds a table or view's 'connectors' property.
     * Matches the quoted JSON key, since the code also imports the static_connectors crate. */
    static boolean embedsConnectorsProperty(String rust) {
        return rust.contains("\"" + CreateTableStatement.CONNECTORS + "\"");
    }

    @Test
    public void stripProperties1() throws IOException, SQLException {
        String sql = """
                CREATE TABLE CUSTOMER (
                    cc_num BIGINT NOT NULL PRIMARY KEY, -- Credit card number
                    name varchar,                       -- Customer name
                    lat DOUBLE,                         -- Customer home address latitude
                    long DOUBLE                         -- Customer home address longitude
                ) WITH (
                    'materialized' = 'true',
                    -- Configure the random data generator to generate 100000 customer records.
                    -- (see https://www.feldera.com/docs/connectors/sources/datagen)
                    'connectors' = '[{
                      "transport": {
                        "name": "datagen",
                        "config": {
                          "plan": [{
                            "limit": 100000,
                            "fields": {
                              "name": { "strategy": "name" },
                              "cc_num": { "range": [ 100000000000000, 100000000100000 ] },
                              "lat": { "strategy": "uniform", "range": [ 25, 50 ] },
                              "long": { "strategy": "uniform", "range": [ -126, -67 ] }
                            }
                          }]
                        }
                      }
                    }]'
                );

                CREATE TABLE TRANSACTION (
                    ts TIMESTAMP LATENESS INTERVAL 10 MINUTES, -- Transaction time
                    amt DOUBLE,                                -- Transaction amount
                    cc_num BIGINT NOT NULL,                    -- Credit card number
                    shipping_lat DOUBLE,                       -- Shipping address latitude
                    shipping_long DOUBLE,                      -- Shipping address longitude
                    FOREIGN KEY (cc_num) REFERENCES CUSTOMER(cc_num)
                ) WITH (
                    'materialized' = 'true',
                    -- Configure the random data generator to generate 1M transactions at the rate of 1000 transactions/s.
                    'connectors' = '[{
                      "transport": {
                      "name": "datagen",
                        "config": {
                          "plan": [{
                            "limit": 1000000,
                            "rate": 1000,
                            "fields": {
                              "ts": { "strategy": "increment", "scale": 1000, "range": [1722063600000,2226985200000] },
                              "amt": { "strategy": "zipf", "range": [ 1, 10000 ] },
                              "cc_num": { "strategy": "uniform", "range": [ 100000000000000, 100000000100000 ] },
                              "shipping_lat": { "strategy": "uniform", "range": [ 25, 50 ] },
                              "shipping_long": { "strategy": "uniform", "range": [ -126, -67 ] }
                            }
                          }]
                        }
                      }
                    }]'
                );

                CREATE VIEW TRANSACTION_WITH_DISTANCE AS
                    SELECT
                        t.*,
                        ST_DISTANCE(ST_POINT(shipping_long, shipping_lat), ST_POINT(long,lat)) AS distance
                    FROM
                        TRANSACTION as t
                        LEFT JOIN CUSTOMER as c
                        ON t.cc_num = c.cc_num;

                -- Compute two rolling aggregates over a 1-day time window for each transaction:
                -- 1. Average spend per transaction.
                -- 2. The number of transactions whose shipping address is more than 50,000 meters away from
                --    the card holder's home address.
                CREATE VIEW TRANSACTION_WITH_AGGREGATES AS
                SELECT
                   *,
                   AVG(amt) OVER window_1_day as avg_1day,
                   SUM(case when distance > 50000 then 1 else 0 end) OVER window_1_day as count_1day
                FROM
                  TRANSACTION_WITH_DISTANCE
                WINDOW window_1_day AS (PARTITION BY cc_num ORDER BY ts RANGE BETWEEN INTERVAL 1 DAYS PRECEDING AND CURRENT ROW);
                """;
        File file = createInputScript(sql);
        CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        String rust = Utilities.readFile(Paths.get(BaseSQLTests.TEST_FILE_PATH));
        Assert.assertFalse(embedsConnectorsProperty(rust));
    }

    @Test
    public void stripConnectors() throws IOException, SQLException {
        // Test that the connectors are stripped from the generated Rust
        String sql = """
               CREATE TABLE T (
                  COL1 INT
               ) WITH (
                  'connectors' = '[{
                    "name": "kafka",
                    "url": "localhost"
                  }]'
               );
               CREATE VIEW V WITH (
                  'connectors' = '[{
                     "name": "file_input",
                     "path": "/tmp/x"
                  }]'
               ) AS SELECT * FROM T;""";
        File file = createInputScript(sql);
        CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        String rust = Utilities.readFile(BaseSQLTests.TEST_FILE_PATH);
        Assert.assertFalse(embedsConnectorsProperty(rust));
    }

    @Test
    public void issue5229() throws IOException, SQLException {
        String sql = """
               CREATE TABLE T (COL1 INT);
               CREATE VIEW V AS SELECT col1 + col1 FROM T WHERE col1 > 10;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMain.execute("--jit", "-o", json.getPath(), file.getPath());
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        String contents = Utilities.readFile(json.getPath());
        // File contains source position information
        Assert.assertTrue(contents.contains("position"));
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        JsonDecoder decoder = new JsonDecoder(compiler.sqlToRelCompiler.typeFactory);
        DBSPCircuit result = decoder.decodeOuter(parsed, DBSPCircuit.class);
        Assert.assertNotNull(result);
    }

    @Test
    public void illegalPropertiesTest() {
        String ddl = """
               CREATE TABLE T (
                  COL1 INT
               ) WITH (
                  'connector' = 'kafka',
                  'connector' = 'localhost'
               );
               CREATE VIEW V AS SELECT * FROM T;""";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(ddl);
        TestUtil.assertMessagesContain(compiler, "Duplicate key");
        TestUtil.assertMessagesContain(compiler, "Previous declaration");
    }

    @Test
    public void materializedProperty() {
        String ddl = "CREATE VIEW V WITH ('materialized' = 'true') AS SELECT 5;";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(ddl);
        TestUtil.assertMessagesContain(compiler, "please use 'CREATE MATERIALIZED VIEW' instead");
    }

    @Test
    public void unusedInputColumns() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(used INTEGER, unused INTEGER);
                CREATE TABLE T1(used INTEGER, unused INTEGER) with ('materialized' = 'true');
                CREATE VIEW V AS SELECT used FROM ((SELECT * FROM T) UNION ALL (SELECT * FROM T1));""");
        TestUtil.assertMessagesContain(compiler, "Column 'unused' of table 't' is unused");
    }

    @Test
    public void testNestedMap() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE fails (
                        j ROW(
                            s MAP<VARCHAR, ROW(
                                t VARCHAR
                            )>
                        )
                    );""");
        compiler.getFinalCircuit(false);
        ObjectNode node = compiler.getIOMetadataAsJson();
        String json = node.toPrettyString();
        Assert.assertTrue(json.contains("""
                {
                  "inputs" : [ {
                    "name" : "fails",
                    "case_sensitive" : false,
                    "fields" : [ {
                      "name" : "j",
                      "case_sensitive" : false,
                      "columntype" : {
                        "fields" : [ {
                          "key" : {
                            "nullable" : false,
                            "precision" : -1,
                            "type" : "VARCHAR"
                          },
                          "name" : "s",
                          "nullable" : false,
                          "type" : "MAP",
                          "value" : {
                            "fields" : [ {
                              "name" : "t",
                              "nullable" : false,
                              "precision" : -1,
                              "type" : "VARCHAR",
                              "case_sensitive" : false
                            } ],
                            "nullable" : true
                          },
                          "case_sensitive" : false
                        } ],
                        "nullable" : true
                      },
                      "unused" : false
                    } ],
                    "materialized" : false,
                    "foreign_keys" : [ ]
                  } ]"""));
    }

    @Test
    public void testValidateSkip() {
        this.statementsFailingInCompilation("CREATE TABLE T(x INT) with ('skip_unused_columns' = '{}')",
                "Expected a boolean value for property 'skip_unused_columns'");
    }

    /** For each table of a compiled circuit that an input map feeds, whether the map is lazy. */
    static Map<String, Boolean> lazyInputMaps(DBSPCircuit circuit) {
        Map<String, Boolean> result = new HashMap<>();
        for (IInputOperator input : circuit.sourceOperators.values()) {
            if (input.asOperator().is(IInputMapOperator.class))
                result.put(input.getTableName().name(), input.asOperator().is(DBSPSourceLazyMapOperator.class));
        }
        return result;
    }

    @Test
    public void lazyInputMapSurvivesMetadataRebuilds() {
        DBSPCompiler compiler = this.testCompiler();
        // The cast in each DEFAULT makes the compiler rebuild the input map with new metadata
        compiler.submitStatementsForCompilation("""
                SET FELDERA_LAZY_UPSERT = ON;
                CREATE TABLE lazy_t(id INT NOT NULL PRIMARY KEY, d DATE DEFAULT '2024-01-01');
                CREATE TABLE late_t(id INT NOT NULL PRIMARY KEY, d DATE DEFAULT '2024-01-01',
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE);""");
        DBSPCircuit circuit = getCircuit(compiler);
        Map<String, Boolean> expected = Map.of("lazy_t", true, "late_t", false);
        Assert.assertEquals(expected, lazyInputMaps(circuit));
        DBSPCircuit decoded = new TestSerialize(compiler).apply(circuit);
        Assert.assertEquals(expected, lazyInputMaps(decoded));
    }

    /** Inserts and deletes do the same to a table with a primary key whether the program
     * turns lazy upserts on or off, although the table takes the lazy input map in one
     * program and the eager map in the other: an insert replaces the row with the same
     * key, and a delete removes it. */
    @Test
    public void lazyUpsertKeepsInsertsAndDeletes() {
        for (String value : List.of("ON", "OFF")) {
            var ccs = this.getCCS("SET FELDERA_LAZY_UPSERT = " + value + ";" + """
                    CREATE TABLE t(id INT NOT NULL PRIMARY KEY, v INT);
                    CREATE VIEW v AS SELECT id, v FROM t;""");
            ccs.step("INSERT INTO t VALUES (1, 10), (2, 20);", """
                     id | v  | weight
                    ------------------
                     1  | 10 | 1
                     2  | 20 | 1""");
            ccs.step("""
                    INSERT INTO t VALUES (1, 11);
                    REMOVE FROM t VALUES (2, 20);""", """
                     id | v  | weight
                    ------------------
                     1  | 10 | -1
                     1  | 11 | 1
                     2  | 20 | -1""");
        }
    }

    /** The persistent id of the input operator of each table of {@code sql}, by table name. */
    Map<String, HashString> tablePersistentIds(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        DBSPCircuit circuit = getCircuit(compiler);
        Map<String, HashString> result = new HashMap<>();
        for (IInputOperator input : circuit.sourceOperators.values())
            result.put(input.getTableName().name(), OperatorHash.getHash(input.asOperator(), true));
        return result;
    }

    /** Lazy upserts change the persistent id of the tables that take the lazy input map,
     * and of no other table. */
    @Test
    public void lazyUpsertChangesTheIdOnlyWithTheMap() {
        String tables = """
                CREATE TABLE keyed_t(id INT NOT NULL PRIMARY KEY, s VARCHAR);
                CREATE TABLE late_t(id INT NOT NULL PRIMARY KEY,
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE);
                CREATE TABLE keyless_t(id INT, s VARCHAR);""";
        Map<String, HashString> byDefault = this.tablePersistentIds(tables);
        Map<String, HashString> off = this.tablePersistentIds("SET FELDERA_LAZY_UPSERT = OFF;" + tables);
        Map<String, HashString> on = this.tablePersistentIds("SET FELDERA_LAZY_UPSERT = ON;" + tables);
        Assert.assertEquals(byDefault, off);
        Assert.assertEquals(Set.of("keyed_t", "late_t", "keyless_t"), on.keySet());
        Assert.assertNotEquals(off.get("keyed_t"), on.get("keyed_t"));
        for (String table : List.of("late_t", "keyless_t"))
            Assert.assertEquals(table, off.get(table), on.get(table));
    }

    /** A program that turns lazy upserts on feeds every table with a primary key and no
     * LATENESS through the lazy input map; off, the default, keeps every table on the
     * eager map.  The SET statement applies wherever it appears, here after the tables,
     * and is a known setting. */
    @Test
    public void lazyUpsertDecidesForEveryKeyedTable() {
        String tables = """
                CREATE TABLE t1(id INT NOT NULL PRIMARY KEY, s VARCHAR);
                CREATE TABLE t2(id INT NOT NULL PRIMARY KEY, s VARCHAR);
                CREATE TABLE late_t(id INT NOT NULL PRIMARY KEY,
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE);
                CREATE TABLE keyless_t(id INT, s VARCHAR);
                """;
        Map<String, Boolean> lazy = Map.of("t1", true, "t2", true, "late_t", false);
        Map<String, Boolean> eager = Map.of("t1", false, "t2", false, "late_t", false);
        for (String value : List.of("ON", "true", "OFF", "false", "")) {
            DBSPCompiler compiler = this.testCompiler();
            // An empty value leaves the setting out.
            compiler.submitStatementsForCompilation(
                    value.isEmpty() ? tables : tables + "SET FELDERA_LAZY_UPSERT = " + value + ";");
            DBSPCircuit circuit = getCircuit(compiler);
            boolean on = value.equals("ON") || value.equals("true");
            Assert.assertEquals(value, on ? lazy : eager, lazyInputMaps(circuit));
            // Test compilers are quiet, which keeps warnings out of messages.toString().
            for (var message : compiler.messages.messages)
                Assert.assertFalse(message.toString(), message.toString().contains("Unknown setting"));
        }
    }

    /** A program with a LEFT JOIN that RemoveUselessLeftJoins removes; that pass is the
     * only one that reports a LEFT JOIN without effect. */
    static final String USELESS_LEFT_JOIN = """
            CREATE TABLE t(a INT NOT NULL PRIMARY KEY, c INT);
            CREATE TABLE s(x INT NOT NULL PRIMARY KEY, y INT);
            CREATE VIEW v AS SELECT t.a, t.c FROM t LEFT JOIN s ON t.c = s.x;""";

    /** FELDERA_DISABLE_OPTIMIZATIONS skips the passes it lists; spaces around names are ignored. */
    @Test
    public void disableOptimization() {
        String disable = "SET feldera_disable_optimizations = ' CSE,RemoveUselessLeftJoins';\n";
        for (String setting : List.of("", disable)) {
            DBSPCompiler compiler = this.testCompiler();
            compiler.submitStatementsForCompilation(setting + USELESS_LEFT_JOIN);
            getCircuit(compiler);
            boolean removed = false;
            for (var message : compiler.messages.messages) {
                Assert.assertFalse(message.toString(), message.errorType.equals("Unknown optimization"));
                removed |= message.warning && message.errorType.equals("LEFT JOIN has no effect");
            }
            Assert.assertEquals(setting, setting.isEmpty(), removed);
        }
    }

    /** Overwriting a variable, even with different case, produces a warning; the last value wins. */
    @Test
    public void overwriteSetting() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                SET FELDERA_DISABLE_OPTIMIZATIONS = 'RemoveUselessLeftJoins';
                SET feldera_disable_optimizations = 'CSE';
                """ + USELESS_LEFT_JOIN);
        getCircuit(compiler);
        TestUtil.assertMessagesContain(compiler, """
                warning: Overwriting value: Variable 'feldera_disable_optimizations' is already set to 'RemoveUselessLeftJoins'
                    2|SET feldera_disable_optimizations = 'CSE';
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^""");
        // The second list does not name RemoveUselessLeftJoins, so the pass runs
        TestUtil.assertMessagesContain(compiler, "LEFT JOIN has no effect");
    }

    /** A negative FELDERA_WINDOW_SHARING_THRESHOLD produces a warning, and the default applies. */
    @Test
    public void negativeWindowSharingThreshold() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                SET FELDERA_WINDOW_SHARING_THRESHOLD = -1;
                CREATE TABLE t(a INT, ts TIMESTAMP);
                CREATE VIEW v1 AS SELECT a FROM t WHERE a > 1 AND ts >= NOW() - INTERVAL 1 HOURS;
                CREATE VIEW v2 AS SELECT a FROM t WHERE a > 2 AND ts >= NOW() - INTERVAL 2 HOURS;""");
        CompilerCircuit cc = new CompilerCircuit(compiler);
        TestUtil.assertMessagesContain(compiler, """
                warning: Invalid setting: Variable 'feldera_window_sharing_threshold' must be a positive integer; -1 is ignored
                    1|SET FELDERA_WINDOW_SHARING_THRESHOLD = -1;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^""");
        // Two windows are fewer than the default threshold
        Assert.assertEquals(2, WindowInputStats.windows(cc).distinctInputCount());
    }

    static final String DUPLICATE_COLUMNS_TABLES = """
            CREATE TABLE t1(x1 INT, x2 INT);
            CREATE TABLE t2(x1 INT, x2 INT);
            CREATE TABLE t3(x1 INT, x10 INT);
            CREATE TABLE t4(x1 BIGINT, y INT);
            """;

    /** Issue 3363: a view can have two columns with the same name, unless the program
     * sets FELDERA_ALLOW_DUPLICATE_COLUMNS to OFF. */
    @Test
    public void duplicateColumns() {
        String view = "CREATE VIEW v AS SELECT * FROM t1 JOIN t2 ON t1.x1 = t2.x1;";
        for (String setting : List.of("", "SET FELDERA_ALLOW_DUPLICATE_COLUMNS = ON;")) {
            DBSPCompiler compiler = this.testCompiler();
            compiler.submitStatementsForCompilation(setting + DUPLICATE_COLUMNS_TABLES + view);
            getCircuit(compiler);
            for (var message : compiler.messages.messages)
                Assert.assertNotEquals("Unknown setting", message.errorType);
        }

        // The setting applies wherever it appears, here after the view
        this.statementsFailingInCompilation(
                DUPLICATE_COLUMNS_TABLES + view + "\nSET FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF;", """
                error: Duplicate column: View 'v' has several columns with the same name: 'x1', 'x2'.
                Use AS to give each column a different name; the program does not allow duplicate names, because it sets FELDERA_ALLOW_DUPLICATE_COLUMNS to OFF
                    5|CREATE VIEW v AS SELECT * FROM t1 JOIN t2 ON t1.x1 = t2.x1;
                                  ^""");
    }

    /** The duplicate names that FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF reports in each view. */
    @Test
    public void rejectDuplicateColumns() {
        String[][] queries = {
                { "SELECT t1.x1, t2.x1 FROM t1, t2", "'x1'" },
                { "SELECT t1.x1 AS a, t2.x2 AS a FROM t1, t2", "'a'" },
                { "SELECT *, x2 + 1 AS x1 FROM t1", "'x1'" },
                // The columns are x1, x2, x1, x10
                { "SELECT * FROM t1, t3", "'x1'" },
                // USING merges the columns x1 of t3 and t4
                { "SELECT * FROM t1 JOIN t2 USING (x1)", "'x2'" },
                { "SELECT * FROM t1 CROSS JOIN (t3 JOIN t4 USING (x1))", "'x1'" },
                { "SELECT x1 AS b, b FROM t1 FULL JOIN t4 USING (x1)", "'b'" },
                // The first query names the columns of a UNION
                { "SELECT * FROM t1, t3 UNION ALL SELECT x1, x2, x1 AS a, x2 AS b FROM t1", "'x1'" },
                // The UNION casts the columns x1 to BIGINT
                { "SELECT * FROM t1, t3 UNION ALL SELECT x1, y, x1 AS a, y AS b FROM t4", "'x1'" },
        };
        StringBuilder program = new StringBuilder("SET FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF;\n" + DUPLICATE_COLUMNS_TABLES);
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < queries.length; i++) {
            program.append("CREATE VIEW v").append(i).append(" AS ").append(queries[i][0]).append(";\n");
            expected.add("View 'v" + i + "' has several columns with the same name: " + queries[i][1] + ".");
        }
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(program.toString());
        compiler.getFinalCircuit(true);

        List<String> reported = compiler.messages.messages.stream()
                .filter(message -> message.errorType.equals("Duplicate column"))
                .map(message -> message.message.lines().findFirst().orElseThrow())
                .toList();
        Assert.assertEquals(expected, reported);
    }

    /** With FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF, the columns of a common table expression
     * or of a sub-query have the names that they have in the tables. */
    @Test
    public void rejectDuplicateColumnsInSubquery() {
        String[][] queries = {
                { "WITH s AS (SELECT * FROM t3, t4) SELECT y FROM s",
                  "Column has duplicate column name 'x1' and no column list specified" },
                { "SELECT * FROM (SELECT * FROM t1, t2) s", "Column 'x1' is ambiguous" },
                { "SELECT x1 FROM (SELECT * FROM t1, t2) s", "Column 'x1' is ambiguous" },
                { "SELECT x10 FROM (SELECT * FROM t1, t2) s", "Column 'x10' not found in any table" },
        };
        for (String[] query : queries)
            this.statementsFailingInCompilation("SET FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF;\n" +
                    DUPLICATE_COLUMNS_TABLES + "CREATE VIEW v AS " + query[0] + ";", query[1]);
    }

    /** FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF accepts these views. */
    @Test
    public void acceptDistinctColumns() {
        this.getCC("SET FELDERA_ALLOW_DUPLICATE_COLUMNS = OFF;\n" + DUPLICATE_COLUMNS_TABLES + """
                CREATE VIEW v0 AS SELECT * FROM t1 NATURAL JOIN t2;
                -- With ON, x10 is also the name of t4.x1 before USING removes it
                CREATE VIEW v1 AS SELECT *, 5 AS x10 FROM t1 JOIN t4 USING (x1);
                CREATE VIEW v2 AS SELECT x1, x2 AS "X1" FROM t1;
                CREATE VIEW v3 AS SELECT * EXCLUDE (t2.x1, t2.x2) FROM t1, t2;
                -- The program names the columns
                CREATE VIEW v4(a, b, c, d) AS SELECT * FROM t1, t2;
                CREATE VIEW v5 AS SELECT a FROM (SELECT * FROM t1, t2) AS s(a, b, c, d);
                CREATE VIEW v6 AS WITH s(a, b, c, d) AS (SELECT * FROM t1, t2) SELECT a FROM s;
                -- The names of these columns have no effect
                CREATE VIEW v7 AS SELECT x1 FROM t1 WHERE EXISTS (SELECT * FROM t2, t3 WHERE t2.x1 = t1.x1);
                CREATE VIEW v8 AS SELECT x1, x2 FROM t1 UNION ALL SELECT x1, x1 FROM t2;
                CREATE VIEW v9 AS SELECT x1 AS b, x1 FROM t1 UNION ALL SELECT x1, y FROM t4;
                CREATE VIEW v10 AS SELECT x1::BIGINT, x1 FROM t1;
                -- No query refers to a repeated name
                CREATE VIEW v11 AS SELECT COUNT(*) FROM (SELECT * FROM t1, t2) s;
                -- The columns of the sub-query are x1, x2, x10
                CREATE VIEW v12 AS SELECT x10 FROM (
                    SELECT * FROM t1 JOIN t2 USING (x1, x2) JOIN t3 USING (x1)) s;""");
    }

    /** A name that is not a pass, or a pass name with the wrong case, produces a warning. */
    @Test
    public void disableUnknownOptimization() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                SET feldera_disable_optimizations = 'CSE,Fake,cse';
                CREATE TABLE t(a INT);
                CREATE VIEW v AS SELECT * FROM t;""");
        getCircuit(compiler);
        String text = " is not the name of a compiler pass; the passes are: AdjustSqlIndex, BalancedJoins, CSE,";
        TestUtil.assertMessagesContain(compiler, "warning: Unknown optimization: 'Fake'" + text);
        TestUtil.assertMessagesContain(compiler, "warning: Unknown optimization: 'cse'" + text);
        TestUtil.assertMessagesContain(compiler, """
                    1|SET feldera_disable_optimizations = 'CSE,Fake,cse';
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                """);
        Assert.assertEquals(2, compiler.messages.warningCount());
        // The list names the visitors that wrapper passes run, not the wrappers
        String messages = compiler.messages.toString();
        Assert.assertTrue(messages.contains(" RemoveNoops,"));
        for (String wrapper : List.of("OptimizeWithGraph", "Conditional", "CircuitRewriter", "CircuitDispatcher"))
            Assert.assertFalse(wrapper, Pattern.compile("\\b" + wrapper + "\\b").matcher(messages).find());
    }

    @Test
    public void issue5436() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(used INTEGER, unused INTEGER) with ('skip_unused_columns' = 'true');
                CREATE TABLE T1(used INTEGER, unused INTEGER) with (
                   'connectors' = '[
                    {
                      "name": "unnamed",
                      "transport": {
                        "name": "delta_table_input",
                        "config": {
                          "uri": "s3://feldera-qa-data/deltalake-ingest/partitioned",
                          "mode": "snapshot",
                          "aws_access_key_id": "$AWS_ACCESS_KEY_ID",
                          "aws_secret_access_key": "$AWS_SECRET_ACCESS_KEY",
                          "aws_region": "us-west-1",
                          "snapshot_filter": "ts >= timestamp ''2022-01-01T00:00:00''",
                          "timestamp_column": "ts",
                          "skip_unused_columns": true
                        }
                      }
                    }]'
                );
                CREATE VIEW V AS SELECT used FROM ((SELECT * FROM T) UNION ALL (SELECT * FROM T1));""");
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        IInputOperator t = circuit.getInput(new ProgramIdentifier("t", false));
        Assert.assertNotNull(t);
        Boolean skip = t.getMetadata().skipUnusedColumns;
        Assert.assertNotNull(skip);
        Assert.assertTrue(skip);
        IInputOperator t1 = circuit.getInput(new ProgramIdentifier("t1", false));
        Assert.assertNotNull(t1);
        skip = t1.getMetadata().skipUnusedColumns;
        Assert.assertNotNull(skip);
        Assert.assertTrue(skip);
        Assert.assertTrue(compiler.messages.toString().contains(
                "The per-connector property 'skip_unused_columns' is deprecated;"));
    }

    private static final String TRIM_NESTED_ROW = """
            CREATE TABLE t(a INT, b ROW(w INT, x VARCHAR), c BIGINT);
            CREATE VIEW v AS SELECT t.b.x AS x FROM t;""";

    private DBSPCircuit trimInputs(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.ioOptions.trimInputs = true;
        compiler.options.languageOptions.incrementalize = true;
        compiler.submitStatementsForCompilation(sql);
        return getCircuit(compiler);
    }

    private static DBSPTypeTuple inputType(DBSPCircuit circuit) {
        IInputOperator input = circuit.getInput(new ProgramIdentifier("t", false));
        Assert.assertNotNull(input);
        return input.getDataOutputType().to(DBSPTypeZSet.class).elementType.to(DBSPTypeTuple.class);
    }

    @Test
    public void trimInputWithNestedRow() {
        DBSPTypeTuple input = inputType(this.trimInputs(TRIM_NESTED_ROW));
        Assert.assertEquals(1, input.size());
        DBSPTypeTuple nested = input.getFieldType(0).to(DBSPTypeTuple.class);
        Assert.assertTrue(nested.mayBeNull);
        Assert.assertEquals(2, nested.size());
    }

    @Test
    public void trimDoublyNestedRow() {
        DBSPTypeTuple input = inputType(this.trimInputs("""
                CREATE TABLE t(a INT, b ROW(w INT, y ROW(p INT, q VARCHAR) NOT NULL), c BIGINT);
                CREATE VIEW v AS SELECT t.b.y.q FROM t;"""));
        Assert.assertEquals(1, input.size());
        DBSPTypeTuple outer = input.getFieldType(0).to(DBSPTypeTuple.class);
        Assert.assertEquals(2, outer.size());
        DBSPTypeTuple inner = outer.getFieldType(1).to(DBSPTypeTuple.class);
        Assert.assertFalse(inner.mayBeNull);
        Assert.assertEquals(2, inner.size());
    }

    @Test
    public void trimArrayOfRow() {
        DBSPTypeTuple input = inputType(this.trimInputs("""
                CREATE TABLE t(a INT, b ROW(w INT, x VARCHAR) ARRAY, c BIGINT);
                CREATE VIEW v AS SELECT b[1].x FROM t;"""));
        Assert.assertEquals(1, input.size());
        DBSPTypeArray array = input.getFieldType(0).to(DBSPTypeArray.class);
        Assert.assertEquals(2, array.getElementType().to(DBSPTypeTuple.class).size());
    }

    @Test
    public void trimAllInputsForCount() {
        DBSPTypeTuple input = inputType(this.trimInputs("""
                CREATE TABLE t(a INT, b BIGINT);
                CREATE VIEW v AS SELECT COUNT(*) AS n FROM t;"""));
        Assert.assertEquals(0, input.size());
    }

    @Test
    public void trimUnusedLatenessColumnForCount() {
        DBSPCircuit circuit = this.trimInputs("""
                CREATE TABLE t(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, b BIGINT);
                CREATE VIEW v AS SELECT COUNT(*) AS n FROM t;""");
        Assert.assertEquals(0, inputType(circuit).size());
        Assert.assertFalse(Linq.any(circuit.getAllOperators(), op -> op.is(DBSPWaterlineOperator.class)));
    }

    @Test
    public void trimKeepsUsedLatenessColumn() {
        DBSPCircuit circuit = this.trimInputs("""
                CREATE TABLE t(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, b BIGINT);
                CREATE VIEW v AS SELECT ts, COUNT(*) AS n FROM t GROUP BY ts;""");
        Assert.assertEquals(1, inputType(circuit).size());
        Assert.assertTrue(Linq.any(circuit.getAllOperators(), op -> op.is(DBSPWaterlineOperator.class)));
    }

    @Test
    public void trimNestedRowThroughCatalog() throws IOException, SQLException, InterruptedException {
        assumeRustBackend();
        File sql = createInputScript(TRIM_NESTED_ROW);
        CompilerMessages messages = CompilerMain.execute("-i", "--trimInputs", "-o", TEST_FILE_PATH, sql.getPath());
        Assert.assertEquals(messages.toString(), 0, messages.exitCode);
        Files.writeString(Path.of(TEST_FILE_PATH), """
                #[test]
                fn trimmed_nested_row() {
                    use static_connectors::{CircuitCatalog, RecordFormat};
                    use serde_json::json;

                    let (mut circuit, catalog) = circuit(CircuitConfig::with_workers(1)).unwrap();
                    let format = || RecordFormat::Json(Default::default());
                    let mut input = catalog.input_collection_handle(&SqlIdentifier::from("t")).unwrap()
                        .handle.configure_deserializer(format()).unwrap();
                    let output = catalog.output_handles(&SqlIdentifier::from("v")).unwrap();
                    output.enable_count.enable();
                    let row = br#"{"a":1,"b":{"w":2,"x":"kept"},"c":3}"#.as_slice();
                    let null_row = br#"{"a":4,"b":null,"c":5}"#.as_slice();
                    for (record, expected, weight) in [
                        (row, json!({"x":"kept"}), 1),
                        (null_row, json!({"x":null}), 1),
                        (row, json!({"x":"kept"}), -1),
                    ] {
                        if weight > 0 {
                            input.insert(record, &None).unwrap();
                        } else {
                            input.delete(record, &None).unwrap();
                        }
                        input.flush().unwrap();
                        circuit.transaction().unwrap();
                        let batch = output.delta_handle.take_readers().whole;
                        let mut cursor = batch.cursor(format()).unwrap();
                        assert!(cursor.key_valid());
                        assert_eq!(cursor.key_to_json().unwrap(), expected);
                        assert_eq!(cursor.weight(), weight);
                        cursor.step_key().unwrap();
                        assert!(!cursor.key_valid());
                    }
                }
                """, StandardOpenOption.APPEND);
        compileAndTestRust(true);
    }

    @Test
    public void trimUnusedInputColumns() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(used INTEGER, unused INTEGER);
                CREATE TABLE T1(used INTEGER, unused INTEGER) with ('materialized' = 'true');
                CREATE VIEW V AS SELECT used FROM ((SELECT * FROM T) UNION ALL (SELECT * FROM T1));""");
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        IInputOperator input = circuit.getInput(new ProgramIdentifier("t", false));
        Assert.assertNotNull(input);
        DBSPTypeTuple tuple = input.getDataOutputType().to(DBSPTypeZSet.class).elementType.to(DBSPTypeTuple.class);
        // Field 'unused' has been dropped
        Assert.assertEquals(1, tuple.size());

        input = circuit.getInput(new ProgramIdentifier("t1", false));
        Assert.assertNotNull(input);
        tuple = input.getDataOutputType().to(DBSPTypeZSet.class).elementType.to(DBSPTypeTuple.class);
        // Field 'unused' is not dropped from materialized tables
        Assert.assertEquals(2, tuple.size());

        ObjectNode json = compiler.getIOMetadataAsJson();
        JsonNode t1 = json.get("inputs").get(1);
        Assert.assertEquals("t1", t1.get("name").asText());

        JsonNode unused = t1.get("fields").get(1);
        Assert.assertTrue(unused.get("unused").asBoolean());
        JsonNode used = t1.get("fields").get(0);
        Assert.assertFalse(used.get("unused").asBoolean());
    }

    @Test
    public void issue3427() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE t1(c1 INTEGER);
                CREATE VIEW v1 AS SELECT ELEMENT(ARRAY [2, 3]) FROM t1;""");
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        TestUtil.assertMessagesContain(compiler.messages,
                "Column 'c1' of table 't1' is unused");
    }

    @Test
    public void issue3706() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(x INT, y INT);
                CREATE VIEW V as (SELECT * FROM T) UNION ALL (SELECT y, x FROM T);
                """);
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        TestUtil.assertMessagesContain(compiler.messages, """
                While compiling:
                    1|CREATE TABLE T(x INT, y INT);
                    2|CREATE VIEW V as (SELECT * FROM T) UNION ALL (SELECT y, x FROM T);
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                warning: Fields reordered: The input collections of a 'UNION' operation have columns with the same names, but in a different order.  This may be a mistake.
                Note that UNION never reorders fields.
                First type: (x INTEGER, y INTEGER)
                Mismatched type: (y INTEGER, x INTEGER)""");
    }

    /** Two views with the same definition always have the same contents. */
    @Test
    public void identicalViews() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(x INT, y INT);
                CREATE VIEW V1 AS SELECT x FROM T WHERE y > 0;
                CREATE VIEW V2 AS SELECT x FROM T WHERE y > 0;""");
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        TestUtil.assertMessagesContain(compiler.messages,
                "warning: Identical views: View 'v2' always has the same contents as view 'v1'");
    }

    @Test
    public void casing() throws IOException, InterruptedException, SQLException {
        String sql = """
                CREATE TABLE "T" (COL1 INT NOT NULL);
                CREATE TABLE "t" (COL1 INT NOT NULL, COL2 DOUBLE NOT NULL);
                CREATE VIEW V AS SELECT COL1, rlike(COL2, 'asf') FROM "t";""";
        File file = createInputScript(sql);
        CompilerMessages messages = CompilerMain.execute(
                "-q", "-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        messages.print();
        Assert.assertEquals(0, messages.errorCount());
        BaseSQLTests.compileAndTestRust(true);
    }

    void cleanupUdf() throws IOException {
        Files.newOutputStream(Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME),
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING).close();
        createEmptyStubs();
    }

    @Test
    public void testUDFTypeError() throws IOException, SQLException {
        File file = createInputScript("""
                CREATE FUNCTION myfunction(d DATE, i INTEGER) RETURNS VARCHAR NOT NULL;
                CREATE VIEW V AS SELECT myfunction(DATE '2023-10-20', '5');""");
        CompilerMessages messages = CompilerMain.execute("--noRust", file.getPath());
        Assert.assertEquals(1, messages.errorCount());
        Assert.assertTrue(messages.toString().contains(
                "Cannot apply 'myfunction' to arguments of type 'myfunction(<DATE>, <CHAR(1)>)'. " +
                        "Supported form(s): myfunction(<DATE>, <INTEGER>)"));
    }

    @Test
    public void testUDA() throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE LINEAR AGGREGATE I8_AVG(s TINYINT) RETURNS TINYINT;
                CREATE TABLE T(x TINYINT);
                CREATE VIEW V AS SELECT I8_AVG(x) FROM T;""");

        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        PrintWriter script = new PrintWriter(udf, StandardCharsets.UTF_8);
        script.println("""
                use feldera_sqllib::*;
                use crate::Tup2;

                pub type i8_avg_accumulator_type = Tup2<i32, i32>;

                pub fn i8_avg_map(val: i8) -> i8_avg_accumulator_type {
                    Tup2::new(val as i32, 1)
                }

                pub fn i8_avg_post(val: i8_avg_accumulator_type) -> i8 {
                    (val.0 / val.1).try_into().unwrap()
                }
                """);
        script.close();
        CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        BaseSQLTests.compileAndTestRust(false);
        cleanupUdf();
    }

    @Test
    public void issue5300() throws IOException, SQLException, InterruptedException {
        File file = createInputScript("""
                CREATE LINEAR AGGREGATE u64_sum(value INT) RETURNS INT;

                CREATE TABLE A (
                    id VARCHAR(20) NOT NULL PRIMARY KEY,
                    a VARCHAR(64),
                    b VARCHAR(64),
                    sno INT,
                    small BIGINT,
                    num1 INT,
                    num2 INT
                ) WITH ('append_only' = 'true');

                CREATE VIEW b AS
                SELECT id, a, b, u64_sum(num1), u64_sum(num2), SUM(small), MAX(sno)
                FROM A
                GROUP BY id, a, b""");

        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        PrintWriter script = new PrintWriter(udf, StandardCharsets.UTF_8);
        script.println("""
                use feldera_sqllib::*;

                pub type u64_sum_accumulator_type = i64;

                pub fn u64_sum_map(val: i32) -> u64_sum_accumulator_type {
                    val.into()
                }

                pub fn u64_sum_post(val: u64_sum_accumulator_type) -> i32 {
                    val.try_into().unwrap()
                }
                """);
        script.close();
        CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        BaseSQLTests.compileAndTestRust(false);
        cleanupUdf();
    }


    @Test
    public void testUDA2() throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE LINEAR AGGREGATE I128_SUM(s BINARY(16)) RETURNS BINARY(16);
                CREATE TABLE T(x BINARY(16), y BINARY(16) NOT NULL);
                CREATE MATERIALIZED VIEW V AS SELECT I128_SUM(x) AS S, I128_SUM(y) AS N FROM T;""");

        // Save a copy of cargo.toml
        Path cargo = Paths.get(RUST_DIRECTORY, "..", "Cargo.toml");
        Path cargoBackup = Paths.get(RUST_DIRECTORY, "..", "Cargo.toml.bak");
        try {
            Files.copy(cargo, cargoBackup, StandardCopyOption.REPLACE_EXISTING);
            String cargoContents = Utilities.readFile(cargo);
            cargoContents = cargoContents.replace("[dependencies]",
                    """
                            [dependencies]
                            i256 = { version = "0.2.2", features = ["num-traits"] }
                            num-traits = "0.2.19"
                            """);
            PrintWriter p = new PrintWriter(cargo.toFile(), StandardCharsets.UTF_8);
            p.write(cargoContents);
            p.close();

            File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
            PrintWriter script = new PrintWriter(udf, StandardCharsets.UTF_8);
            script.println("""
                    use i256::I256;
                    use feldera_sqllib::*;
                    use crate::{AddAssignByRef, AddByRef, HasZero, MulByRef, SizeOf, Tup3};
                    use derive_more::Add;
                    use num_traits::Zero;
                    use rkyv::Fallible;
                    use std::ops::AddAssign;

                    #[derive(Add, Clone, Debug, Default, PartialOrd, Ord, Eq, PartialEq, Hash)]
                    pub struct I256Wrapper {
                        pub data: I256,
                    }

                    impl SizeOf for I256Wrapper {
                        fn size_of_children(&self, context: &mut size_of::Context) {}
                    }

                    impl From<[u8; 32]> for I256Wrapper {
                        fn from(value: [u8; 32]) -> Self {
                            Self { data: I256::from_be_bytes(value) }
                        }
                    }

                    impl From<&[u8]> for I256Wrapper {
                        fn from(value: &[u8]) -> Self {
                            let mut padded = [0u8; 32];
                            // If original value is negative, pad with sign
                            if value[0] & 0x80 != 0 {
                                padded.fill(0xff);
                            }
                            let len = value.len();
                            if len > 32 {
                                panic!("Slice larger than target");
                            }
                            padded[32-len..].copy_from_slice(&value[..len]);
                            Self { data: I256::from_be_bytes(padded) }
                        }
                    }

                    impl MulByRef<Weight> for I256Wrapper {
                        type Output = Self;

                        fn mul_by_ref(&self, other: &Weight) -> Self::Output {
                            println!("Mul {:?} by {}", self, other);
                            Self {
                                data: self.data.checked_mul_i64(*other)
                                    .expect("Overflow during multiplication"),
                            }
                        }
                    }

                    impl HasZero for I256Wrapper {
                        fn zero() -> Self {
                            Self { data: I256::zero() }
                        }

                        fn is_zero(&self) -> bool {
                            self.data.is_zero()
                        }
                    }

                    impl AddByRef for I256Wrapper {
                        fn add_by_ref(&self, other: &Self) -> Self {
                            Self { data: self.data.add(other.data) }
                        }
                    }

                    impl AddAssignByRef<Self> for I256Wrapper {
                        fn add_assign_by_ref(&mut self, other: &Self) {
                            self.data += other.data
                        }
                    }

                    #[repr(C)]
                    #[derive(Debug, Copy, Clone, PartialOrd, Ord, Eq, PartialEq)]
                    pub struct ArchivedI256Wrapper {
                        pub bytes: [u8; 32],
                    }

                    impl rkyv::Archive for I256Wrapper {
                        type Archived = ArchivedI256Wrapper;
                        type Resolver = ();

                        #[inline]
                        unsafe fn resolve(&self, pos: usize, _: Self::Resolver, out: *mut Self::Archived) {
                            out.write(ArchivedI256Wrapper {
                                bytes: self.data.to_be_bytes(),
                            });
                        }
                    }

                    impl<S: Fallible + ?Sized> rkyv::Serialize<S> for I256Wrapper {
                        #[inline]
                        fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
                            Ok(())
                        }
                    }

                    impl<D: Fallible + ?Sized> rkyv::Deserialize<I256Wrapper, D> for ArchivedI256Wrapper {
                        #[inline]
                        fn deserialize(&self, _: &mut D) -> Result<I256Wrapper, D::Error> {
                            Ok(I256Wrapper::from(self.bytes))
                        }
                    }

                    impl dbsp::dynamic::OrdRepr<I256Wrapper> for ArchivedI256Wrapper {
                        fn ord_cmp(&self, other: &I256Wrapper) -> std::cmp::Ordering {
                            I256::from_be_bytes(self.bytes).cmp(&other.data)
                        }
                    }

                    pub type i128_sum_accumulator_type = I256Wrapper;

                    pub fn i128_sum_map(val: ByteArray) -> i128_sum_accumulator_type {
                        I256Wrapper::from(val.as_slice())
                    }

                    pub fn i128_sum_post(val: i128_sum_accumulator_type) -> ByteArray {
                        // Check for overflow
                        if val.data < I256::from(i128::MIN) || val.data > I256::from(i128::MAX) {
                            panic!("Result of aggregation {} does not fit in 128 bits", val.data);
                        }
                        ByteArray::new(&val.data.to_be_bytes()[16..])
                    }
                    """);
            script.close();
            CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
            if (messages.errorCount() > 0)
                throw new RuntimeException(messages.toString());
            BaseSQLTests.compileAndTestRust(false);
        } finally {
            // Restore cargo.toml
            cleanupUdf();
            Files.copy(cargoBackup, cargo, StandardCopyOption.REPLACE_EXISTING);
            Utilities.deleteFile(cargoBackup.toFile(), true);
        }
    }

    @Test
    public void testUDP() throws IOException, InterruptedException, SQLException {
        // Test user-defined preprocessor
        String sql = """
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                   "transport": {
                      "name": "datagen",
                      "config": {}
                   },
                   "preprocessor": [{
                      "name": "example",
                      "message_oriented": true,
                      "config": {}
                   }],
                   "config": {}
                }]');
                CREATE MATERIALIZED VIEW V AS SELECT * FROM T;""";

        // The UDF names adapterlib, which the 'adapterlib' feature of the test crate supplies
        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        try {
            PrintWriter udfWriter = new PrintWriter(udf, StandardCharsets.UTF_8);
            udfWriter.println("""
                    use feldera_adapterlib::format::{ParseError, Splitter};
                    use feldera_types::preprocess::PreprocessorConfig;
                    use feldera_adapterlib::preprocess::{
                        Preprocessor, PreprocessorCreateError, PreprocessorFactory,
                    };

                    pub struct ExamplePreprocessor;

                    impl Preprocessor for ExamplePreprocessor {
                        fn process(&mut self, data: &[u8]) -> (Vec<u8>, Vec<ParseError>) {
                            (data.to_vec(), vec![])
                        }

                        fn fork(&self) -> Box<dyn Preprocessor> {
                            Box::new(ExamplePreprocessor)
                        }

                        fn splitter(&self) -> Option<Box<dyn Splitter>> {
                            None
                        }
                    }

                    pub struct ExamplePreprocessorFactory;

                    impl PreprocessorFactory for ExamplePreprocessorFactory {
                        fn create(
                            &self,
                            _config: &PreprocessorConfig,
                        ) -> Result<Box<dyn Preprocessor>, PreprocessorCreateError> {
                            Ok(Box::new(ExamplePreprocessor))
                        }
                    }""");
            udfWriter.close();
            File file = createInputScript(sql);
            CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
            if (messages.errorCount() > 0)
                throw new RuntimeException(messages.toString());
            BaseSQLTests.compileAndTestRust(false);
        } finally {
            cleanupUdf();
        }
    }

    @Test
    public void testPostprocessor() throws IOException, InterruptedException, SQLException {
        // Test user-defined postprocessor
        String sql = """
                CREATE TABLE T(x INT);
                CREATE VIEW V WITH ('connectors' = '[{
                   "postprocessor": [{
                      "name": "example",
                      "config": {}
                   }],
                   "config": {}
                }]') AS SELECT * FROM T;""";

        // The UDF names adapterlib, which the 'adapterlib' feature of the test crate supplies
        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        try {
            PrintWriter udfWriter = new PrintWriter(udf, StandardCharsets.UTF_8);
            udfWriter.println("""
                    use feldera_adapterlib::format::{ParseError, Splitter};
                    use feldera_types::postprocess::PostprocessorConfig;
                    use feldera_adapterlib::postprocess::{
                        Postprocessor, PostprocessorCreateError, PostprocessorFactory,
                    };

                    pub struct ExamplePostprocessor;

                    impl Postprocessor for ExamplePostprocessor {
                        fn push_buffer(&mut self, data: &[u8]) -> anyhow::Result<Vec<u8>> {
                            Ok(data.to_vec())
                        }

                        fn fork(&self) -> Box<dyn Postprocessor> {
                            Box::new(ExamplePostprocessor)
                        }
                    }

                    pub struct ExamplePostprocessorFactory;

                    impl PostprocessorFactory for ExamplePostprocessorFactory {
                        fn create(
                            &self,
                            _config: &PostprocessorConfig,
                        ) -> Result<Box<dyn Postprocessor>, PostprocessorCreateError> {
                            Ok(Box::new(ExamplePostprocessor))
                        }
                    }""");
            udfWriter.close();
            File file = createInputScript(sql);
            CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
            if (messages.errorCount() > 0)
                throw new RuntimeException(messages.toString());
            BaseSQLTests.compileAndTestRust(false);
        } finally {
            // A udf.rs left behind here would break every later test that builds this crate
            cleanupUdf();
        }
    }

    @Test
    public void testUDF() throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE FUNCTION contains_number(str VARCHAR NOT NULL, value DECIMAL(2, 0)) RETURNS BOOLEAN NOT NULL;
                CREATE VIEW V0 AS SELECT contains_number(CAST('YES: 10 NO:5.1 MAYBE: 2' AS VARCHAR), 5.1);
                CREATE FUNCTION "EMPTY"() RETURNS VARCHAR;
                CREATE VIEW V1 AS SELECT "EMPTY"();""");

        File udf = Paths.get(RUST_DIRECTORY, DBSPCompiler.UDF_FILE_NAME).toFile();
        PrintWriter script = new PrintWriter(udf, StandardCharsets.UTF_8);
        script.println("""
                use feldera_sqllib::*;
                pub fn contains_number(str: SqlString, value: Option<SqlDecimal<2, 0>>) -> Result<bool, Box<dyn std::error::Error>> {
                   match value {
                       None => Err("null value".into()),
                       Some(value) => Ok(str.str().contains(&format!("{}", value).to_string())),
                   }
                }
                pub fn EMPTY() -> Result<Option<SqlString>, Box<dyn std::error::Error>> {
                   Ok(Some(SqlString::new()))
                }""");
        script.close();
        CompilerMessages messages = CompilerMain.execute("-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        BaseSQLTests.compileAndTestRust(false);

        Path protos = Paths.get(BaseSQLTests.RUST_DIRECTORY, DBSPCompiler.STUBS_FILE_NAME);
        Assert.assertTrue(protos.toFile().exists());
        List<String> str = Files.readAllLines(protos);
        Assert.assertEquals("""
                // Compiler-generated file.
                // This file contains stubs for user-defined functions declared in the SQL program.
                // Each stub defines a function prototype that must be implemented in `udf.rs`.
                // Copy these stubs to `udf.rs`, replacing their bodies with the actual UDF implementation.
                // See detailed documentation in https://docs.feldera.com/sql/udf.

                #![allow(non_snake_case)]

                use feldera_sqllib::*;
                use crate::*;
                pub fn contains_number(str: SqlString, value: Option<SqlDecimal<2, 0>>) -> Result<bool, Box<dyn std::error::Error>> {
                    udf::contains_number(
                        str,
                        value)
                }

                pub fn EMPTY() -> Result<Option<SqlString>, Box<dyn std::error::Error>> {
                    udf::EMPTY()
                }
                """, String.join(System.lineSeparator(), str));
        Utilities.deleteFile(protos.toFile(), true);
        cleanupUdf();
    }

    @Test
    public void testDefaultColumnValueCompiler() throws IOException, InterruptedException, SQLException {
        String sql = """
                CREATE FUNCTION PLUSONE(x DOUBLE NOT NULL) RETURNS DOUBLE NOT NULL AS x + 1.0;
                CREATE TABLE T (COL1 INT NOT NULL DEFAULT 0, COL2 DOUBLE DEFAULT PLUSONE(0.0), COL3 VARCHAR DEFAULT NULL);
                CREATE VIEW V AS SELECT COL1 FROM T;""";
        File file = createInputScript(sql);
        CompilerMessages messages = CompilerMain.execute("-q", "-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        messages.print();
        Assert.assertEquals(0, messages.errorCount());
        BaseSQLTests.compileAndTestRust(false);
    }

    @Test
    public void testDefaultConnectorMetadata() throws IOException, InterruptedException, SQLException {
        String sql = """
                CREATE TABLE T (
                    KAFKA_TOPIC VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['kafka_topic'] AS VARCHAR),
                    TOPIC_OR_EMPTY VARCHAR NOT NULL DEFAULT COALESCE(CAST(CONNECTOR_METADATA()['topic'] AS VARCHAR), '')
                );
                CREATE VIEW V AS SELECT KAFKA_TOPIC, TOPIC_OR_EMPTY FROM T;""";
        File file = createInputScript(sql);
        CompilerMessages messages = CompilerMain.execute("-q", "-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        messages.print();
        Assert.assertEquals(0, messages.errorCount());
        BaseSQLTests.compileAndTestRust(false);
    }

    @Test
    public void testHelpMessage() throws SQLException {
        // If this test fails you should update sql-to-dbsp-compiler/using.md
        PrintStream save = System.out;
        ByteArrayOutputStream capture = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capture));
        CompilerMain.execute("-h");
        System.setOut(save);
        String captured = capture.toString();
        Assert.assertEquals("""
                Usage: sql-to-dbsp [options] Input file to compile
                  Options:
                    --alltables
                      Generate an input for each CREATE TABLE, even if the table is not used\s
                      by any view
                      Default: false
                    --anonymize
                      Produce in the output file an anonymized version of the input program
                      Default: false
                    --correlatedColumns
                      Dump information about the columns that are used in join equality\s
                      comparisons\s
                      Default: false
                    --crates
                      Followed by a program name. Generates code using multiple crates;\s
                      `outputFile` is interpreted as a directory.
                      Default: <empty string>
                    --dataflow
                      Emit the Dataflow graph of the program in the specified JSON file
                    --enterprise
                      Generate code supporting enterprise features
                      Default: false
                    --errors
                      Error output file; stderr if not specified
                      Default: <empty string>
                    --format
                      Output the SQL program reformatted
                      Default: false
                    --gen2
                      Compile for the Gen-2 engine: emit the circuit IR (as --jit does) and\s
                      drop the primary-key columns from the value of an indexed source
                      Default: false
                    --handles
                      Use handles (true) or Catalog (false) in the emitted Rust code
                      Default: false
                    -h, --help, -?
                      Show this message and exit
                    --ignoreOrder
                      Ignore ORDER BY clauses at the end
                      Default: false
                    --je, -je
                      Emit error messages as a JSON array to the error output
                      Default: false
                    --jit
                      Emit a JSON representation suitable for an interpreter
                      Default: false
                    --jpg, -jpg
                      Emit a jpg image of the circuit instead of Rust
                      Default: false
                    --js, -js
                      Emit a JSON file containing the schema of all views and tables in the\s
                      specified file.
                    --no-restrict-io
                      Do not restrict the types of columns allowed in tables and views
                      Default: false
                    --noRust
                      Do not generate Rust output files
                      Default: false
                    --outputsAreSets
                      Ensure that outputs never contain duplicates
                      Default: false
                    --plan
                      Emit the Calcite plan of the program in the specified JSON file
                    --png, -png
                      Emit a png image of the circuit instead of Rust
                      Default: false
                    --runtime
                      Followed by a path.  Path to the runtime to use.  Used in conjunction\s
                      with '--crates'.
                      Default: <empty string>
                    --streaming
                      Compiling a streaming program, where only inserts are allowed
                      Default: false
                    --svg, -svg
                      Emit an svg image of the circuit instead of Rust
                      Default: false
                    --trimInputs
                      Do not ingest unused fields of input tables
                      Default: false
                    --unaryPlusNoop
                      Compile unary plus into a no-operation; similar to sqlite
                      Default: false
                    --version
                      Print compiler version
                    -O
                      Optimization level (0, 1, or 2)
                      Default: 2
                    -T
                      Specify logging level for a class (can be repeated)
                      Syntax: -Tkey=value
                      Default: {}
                    -i
                      Generate an incremental circuit
                      Default: false
                    -o
                      Output file; stdout if not specified
                      Default: <empty string>
                    -q
                      Quiet: do not print warnings
                      Default: false
                    -v
                      Output verbosity
                      Default: 0

                """, captured);
    }

    @Test
    public void generatePlanTest() throws IOException, SQLException {
        String sql = """
            CREATE TABLE T (COL1 INT NOT NULL, COL2 DOUBLE NOT NULL);
            CREATE VIEW V1 AS SELECT COL1 FROM T;
            CREATE VIEW V2 AS SELECT SUM(COL1) FROM T;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMain.execute("--plan", json.getPath(), "--noRust", file.getPath());
        String jsonContents = Utilities.readFile(json.toPath());
        String expected = TestUtil.readStringFromResourceFile("metadataTests-generatePlan.json");
        Assert.assertEquals(expected, jsonContents);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertNotNull(parsed);
    }

    @Test
    public void issue8025() throws IOException, SQLException {
        String sql = """
                CREATE TABLE "🐍t"(s VARCHAR);
                CREATE VIEW V AS SELECT s || '🐍x' FROM "🐍t";""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages messages = CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, messages.exitCode);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertEquals(mapper.valueToTree(Arrays.asList(sql.split("\n"))), parsed.get("sources"));
        Set<String> tables = new HashSet<>();
        for (JsonNode operator : parsed.get("mir"))
            if (operator.has("table"))
                tables.add(operator.get("table").asText());
        Assert.assertTrue(tables.toString(), tables.contains("🐍t"));
    }

    /** The dataflow report escapes a view name that is a JSON key */
    @Test
    public void dataflowViewNameKey() throws IOException, SQLException {
        String sql = """
                CREATE TABLE T(x INT);
                CREATE VIEW "🐍\\q" AS SELECT x FROM T;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages messages = CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, messages.exitCode);
        JsonNode parsed = Utilities.deterministicObjectMapper().readTree(json);
        Assert.assertTrue(parsed.get("calcite_plan").has("🐍\\q"));
    }

    @Test
    public void generateDFTest() throws IOException, SQLException {
        String sql = """
            CREATE TABLE T (COL1 INT NOT NULL, COL2 DOUBLE NOT NULL);
            CREATE VIEW V AS SELECT SUM(COL1) FROM T;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute(
                "-i", "--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, msg.exitCode);
        String jsonContents = Utilities.readFile(json.toPath());
        String expected = TestUtil.readStringFromResourceFile("metadataTests-generateDF.json");
        Assert.assertEquals(expected, jsonContents);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertNotNull(parsed);
    }

    @Test
    public void issue3861() throws IOException, SQLException {
        String sql = """
            CREATE TABLE T (COL1 INT NOT NULL, COL2 DOUBLE NOT NULL);
            CREATE VIEW V AS SELECT SUM(COL1) FROM T;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute(
                "--dataflow", json.getPath(), file.getPath(), "--noRust");
        Assert.assertEquals(0, msg.exitCode);
        Assert.assertTrue(json.exists());
    }

    @Test
    public void generateDFRecursiveTest() throws IOException, SQLException {
        // input table currently unused
        String sql = """
                DECLARE RECURSIVE view fibonacci(n INT, value INT);
                create table input (x int);

                create view fibonacci AS
                (
                    -- Base case: first two Fibonacci numbers
                    select 0 as n, 0 as value
                    union all
                    select 1 as n, 1 as value
                )
                union all
                (
                    -- Compute F(n)=F(n-1)+F(n-2)
                    select
                        prev.n + 1 as n,
                        (prev.value + curr.value) as value
                    from fibonacci as curr
                    join fibonacci as prev
                    on prev.n = curr.n - 1
                    where curr.n < 10 and prev.n < 10
                );""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        PrintStream savedOut = System.out;
        System.setOut(NullPrintStream.INSTANCE);
        CompilerMessages msg = CompilerMain.execute(
                "-i", "-v", "1", "--dataflow", json.getPath(), "--noRust", file.getPath());
        System.setOut(savedOut);
        Assert.assertEquals(0, msg.exitCode);
        String jsonContents = Utilities.readFile(json.toPath());
        String expected = TestUtil.readStringFromResourceFile("metadataTests-generateDFRecursive.json");
        Assert.assertEquals(expected, jsonContents);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertNotNull(parsed);
    }

    @Test
    public void testFibonacci() throws IOException, SQLException {
        String sql = """
                DECLARE RECURSIVE view fibonacci(n INT, value INT);
                create table input (x int);

                create view fibonacci AS
                (
                    -- Base case: first two Fibonacci numbers
                    select 0 as n, 0 as value
                    union all
                    select 1 as n, 1 as value
                )
                union all
                (
                    -- Compute F(n)=F(n-1)+F(n-2)
                    select
                        prev.n + 1 as n,
                        (prev.value + curr.value) as value
                    from fibonacci as curr
                    join fibonacci as prev
                    on prev.n = curr.n - 1
                    where curr.n < 10 and prev.n < 10
                );

                create view fib_outputs as select * from fibonacci;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute(
                "-js", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, msg.exitCode);
        String js = Utilities.readFile(json.toPath());
        Assert.assertFalse(js.contains("fibonacci" + DeclareViewStatement.declSuffix));
    }

    @Test
    public void testSchema() throws IOException, SQLException {
        String sql = """
                CREATE TABLE T (
                COL1 INT NOT NULL
                , COL2 DOUBLE NOT NULL FOREIGN KEY REFERENCES S(COL0) DEFAULT 1e0
                , COL3 VARCHAR(3) NOT NULL PRIMARY KEY
                , COL4 VARCHAR(3) ARRAY
                , COL5 MAP<INT, INT>
                , COL6 TIMESTAMP LATENESS INTERVAL '5 10:10' DAYS TO MINUTES
                );
                CREATE VIEW V AS SELECT COL1 AS "xCol" FROM T;
                CREATE VIEW V1 ("yCol") AS SELECT COL1 FROM T;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages message = CompilerMain.execute(
                "-js", json.getPath(), "--noRust", file.getPath());
        if (message.exitCode != 0)
            System.err.println(message);
        Assert.assertEquals(0, message.exitCode);
        TestUtil.assertMessagesContain(message,
                "Table 's', referred in FOREIGN KEY constraint of table 't', does not exist");
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertNotNull(parsed);
        String jsonContents = Utilities.readFile(json.toPath());
        Assert.assertEquals("""
                {
                  "inputs" : [ {
                    "name" : "t",
                    "case_sensitive" : false,
                    "fields" : [ {
                      "name" : "col1",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "type" : "INTEGER"
                      },
                      "unused" : false
                    }, {
                      "name" : "col2",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "type" : "DOUBLE"
                      },
                      "default" : "1.0E0",
                      "unused" : true
                    }, {
                      "name" : "col3",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "precision" : 3,
                        "type" : "VARCHAR"
                      },
                      "unused" : false
                    }, {
                      "name" : "col4",
                      "case_sensitive" : false,
                      "columntype" : {
                        "component" : {
                          "nullable" : true,
                          "precision" : 3,
                          "type" : "VARCHAR"
                        },
                        "nullable" : true,
                        "type" : "ARRAY"
                      },
                      "unused" : true
                    }, {
                      "name" : "col5",
                      "case_sensitive" : false,
                      "columntype" : {
                        "key" : {
                          "nullable" : false,
                          "type" : "INTEGER"
                        },
                        "nullable" : true,
                        "type" : "MAP",
                        "value" : {
                          "nullable" : true,
                          "type" : "INTEGER"
                        }
                      },
                      "unused" : true
                    }, {
                      "name" : "col6",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : true,
                        "precision" : 6,
                        "type" : "TIMESTAMP"
                      },
                      "lateness" : "INTERVAL '5 10:10' DAY TO MINUTE",
                      "unused" : true
                    } ],
                    "primary_key" : [ "col3" ],
                    "materialized" : false,
                    "foreign_keys" : [ {
                      "source" : "t",
                      "columns" : [ "col2" ],
                      "refers" : "s",
                      "tocolumns" : [ "col0" ]
                    } ]
                  } ],
                  "outputs" : [ {
                    "name" : "error_view",
                    "case_sensitive" : false,
                    "fields" : [ {
                      "name" : "table_or_view_name",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "precision" : -1,
                        "type" : "VARCHAR"
                      },
                      "unused" : false
                    }, {
                      "name" : "message",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "precision" : -1,
                        "type" : "VARCHAR"
                      },
                      "unused" : false
                    }, {
                      "name" : "metadata",
                      "case_sensitive" : false,
                      "columntype" : {
                        "nullable" : false,
                        "precision" : -1,
                        "type" : "VARCHAR"
                      },
                      "unused" : false
                    } ],
                    "materialized" : false
                  }, {
                    "name" : "v",
                    "case_sensitive" : false,
                    "fields" : [ {
                      "name" : "xCol",
                      "case_sensitive" : true,
                      "columntype" : {
                        "nullable" : false,
                        "type" : "INTEGER"
                      },
                      "unused" : false
                    } ],
                    "materialized" : false
                  }, {
                    "name" : "v1",
                    "case_sensitive" : false,
                    "fields" : [ {
                      "name" : "yCol",
                      "case_sensitive" : true,
                      "columntype" : {
                        "nullable" : false,
                        "type" : "INTEGER"
                      },
                      "unused" : false
                    } ],
                    "materialized" : false
                  } ]
                }""", jsonContents);
    }

    @Test
    public void jsonErrorTest() throws IOException, SQLException {
        File file = createInputScript("CREATE VIEW V AS SELECT * FROM T;");
        CompilerMessages messages = CompilerMain.execute("-je", file.getPath());
        Assert.assertEquals(1, messages.exitCode);
        Assert.assertEquals(1, messages.errorCount());
        String json = messages.toString();
        ObjectMapper mapper = new ObjectMapper();
        JsonNode jsonNode = mapper.readTree(json);
        Assert.assertNotNull(jsonNode);
        Assert.assertNotNull(jsonNode.get(0).get("snippet").asText());
    }

    @Test
    public void unusedTable() throws IOException, SQLException {
        String sql = """
                CREATE TABLE T(x INT);
                CREATE TABLE S(x INT);
                CREATE VIEW V AS SELECT * FROM s;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMain.execute("--alltables", "--dataflow", json.getPath(), "--noRust", file.getPath());
        ObjectMapper mapper = new ObjectMapper();
        JsonNode jsonNode = mapper.readTree(json);
        // table t is not used in the calcite plan, so the lineage is an empty "AND" node.
        // Locate table t:
        JsonNode t = null;
        for (Iterator<JsonNode> it = jsonNode.get("mir").elements(); it.hasNext(); ) {
            var el = it.next();
            if (el.get("operation").asText().equalsIgnoreCase("source_multiset") &&
                    el.get("table").asText().equalsIgnoreCase("t")) {
                t = el;
                break;
            }
        }

        Assert.assertNotNull(t);
        JsonNode node = t.get("calcite").get("and");
        Assert.assertTrue(node.isArray());
        Assert.assertTrue(node.isEmpty());
    }

    @Test
    public void issue3904() throws IOException, SQLException {
        String sql = """
                CREATE TABLE purchase (
                   customer_id INT,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                   amount BIGINT
                ) WITH (
                    'materialized' = 'true',
                    'append_only' = 'true'
                );

                CREATE TABLE returns (
                    customer_id INT,
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                    amount BIGINT
                ) WITH (
                    'materialized' = 'true'
                );

                CREATE TABLE customer (
                    customer_id INT,
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 DAY,
                    address VARCHAR
                ) WITH (
                    'materialized' = 'true'
                );

                -- Daily MAX purchase amount.
                CREATE MATERIALIZED VIEW daily_max AS
                SELECT
                    TIMESTAMP_TRUNC(ts, DAY) as d,
                    MAX(amount) AS max_amount
                FROM
                    purchase
                GROUP BY
                    TIMESTAMP_TRUNC(ts, DAY);

                -- Daily total purchase amount.
                CREATE MATERIALIZED VIEW daily_total AS
                SELECT
                    TIMESTAMP_TRUNC(ts, DAY) as d,
                    SUM(amount) AS total
                FROM
                    purchase
                GROUP BY
                    TIMESTAMP_TRUNC(ts, DAY);

                -- Like `daily_total`, but this view uses the 'emit_final' annotation to only
                -- produce the final value of the aggregate at the end of each day.
                CREATE MATERIALIZED VIEW daily_total_final
                WITH ('emit_final' = 'd')
                AS
                SELECT
                    TIMESTAMP_TRUNC(ts, DAY) as d,
                    SUM(amount) AS total
                FROM
                    purchase
                GROUP BY
                    TIMESTAMP_TRUNC(ts, DAY);

                -- Daily MAX purchase amount computed using tumbling windows.
                CREATE MATERIALIZED VIEW daily_max_tumbling AS
                SELECT
                    window_start,
                    MAX(amount)
                FROM TABLE(
                  TUMBLE(
                    "DATA" => TABLE purchase,
                    "TIMECOL" => DESCRIPTOR(ts),
                    "SIZE" => INTERVAL 1 DAY))
                GROUP BY
                    window_start;

                -- Daily MAX purchase amount computed as a rolling aggregate.
                CREATE MATERIALIZED VIEW daily_max_rolling AS
                SELECT
                    ts,
                    amount,
                    MAX(amount) OVER window_1_day
                FROM purchase
                WINDOW window_1_day AS (ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW);

                -- Use an OUTER JOIN to compute a daily transaction summary, including daily totals
                -- from `purchase` and `returns` tables.
                CREATE MATERIALIZED VIEW daily_totals AS
                WITH
                    purchase_totals AS (
                        SELECT
                            TIMESTAMP_TRUNC(purchase.ts, DAY) as purchase_date,
                            SUM(purchase.amount) as total_purchase_amount
                        FROM purchase
                        GROUP BY
                            TIMESTAMP_TRUNC(purchase.ts, DAY)
                    ),
                    return_totals AS (
                        SELECT
                            TIMESTAMP_TRUNC(returns.ts, DAY) as return_date,
                            SUM(returns.amount) as total_return_amount
                        FROM returns
                        GROUP BY
                            TIMESTAMP_TRUNC(returns.ts, DAY)
                    )
                SELECT
                    purchase_totals.purchase_date as d,
                    purchase_totals.total_purchase_amount,
                    return_totals.total_return_amount
                FROM
                    purchase_totals
                    FULL OUTER JOIN
                    return_totals
                ON
                    purchase_totals.purchase_date = return_totals.return_date;

                -- Use an ASOF JOIN to extract the customer’s address at the time of
                -- purchase from the `customer` table.
                CREATE MATERIALIZED VIEW purchase_with_address AS
                SELECT
                    purchase.ts,
                    purchase.customer_id,
                    customer.address
                FROM purchase
                LEFT ASOF JOIN customer MATCH_CONDITION(purchase.ts >= customer.ts)
                ON purchase.customer_id = customer.customer_id;

                -- Use LAG and LEAD operators to lookup previous and next purchase
                -- amounts for each record in the `purchase` table.
                CREATE MATERIALIZED VIEW purchase_with_prev_next AS
                SELECT
                    ts,
                    customer_id,
                    amount,
                    LAG(amount) OVER(PARTITION BY customer_id ORDER BY ts) as previous_amount,
                    LEAD(amount) OVER(PARTITION BY customer_id ORDER BY ts) as next_amount
                FROM
                    purchase;

                -- Temporal filter query that uses the current physical time (NOW())
                -- to compute transactions made in the last 7 days.
                CREATE MATERIALIZED VIEW recent_purchases AS
                SELECT * FROM purchase
                WHERE
                    ts >= NOW() - INTERVAL 7 DAYS;""";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute("-i",
                "--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, msg.exitCode);
        String jsonContents = Utilities.readFile(json.toPath());
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(jsonContents);
        Assert.assertNotNull(parsed);
    }

    @Test
    public void issue3926() throws IOException, SQLException {
        String sql = """
                CREATE TYPE my_struct AS (
                   i INT,
                   s VARCHAR
                );

                CREATE TABLE t (
                    i INT,
                    ti TINYINT,
                    si SMALLINT,
                    bi BIGINT,
                    r REAL,
                    d DOUBLE,
                    bin VARBINARY,
                    dt DATE,
                    t TIME,
                    ts TIMESTAMP,
                    a INT ARRAY,
                    m MAP<VARCHAR, VARCHAR>,
                    v VARIANT,
                    b BOOLEAN,
                    dc DECIMAL(7,2),
                    s VARCHAR,
                    ms MY_STRUCT
                ) with ('materialized' = 'true');

                CREATE FUNCTION bool2bool(i BOOLEAN) RETURNS BOOLEAN;
                CREATE FUNCTION nbool2nbool(i BOOLEAN NOT NULL) RETURNS BOOLEAN NOT NULL;

                CREATE FUNCTION i2i(i INT) RETURNS INT;
                CREATE FUNCTION ni2ni(i INT NOT NULL) RETURNS INT NOT NULL;

                CREATE FUNCTION ti2ti(i TINYINT) RETURNS TINYINT;
                CREATE FUNCTION nti2nti(i TINYINT NOT NULL) RETURNS TINYINT NOT NULL;

                CREATE FUNCTION si2si(i SMALLINT) RETURNS SMALLINT;
                CREATE FUNCTION nsi2nsi(i SMALLINT NOT NULL) RETURNS SMALLINT NOT NULL;

                CREATE FUNCTION bi2bi(i BIGINT) RETURNS BIGINT;
                CREATE FUNCTION nbi2nbi(i BIGINT NOT NULL) RETURNS BIGINT NOT NULL;

                CREATE FUNCTION r2r(i REAL) RETURNS REAL;
                CREATE FUNCTION nr2nr(i REAL NOT NULL) RETURNS REAL NOT NULL;

                CREATE FUNCTION d2d(i DOUBLE) RETURNS DOUBLE;
                CREATE FUNCTION nd2nd(i DOUBLE NOT NULL) RETURNS DOUBLE NOT NULL;

                CREATE FUNCTION bin2bin(i VARBINARY) RETURNS VARBINARY;
                CREATE FUNCTION nbin2nbin(i VARBINARY NOT NULL) RETURNS VARBINARY NOT NULL;

                CREATE FUNCTION date2date(i DATE) RETURNS DATE;
                CREATE FUNCTION ndate2ndate(i DATE NOT NULL) RETURNS DATE NOT NULL;

                CREATE FUNCTION ts2ts(i TIMESTAMP) RETURNS TIMESTAMP;
                CREATE FUNCTION nts2nts(i TIMESTAMP NOT NULL) RETURNS TIMESTAMP NOT NULL;

                CREATE FUNCTION t2t(i TIME) RETURNS TIME;
                CREATE FUNCTION nt2nt(i TIME NOT NULL) RETURNS TIME NOT NULL;

                CREATE FUNCTION arr2arr(i INT ARRAY) RETURNS INT ARRAY;
                CREATE FUNCTION narr2narr(i INT ARRAY NOT NULL) RETURNS INT ARRAY NOT NULL;

                CREATE FUNCTION map2map(i MAP<VARCHAR, VARCHAR>) RETURNS MAP<VARCHAR, VARCHAR>;
                CREATE FUNCTION nmap2nmap(i MAP<VARCHAR, VARCHAR> NOT NULL) RETURNS MAP<VARCHAR, VARCHAR> NOT NULL;

                CREATE FUNCTION var2var(i VARIANT) RETURNS VARIANT;
                CREATE FUNCTION nvar2nvar(i VARIANT NOT NULL) RETURNS VARIANT NOT NULL;

                CREATE FUNCTION dec2dec(i DECIMAL(7, 2)) RETURNS DECIMAL(7, 2);
                CREATE FUNCTION ndec2ndec(i DECIMAL(7, 2) NOT NULL) RETURNS DECIMAL(7, 2) NOT NULL;

                CREATE FUNCTION str2str(i VARCHAR) RETURNS VARCHAR;
                CREATE FUNCTION nstr2nstr(i VARCHAR NOT NULL) RETURNS VARCHAR NOT NULL;

                CREATE FUNCTION struct2struct(i my_struct) RETURNS my_struct;
                CREATE FUNCTION nstruct2nstruct(i my_struct NOT NULL) RETURNS my_struct NOT NULL;

                CREATE MATERIALIZED VIEW v AS
                SELECT
                    bool2bool(b),
                    nbool2nbool(COALESCE(b, FALSE)),
                    i2i(i),
                    ni2ni(COALESCE(i, 0)),
                    ti2ti(ti),
                    nti2nti(COALESCE(ti, 0)),
                    si2si(si),
                    nsi2nsi(COALESCE(si, 0)),
                    bi2bi(bi),
                    nbi2nbi(COALESCE(bi, 0)),
                    r2r(r),
                    nr2nr(COALESCE(r, 0.0)),
                    d2d(d),
                    nd2nd(COALESCE(d, 0.0)),
                    bin2bin(bin),
                    nbin2nbin(COALESCE(bin, x'')),
                    date2date(dt),
                    ndate2ndate(COALESCE(dt, DATE '2023-01-01')),
                    ts2ts(ts),
                    nts2nts(COALESCE(ts, TIMESTAMP '2023-01-01 00:00:00')),
                    t2t(t),
                    nt2nt(COALESCE(t, TIME '00:00:00')),
                    arr2arr(a),
                    narr2narr(a),
                    map2map(m),
                    nmap2nmap(m),
                    var2var(v),
                    nvar2nvar(COALESCE(v, VARIANTNULL())),
                    dec2dec(dc),
                    ndec2ndec(COALESCE(dc, 0)),
                    str2str(s),
                    nstr2nstr(COALESCE(s, ''))
                FROM
                    t;
                """;
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute("-i",
                "--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, msg.exitCode);
        String jsonContents = Utilities.readFile(json.toPath());
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(jsonContents);
        Assert.assertNotNull(parsed);
    }

    @Test
    public void keyValidationTests() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   c INT PRIMARY KEY
                );""",
                "PRIMARY KEY column 'c' has type INTEGER, which is nullable");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   c INT ARRAY NOT NULL PRIMARY KEY
                );""",
                "PRIMARY KEY column 'c' cannot have type INTEGER ARRAY");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   FOREIGN KEY (a, b) REFERENCES S(a)
                );""",
                "FOREIGN KEY section of table 't' contains 2 columns," +
                        " which does not match the size the REFERENCES, which is 1");
        this.shouldWarn("""
                        CREATE TABLE T (
                           FOREIGN KEY (a) REFERENCES UNKNOWN(a)
                        );""",
                "Table 'unknown', referred in " +
                        "FOREIGN KEY constraint of table 't', does not exist");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   FOREIGN KEY (a) REFERENCES S(a)
                );
                CREATE TABLE S (
                   nokey INT
                );""",
                "The PRIMARY KEY of table 's' does not match the FOREIGN KEY of 't'");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   FOREIGN KEY (a) REFERENCES S(a)
                );
                CREATE TABLE S (
                   key INT NOT NULL PRIMARY KEY
                );""",
                "Table 't' does not have a column named 'a'");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   a INT,
                   FOREIGN KEY (a) REFERENCES S(b)
                );
                CREATE TABLE S (
                   a INT NOT NULL PRIMARY KEY
                );""",
                "Table 's' does not have a column named 'b'");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   a INT,
                   FOREIGN KEY (a) REFERENCES S(b)
                );
                CREATE TABLE S (
                   a INT NOT NULL PRIMARY KEY,
                   b INT
                );""",
                "FOREIGN KEY column 't.a' refers to column 's.b' which is not a PRIMARY KEY");
        this.statementsFailingInCompilation("""
                CREATE TABLE T (
                   a INT,
                   FOREIGN KEY (a) REFERENCES S(a)
                );
                CREATE TABLE S (
                   a VARCHAR NOT NULL PRIMARY KEY
                );""",
                "FOREIGN KEY column 't.a' has type INT which does " +
                        "not match the type VARCHAR of the referenced column 's.a'");
    }

    @Test
    public void issue4466() throws IOException, SQLException {
        File file = createInputScript("""
                CREATE TABLE tbl(arr1 INT ARRAY);
                CREATE MATERIALIZED VIEW v AS SELECT
                ARRAY_EXISTS(arr1, x -> x > 0)  AS arr
                FROM tbl;""");
        File json = this.createTempJsonFile();
        CompilerMain.execute("--plan", json.getPath(), "--noRust", file.getPath());
        String jsonContents = Utilities.readFile(json.toPath());
        Assert.assertNotNull(jsonContents);
    }

    @Test
    public void testSkipUnused() throws IOException, SQLException {
        String sql = """
                CREATE TABLE transaction(
                    trans_date_trans_time TIMESTAMP NOT NULL,
                    cc_num BIGINT,
                    merchant STRING,
                    category STRING,
                    amt DECIMAL(38, 2),
                    trans_num STRING,
                    unix_time BIGINT,
                    merch_lat DOUBLE,
                    merch_long DOUBLE,
                    is_fraud BIGINT
                ) WITH (
                  'materialized' = 'true',
                  'connectors' = '[{
                    "name": "zero",
                    "transport": {
                      "name": "delta_table_input",
                      "config": {
                        "uri": "s3://feldera-fraud-detection-data/transaction_train",
                        "mode": "follow",
                        "aws_skip_signature": "true",
                        "timestamp_column": "trans_date_trans_time",
                        "aws_region": "us-east-1",
                        "skip_unused_columns": true,
                        "version": 0
                      }
                    }
                  }
                ]');

                create view v as select trans_date_trans_time, cc_num, amt, is_fraud from transaction;""";
        File json = this.createTempJsonFile();
        File file = createInputScript(sql);
        var messages = CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, messages.exitCode);
        String jsonContents1 = Utilities.readFile(json.toPath());
        Assert.assertNotNull(jsonContents1);
        Utilities.deleteFile(json, true);

        sql = Arrays.stream(sql.split("\n"))
                .map(s -> s.contains("skip_unused_columns") ? "" : s)
                .collect(Collectors.joining("\n"));
        file = createInputScript(sql);
        messages = CompilerMain.execute("--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, messages.exitCode);
        var jsonContents2 = Utilities.readFile(json.toPath());
        Utilities.deleteFile(json, false);
        Assert.assertNotNull(jsonContents2);
        Assert.assertNotEquals(jsonContents1, jsonContents2);
    }

    @Test
    public void testAnonymize() throws IOException, SQLException {
        File input = createInputScript("""
                CREATE TYPE TYP AS ("Z" INT);
                CREATE FUNCTION jsonstring_as_typ(l VARCHAR) RETURNS TYP;
                CREATE TABLE T(x INT, y INT LATENESS 0, "Z" TYP ARRAY, W STRING) WITH ('connectors' = '[]');
                CREATE VIEW V WITH ('emit_final' = 'y', 'connectors' = '[]') AS
                SELECT jsonstring_as_typ(W), y, SUM(T.x) as sum, COUNT(T."Z"[1]) FROM T GROUP BY T.y, W;""");
        File out = File.createTempFile("out", ".sql", new File("."));
        out.deleteOnExit();
        // Original program is valid
        CompilerMessages execute = CompilerMain.execute("--noRust", "-i", input.getPath());
        Assert.assertEquals(0, execute.exitCode);
        // Anonymize
        execute = CompilerMain.execute("--anonymize", "-o", out.getPath(), input.getPath());
        Assert.assertEquals(0, execute.exitCode);
        String result = Utilities.readFile(out.getAbsolutePath());
        Assert.assertEquals("""
                CREATE TYPE ID_0 AS (ID_1 INTEGER);
                CREATE FUNCTION jsonstring_as_ID_0 (ID_3 VARCHAR) RETURNS ID_0;
                CREATE TABLE ID_4 (ID_5 INTEGER, ID_6 INTEGER LATENESS 0, ID_1 ID_0 ARRAY, ID_7 string);
                CREATE VIEW ID_8 WITH ('emit_final' = 'ID_6') AS
                SELECT jsonstring_as_ID_0(ID_7), ID_6, SUM(ID_4.ID_5) AS ID_9, COUNT(ID_4.ID_1[1])
                FROM ID_4
                GROUP BY ID_4.ID_6, ID_7;""", result);
        // Anonymized program is valid
        execute = CompilerMain.execute("--noRust", "-i", out.getPath());
        Assert.assertEquals(0, execute.exitCode);
        Utilities.deleteFile(input, false);
    }

    // Helpers for SqlCommentParser unit tests
    static void assertComment(SqlComment c, SqlComment.Kind kind, String text, int line, int col) {
        Assert.assertEquals(kind, c.kind);
        Assert.assertEquals(text, c.text);
        Assert.assertEquals(line, c.pos.getLineNum());
        Assert.assertEquals(col, c.pos.getColumnNum());
    }

    @Test
    public void predefinedNameColumnTest() {
        // A column can carry the name of a predefined function.  A reference to a
        // function that SQL calls without parentheses (e.g. current_date) is parsed as
        // a function call, so such a column has to be qualified or quoted.
        // In contrast, 'now' always needs parentheses, so `now` is parsed as a column.
        this.assertCompilesWithoutError("""
                CREATE TABLE T(user INT, current_date INT, now INT);
                CREATE VIEW V AS SELECT t.user AS a, "user" AS b,
                    t.current_date AS c, "current_date" AS d, now AS e
                FROM T AS t;""");
    }

    /** Verify that {@code sql} is accepted by the SQL compiler without errors. */
    private void assertCompilesWithoutError(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        getCircuit(compiler);
        Assert.assertEquals(0, compiler.messages.exitCode);
    }

    @Test
    public void testCommentParserLineDash() {
        List<SqlComment> cs = SqlCommentParser.parse("-- hello\n");
        Assert.assertEquals(1, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.LINE_DASH, "-- hello\n", 1, 1);
    }

    @Test
    public void testCommentParserLineSlash() {
        // "CREATE VIEW V AS SELECT 1; " is 27 chars, so "//" is at col 28.
        String sql = "CREATE VIEW V AS SELECT 1; // end\n";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(1, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.LINE_SLASH, "// end\n", 1, 28);
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserBlock() {
        List<SqlComment> cs = SqlCommentParser.parse("/* hello */");
        Assert.assertEquals(1, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.BLOCK, "/* hello */", 1, 1);
    }

    @Test
    public void testCommentParserNoTrailingNewline() {
        // Single-line comment at EOF with no newline: text has no trailing newline.
        String sql = "CREATE VIEW V AS SELECT 1; -- end";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(1, cs.size());
        Assert.assertEquals("-- end", cs.get(0).text);
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserMultipleComments() {
        // Line 2: "CREATE VIEW V AS SELECT 1; " is 27 chars, so "--" is at col 28.
        String sql = "-- first\nCREATE VIEW V AS SELECT 1; -- second\n/* third */\n";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(3, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.LINE_DASH, "-- first\n", 1, 1);
        assertComment(cs.get(1), SqlComment.Kind.LINE_DASH, "-- second\n", 2, 28);
        assertComment(cs.get(2), SqlComment.Kind.BLOCK, "/* third */", 3, 1);
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserBlockMultiline() {
        // Block comment spanning two lines; position tracks correctly.
        String sql = "/* line 1\n   line 2 */";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(1, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.BLOCK, sql, 1, 1);
    }

    @Test
    public void testCommentParserInsideSingleQuote() {
        // Comment markers inside a single-quoted string are not comments.
        String sql = "CREATE VIEW V AS SELECT '-- not a comment /* also not */'";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(0, cs.size());
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserInsideDoubleQuote() {
        // Comment markers inside a double-quoted identifier are not comments.
        String sql =
                "CREATE TABLE t (\"-- not a comment\" INT);\n" +
                "CREATE VIEW V AS SELECT \"-- not a comment\" FROM t;";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(0, cs.size());
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserInsideBacktick() {
        // Comment markers inside a backtick-quoted identifier are not comments.
        List<SqlComment> cs = SqlCommentParser.parse("SELECT `-- not a comment` FROM t");
        Assert.assertEquals(0, cs.size());
    }

    @Test
    public void testCommentParserHintNotComment() {
        // Calcite query hints /*+ ... */ are not collected as comments:
        // they are already in the SqlNode tree and emitted by SqlPrettyPrinter.
        String sql =
                "CREATE TABLE t (x INT);\n" +
                "CREATE TABLE s (x INT);\n" +
                "CREATE VIEW V AS SELECT /*+ broadcast(t), shard(s) */ * FROM t JOIN s USING (x);";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(0, cs.size());
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserEscapedSingleQuote() {
        // '' is an escaped quote; the string continues past it, so -- is not a comment.
        String sql = "CREATE VIEW V AS SELECT 'it''s -- not a comment'";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(0, cs.size());
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserEscapedDoubleQuote() {
        // "" is an escaped double-quote inside a double-quoted identifier.
        String sql =
                "CREATE TABLE t (\"my\"\"-- not a comment\" INT);\n" +
                "CREATE VIEW V AS SELECT \"my\"\"-- not a comment\" FROM t;";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(0, cs.size());
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserEscapedBacktick() {
        // `` is an escaped backtick inside a backtick-quoted identifier.
        List<SqlComment> cs = SqlCommentParser.parse("SELECT `my``-- not a comment`");
        Assert.assertEquals(0, cs.size());
    }

    @Test
    public void testCommentParserStringWithNewline() {
        // A string literal containing a newline: the -- on line 2 is still inside the string.
        List<SqlComment> cs = SqlCommentParser.parse("SELECT 'line1\n-- not a comment\n'");
        Assert.assertEquals(0, cs.size());
    }

    @Test
    public void testCommentParserCommentAfterString() {
        // Real comment immediately following a closed string.
        // "CREATE VIEW V AS SELECT 'value' " is 32 chars, so "--" is at col 33.
        String sql = "CREATE VIEW V AS SELECT 'value' -- real comment\n";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(1, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.LINE_DASH, "-- real comment\n", 1, 33);
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testCommentParserInsideTableDef() {
        // Comments between columns of a CREATE TABLE, verifying line/col positions.
        String sql =
                "CREATE TABLE t (\n" +
                "    -- col a\n" +
                "    a INT,\n" +
                "    -- col b\n" +
                "    b VARCHAR\n" +
                ");\n";
        List<SqlComment> cs = SqlCommentParser.parse(sql);
        Assert.assertEquals(2, cs.size());
        assertComment(cs.get(0), SqlComment.Kind.LINE_DASH, "-- col a\n", 2, 5);
        assertComment(cs.get(1), SqlComment.Kind.LINE_DASH, "-- col b\n", 4, 5);
        assertCompilesWithoutError(sql);
    }

    @Test
    public void testFormat() throws IOException, SQLException {
        File input = createInputScript("""
                -- Custom type for JSON payloads
                CREATE TYPE TYP AS ("Z" INT);
                CREATE FUNCTION jsonstring_as_typ(l VARCHAR) RETURNS TYP;
                -- Main fact table
                CREATE TABLE T(
                    -- primary key
                    x INT,
                    y INT LATENESS 0,
                    "Z" TYP ARRAY,
                    W STRING
                ) WITH ('connectors' = '[{"name": "kafka", "url": "localhost"}]');
                CREATE TABLE orders(id INT NOT NULL, product VARCHAR, amount BIGINT, customer_x INT);
                /* Aggregation view */
                CREATE VIEW V WITH ('emit_final' = 'y', 'connectors' = '[]') AS
                SELECT jsonstring_as_typ(W), y, SUM(T.x) as sum, COUNT(T."Z"[1]) FROM T GROUP BY T.y, W;
                CREATE VIEW v2 WITH ('connectors' = '[{"name": "http", "url": "localhost:8080"}]') AS
                SELECT t.y, o.product, SUM(o.amount) AS total,
                       CASE WHEN SUM(o.amount) > 100 THEN 'high' ELSE 'low' END AS tier
                FROM t JOIN orders AS o ON t.x = o.customer_x
                WHERE o.amount > (SELECT AVG(amount) FROM orders)
                GROUP BY t.y, o.product
                HAVING COUNT(*) > 2;""");
        File out = File.createTempFile("out", ".sql", new File("."));
        out.deleteOnExit();
        CompilerMessages execute = CompilerMain.execute("--format", "-o", out.getPath(), input.getPath());
        Assert.assertEquals(0, execute.exitCode);
        String result = Utilities.readFile(out.getAbsolutePath());
        Assert.assertEquals("""
                -- Custom type for JSON payloads
                CREATE TYPE typ AS ("Z" INTEGER);
                CREATE FUNCTION jsonstring_as_typ (l VARCHAR) RETURNS typ;
                -- Main fact table
                CREATE TABLE t (
                    -- primary key
                    x INTEGER,
                    y INTEGER LATENESS 0,
                    "Z" typ ARRAY,
                    w string
                ) WITH (
                    'connectors' = '[{
                        "name" : "kafka",
                        "url" : "localhost"
                    }]'
                );
                CREATE TABLE orders (
                    id INTEGER NOT NULL,
                    product VARCHAR,
                    amount BIGINT,
                    customer_x INTEGER
                );
                /* Aggregation view */
                CREATE VIEW v WITH (
                    'emit_final' = 'y',
                    'connectors' = '[ ]'
                ) AS
                SELECT
                    jsonstring_as_typ(w),
                    y,
                    SUM(t.x) AS sum,
                    COUNT(t."Z"[1])
                FROM t
                GROUP BY t.y, w;
                CREATE VIEW v2 WITH (
                    'connectors' = '[{
                        "name" : "http",
                        "url" : "localhost:8080"
                    }]'
                ) AS
                SELECT
                    t.y,
                    o.product,
                    SUM(o.amount) AS total,
                    CASE WHEN SUM(o.amount) > 100 THEN 'high' ELSE 'low' END AS tier
                FROM t
                INNER JOIN orders AS o ON t.x = o.customer_x
                WHERE o.amount > (
                    SELECT
                        AVG(amount)
                    FROM orders
                )
                GROUP BY t.y, o.product
                HAVING COUNT(*) > 2;""", result);
        // Reformatted program is valid
        execute = CompilerMain.execute("--noRust", "-i", out.getPath());
        Assert.assertEquals(0, execute.exitCode);
        Utilities.deleteFile(input, false);
    }

    @Test
    public void testWarningsAreErrors() {
        this.statementsFailingInCompilation("""
            SET FELDERA_WARNINGS_ARE_ERRORS = ON;
            CREATE TABLE T(x INT, y INT); -- unused column produces a warning
            CREATE VIEW V AS SELECT x FROM T;""",
                "Unused column: Column 'y' of table 't' is unused");
    }

    @Test
    public void testQuotedSetOff() {
        // A quoted 'off' disables a feature exactly like the unquoted
        // keyword: the unused-column warning must stay a warning.
        var cc = this.getCC("""
            SET FELDERA_WARNINGS_ARE_ERRORS = 'off';
            CREATE TABLE T(x INT, y INT); -- unused column produces a warning
            CREATE VIEW V AS SELECT x FROM T;""");
        Assert.assertEquals(0, cc.compiler.messages.errorCount());
        Assert.assertEquals(1, cc.compiler.messages.warningCount());
    }

    @Test
    public void testSilenceWarning() {
        var cc = this.getCC("""
            SET FELDERA_IGNORE_WARNING_UNUSED_COLUMN = ON;
            CREATE TABLE T(x INT, y INT); -- unused column does NOT produce a warning
            CREATE VIEW V AS SELECT x FROM T;""");
        Assert.assertEquals(0, cc.compiler.messages.messages.size());
    }

    @Test
    public void testSetAfterOtherStatements() {
        // SET applies to the whole program: the warning emitted while validating
        // the table is an error even though the SET statement follows the table.
        this.statementsFailingInCompilation("""
            CREATE TABLE T(x DECIMAL);
            CREATE VIEW V AS SELECT x FROM T;
            SET FELDERA_WARNINGS_ARE_ERRORS = ON;""",
                "DECIMAL precision and scale unspecified");
    }

    @Test
    public void issue5896() throws IOException, SQLException {
        String sql = "CREATE VIEW v AS select cot(0)";
        File file = createInputScript(sql);
        File json = this.createTempJsonFile();
        CompilerMessages msg = CompilerMain.execute(
                "--dataflow", json.getPath(), "--noRust", file.getPath());
        Assert.assertEquals(0, msg.exitCode);
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        JsonNode parsed = mapper.readTree(json);
        Assert.assertNotNull(parsed);
    }
    
    /** LATENESS on a view inside a recursive component is rejected, both on the declared
     * recursive view and on a view of the component that needs no declaration. */
    @Test
    public void latenessOnRecursiveViewRejected() {
        String program = """
                CREATE TABLE t(x INT NOT NULL);
                DECLARE RECURSIVE VIEW a(x INT NOT NULL);
                CREATE LOCAL VIEW b AS SELECT x + 1 AS x FROM a WHERE x < 10;
                CREATE VIEW a AS SELECT x FROM t UNION SELECT x FROM b;
                """;
        this.statementsFailingInCompilation(program + "LATENESS a.x 2;",
                "LATENESS on views inside recursive components is not supported: view 'a'");
        this.statementsFailingInCompilation(program + "LATENESS b.x 2;",
                "LATENESS on views inside recursive components is not supported: view 'b'");
    }

    /** A VARIANT column defaulted from connector metadata takes the
     * SqlVariant that connectors deliver, with no conversion. */
    @Test
    public void variantColumnFromConnectorMetadata()
            throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE TABLE T(
                    V VARIANT DEFAULT CONNECTOR_METADATA()['headers'],
                    S VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['topic'] AS VARCHAR)
                );
                CREATE VIEW P AS SELECT * FROM T;""");
        CompilerMessages messages = CompilerMain.execute(
                "-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        String rust = Utilities.readFile(Paths.get(BaseSQLTests.TEST_FILE_PATH));
        Assert.assertTrue(rust.contains("Some(indexFVN_(&(*connector_metadata).clone(), "));
        BaseSQLTests.compileAndTestRust(false);
    }

    /** A DEFAULT expression applies the VARIANT functions to connector metadata. */
    @Test
    public void variantFunctionsOfConnectorMetadata()
            throws IOException, InterruptedException, SQLException {
        File file = createInputScript("""
                CREATE TABLE T(
                    TY VARCHAR DEFAULT TYPEOF(CONNECTOR_METADATA()['topic']),
                    J VARCHAR DEFAULT TO_JSON(CONNECTOR_METADATA()),
                    VN VARIANT DEFAULT VARIANTNULL(),
                    S VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['topic'] AS VARCHAR)
                );
                CREATE VIEW P AS SELECT * FROM T;""");
        CompilerMessages messages = CompilerMain.execute(
                "-o", BaseSQLTests.TEST_FILE_PATH, file.getPath());
        if (messages.errorCount() > 0)
            throw new RuntimeException(messages.toString());
        BaseSQLTests.compileAndTestRust(false);
    }
}
