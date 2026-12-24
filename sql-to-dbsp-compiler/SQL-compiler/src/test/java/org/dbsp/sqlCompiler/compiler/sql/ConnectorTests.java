package org.dbsp.sqlCompiler.compiler.sql;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.stream.Collectors;

/** Tests for validation of connector format and transport configs. */
public class ConnectorTests extends BaseSQLTests {
    /** Compiles SQL, asserts exit code 0, and verifies each message appears in compiler output. */
    private void runConnectorTest(String sql, String... expectedMessages) {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        Assert.assertEquals(0, compiler.messages.exitCode);
        for (String msg : expectedMessages)
            TestUtil.assertMessagesContain(compiler.messages, msg);
    }

    /** Compiles SQL and asserts that it produces neither errors nor warnings. */
    private void runCleanConnectorTest(String sql) {
        this.runCleanConnectorTest(this.chattyCompiler(), sql);
    }

    /** Like {@link #runCleanConnectorTest(String)}, using a caller-configured compiler. */
    private void runCleanConnectorTest(DBSPCompiler compiler, String sql) {
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        Assert.assertEquals(0, compiler.messages.exitCode);
        Assert.assertEquals(compiler.messages.toString(), 0, compiler.messages.warningCount());
    }

    /** Adds four spaces of indentation to every line of {@code body}. */
    private static String indent4(String body) {
        return body.lines()
                   .map(line -> "    " + line)
                   .collect(Collectors.joining("\n"));
    }

    /**
     * Compiles a table input connector with the given connector body (the JSON object
     * content after {@code "name": "c",}), asserts exit code 0, and verifies each
     * expected message appears in compiler output.
     *
     * <p>The generated SQL wraps the body as:
     * <pre>
     * CREATE TABLE T (x INT) WITH (    -- line 1
     *   'connectors' = '[{             -- line 2
     *     "name": "c",                 -- line 3
     *     {connectorBody}              -- lines 4+
     *   }]'
     * );
     * </pre>
     * For a typical {@code "format": {"name": "X", "config": {F}}} body, the first field
     * {@code F} is on line 7 with 8 spaces of indentation.
     */
    private void tableConnectorTest(String connectorBody, String... expectedMessages) {
        runConnectorTest(
                "CREATE TABLE T (x INT) WITH (\n" +
                "  'connectors' = '[{\n" +
                "    \"name\": \"c\",\n" +
                indent4(connectorBody) + "\n" +
                "  }]'\n" +
                ");",
                expectedMessages);
    }

    /** Like {@link #tableConnectorTest}, but asserts that the config draws no warning. */
    private void cleanTableConnectorTest(String connectorBody) {
        runCleanConnectorTest(
                "CREATE TABLE T (x INT) WITH (\n" +
                "  'connectors' = '[{\n" +
                "    \"name\": \"c\",\n" +
                indent4(connectorBody) + "\n" +
                "  }]'\n" +
                ");");
    }

    /**
     * Compiles a view output connector with the given connector body, asserts exit code 0,
     * and verifies each expected message appears in compiler output.
     *
     * <p>The generated SQL wraps the body as:
     * <pre>
     * CREATE TABLE T (x INT);          -- line 1
     * CREATE VIEW V WITH (             -- line 2
     *   'connectors' = '[{             -- line 3
     *     "name": "c",                 -- line 4
     *     {connectorBody}              -- lines 5+
     *   }]'
     * ) AS SELECT * FROM T;
     * </pre>
     * For a typical {@code "format": {"name": "X", "config": {F}}} body, the first field
     * {@code F} is on line 8 with 8 spaces of indentation.
     */
    private void viewConnectorTest(String connectorBody, String... expectedMessages) {
        runConnectorTest(
                "CREATE TABLE T (x INT);\n" +
                "CREATE VIEW V WITH (\n" +
                "  'connectors' = '[{\n" +
                "    \"name\": \"c\",\n" +
                indent4(connectorBody) + "\n" +
                "  }]'\n" +
                ") AS SELECT * FROM T;",
                expectedMessages);
    }

    /** Like {@link #viewConnectorTest}, but asserts that the config draws no warning. */
    private void cleanViewConnectorTest(String connectorBody) {
        runCleanConnectorTest(
                "CREATE TABLE T (x INT);\n" +
                "CREATE VIEW V WITH (\n" +
                "  'connectors' = '[{\n" +
                "    \"name\": \"c\",\n" +
                indent4(connectorBody) + "\n" +
                "  }]'\n" +
                ") AS SELECT * FROM T;");
    }

    // ---- Connector structure validation ----

    @Test
    public void formatNotObject() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "format": "csv"
                  }]'
                );""",
                "\"format\" must be a JSON object");
    }

    @Test
    public void formatMissingName() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "format": {}
                  }]'
                );""",
                "\"format\" must have a \"name\" field");
    }

    @Test
    public void formatNameNotString() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "format": {"name": 42}
                  }]'
                );""",
                "\"format.name\" must be a string");
    }

    @Test
    public void formatConfigNotObject() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "format": {"name": "csv", "config": "bad"}
                  }]'
                );""",
                "\"format.config\" must be a JSON object");
    }

    @Test
    public void transportNotObject() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": "kafka"
                  }]'
                );""",
                "\"transport\" must be a JSON object");
    }

    @Test
    public void transportMissingName() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {}
                  }]'
                );""",
                "\"transport\" must have a \"name\" field");
    }

    @Test
    public void transportNameNotString() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {"name": 42}
                  }]'
                );""",
                "\"transport.name\" must be a string");
    }

    @Test
    public void transportConfigNotObject() {
        runConnectorTest("""
                CREATE TABLE T (x INT) WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {"name": "file_input", "config": "bad"}
                  }]'
                );""",
                "\"transport.config\" must be a JSON object");
    }

    @Test
    public void issue4896() {
        // An unnamed connector should produce a warning.
        String sql = """
               CREATE TABLE T (COL1 INT) WITH (
                  'connectors' = '[{
                    "url": "localhost"
                  }]'
               );""";
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(true);
        TestUtil.assertMessagesContain(compiler.messages,
                "warning: Unnamed connector: Connector nr. 1 for table 't' does not have a name.\n" +
                "It is recommended to name all connectors using the \"name\" property; " +
                "names will be required in the future.");

        // A non-string connector name should be a compilation error.
        sql = """
               CREATE TABLE T (COL1 INT) WITH (
                  'connectors' = '[{
                    "name": [],
                    "url": "localhost"
                  }]'
               );""";
        this.statementsFailingInCompilation(sql, """
               Compilation error: Expected a string value for the connector "name" property
                   3|     "name": [],
                                  ^
                   4|     "url": "localhost"
               """);

        // Duplicate connector names on the same table should be a compilation error.
        sql = """
               CREATE TABLE T (COL1 INT) WITH (
                  'connectors' = '[{
                    "name": "Bob",
                    "url": "localhost"
                  }, {
                    "name": "Bob",
                    "url": "localhost:8080"
                  }]'
               );""";
        this.statementsFailingInCompilation(sql, """
               error: Compilation error: Two connectors for the same table 't' cannot have the same name: 'Bob'
                   6|     "name": "Bob",
                                  ^
                   7|     "url": "localhost:8080\"""");
    }

    @Test
    public void testPreprocessorValidation() {
        // Missing "name" field in preprocessor.
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                   "name": "0",
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   },
                   "preprocessor": [{
                      "config": {}
                   }]
                }]');""", """
                Compilation error: Preprocessor must have a field "name"
                    7|   "preprocessor": [{
                                          ^
                    8|      "config": {}""");
        // Missing "message_oriented" field.
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                   "name": "0",
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   },
                   "preprocessor": [{
                      "name": "Bob",
                      "config": {}
                   }]
                }]');""", """
                Compilation error: Preprocessor must have a field "message_oriented"
                    7|   "preprocessor": [{
                                          ^
                    8|      "name": "Bob",""");
        // Wrong type for "message_oriented".
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                   "name": "0",
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   },
                   "preprocessor": [{
                      "message_oriented": "streaming",
                      "name": "Bob",
                      "config": {}
                   }]
                }]');""", """
                Compilation error: Preprocessor field "message_oriented" must be a Boolean value
                    8|      "message_oriented": "streaming",
                                                ^
                    9|      "name": "Bob",""");
    }

    @Test
    public void testPostprocessorValidation() {
        // Missing "name" field in postprocessor.
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE VIEW V WITH ('connectors' = '[{
                   "name": "0",
                   "postprocessor": [{
                      "config": {}
                   }]
                }]') AS SELECT * FROM T;""", """
                Compilation error: Postprocessor must have a field "name"
                    4|   "postprocessor": [{
                                           ^
                    5|      "config": {}""");
    }

    @Test
    public void testSoftDeleteValidation() {
        // A table without a primary key accepts soft deletes.
        runConnectorTest("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                   "name": "0",
                   "soft_delete": true,
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   }
                }]');""");

        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT NOT NULL PRIMARY KEY, y INT) WITH ('connectors' = '[{
                   "name": "0",
                   "soft_delete": true,
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   }
                }]');""", """
                Compilation error: "soft_delete" property cannot be used for table 't', which has a primary key (x); soft deletes are only supported for tables without a primary key
                    3|   "soft_delete": true,
                                        ^""");

        // Soft deletes describe what a connector ingests, so they are meaningless on a view.
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE VIEW V WITH ('connectors' = '[{
                   "name": "0",
                   "soft_delete": true
                }]') AS SELECT * FROM T;""", """
                Compilation error: "soft_delete" property for view 'v' must be attached to a table: soft deletes apply to the records a connector ingests
                    4|   "soft_delete": true""");

        // `soft_delete: false` is the default and imposes no restriction.
        runConnectorTest("""
                CREATE TABLE T(x INT NOT NULL PRIMARY KEY) WITH ('connectors' = '[{
                   "name": "0",
                   "soft_delete": false,
                   "transport": {
                     "name": "datagen",
                     "config": {}
                   }
                }]');""");
    }

    // ---- CSV format config ----

    @Test
    public void csvValidConfig() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimiter": ";",
                    "headers": true,
                    "double_quote": false,
                    "flexible": false,
                    "trim": "fields"
                  }
                }""");
    }

    @Test
    public void csvNonAsciiDelimiter() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimiter": "α"
                  }
                }""",
                "field \"delimiter\" must be an ASCII character",
                "    7|        \"delimiter\": \"α\"\n" +
                "              ^");
    }

    @Test
    public void csvSameDelimiterAndQuote() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimiter": ";",
                    "quote": ";"
                  }
                }""",
                "fields \"delimiter\" and \"quote\" must be different characters",
                "    7|        \"delimiter\": \";\",\n" +
                "              ^");
    }

    @Test
    public void csvUnknownField() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimter": ";"
                  }
                }""",
                "warning: Invalid configuration: unknown field \"delimter\"\n" +
                "    7|        \"delimter\": \";\"\n" +
                "              ^");
    }

    @Test
    public void csvWrongTypeForBoolean() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "headers": "yes"
                  }
                }""",
                "Cannot deserialize value of type `boolean` from String \"yes\"",
                "    7|        \"headers\": \"yes\"\n" +
                "              ^");
    }

    @Test
    public void csvInvalidTrimValue() {
        tableConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "trim": "both"
                  }
                }""",
                "field \"trim\": invalid value \"both\"; valid values are: \"none\", \"headers\", \"fields\", \"all\"",
                "    7|        \"trim\": \"both\"\n" +
                "              ^");
    }

    // ---- CSV encoder (output) config ----

    @Test
    public void csvEncoderValidConfig() {
        viewConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimiter": ";",
                    "buffer_size_records": 500
                  }
                }""");
    }

    @Test
    public void csvEncoderUnknownField() {
        viewConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimter": ";"
                  }
                }""",
                "warning: Invalid configuration: unknown field \"delimter\"\n" +
                "    8|        \"delimter\": \";\"\n" +
                "              ^");
    }

    @Test
    public void csvEncoderNonAsciiDelimiter() {
        viewConnectorTest("""
                "format": {
                  "name": "csv",
                  "config": {
                    "delimiter": "α"
                  }
                }""",
                "field \"delimiter\" must be an ASCII character",
                "    8|        \"delimiter\": \"α\"\n" +
                "              ^");
    }

    // ---- JSON format config ----

    @Test
    public void jsonParserUnknownField() {
        tableConnectorTest("""
                "format": {
                  "name": "json",
                  "config": {
                    "update_format": "raw",
                    "streem": true
                  }
                }""",
                "warning: Invalid configuration: unknown field \"streem\"\n" +
                "    8|        \"streem\": true\n" +
                "              ^");
    }

    @Test
    public void jsonParserInvalidUpdateFormat() {
        tableConnectorTest("""
                "format": {
                  "name": "json",
                  "config": {
                    "update_format": "upsert"
                  }
                }""",
                "field \"update_format\": invalid value \"upsert\"; valid values are:",
                "    7|        \"update_format\": \"upsert\"\n" +
                "              ^");
    }

    @Test
    public void jsonEncoderKeyFieldsWithoutDebezium() {
        viewConnectorTest("""
                "format": {
                  "name": "json",
                  "config": {
                    "update_format": "raw",
                    "key_fields": ["x"]
                  }
                }""",
                "\"key_fields\" is only valid with \"update_format\": \"debezium\"");
    }

    @Test
    public void jsonEncoderTombstonesWithoutDebezium() {
        viewConnectorTest("""
                "format": {
                  "name": "json",
                  "config": {
                    "update_format": "insert_delete",
                    "tombstones_on_delete": false
                  }
                }""",
                "\"tombstones_on_delete\" is only valid with \"update_format\": \"debezium\"");
    }

    @Test
    public void jsonEncoderTombstonesWithoutIndex() {
        viewConnectorTest("""
                "format": {
                  "name": "json",
                  "config": {
                    "update_format": "debezium",
                    "tombstones_on_delete": false
                  }
                }""",
                "\"tombstones_on_delete\" is only valid with \"index\"");
    }

    @Test
    public void jsonEncoderTombstonesWithIndex() {
        runCleanConnectorTest("""
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "index": "ix",
                    "transport": {
                      "name": "kafka_output",
                      "config": { "topic": "my-topic" }
                    },
                    "format": {
                      "name": "json",
                      "config": { "update_format": "debezium", "tombstones_on_delete": false }
                    }
                  }]'
                ) AS SELECT * FROM T;
                CREATE INDEX IX ON V(x);""");
    }

    // ---- Raw format config ----

    @Test
    public void rawParserInvalidMode() {
        tableConnectorTest("""
                "format": {
                  "name": "raw",
                  "config": {
                    "mode": "chunks"
                  }
                }""",
                "field \"mode\": invalid value \"chunks\"; valid values are: \"blob\", \"lines\"",
                "    7|        \"mode\": \"chunks\"\n" +
                "              ^");
    }

    // ---- Parquet format config ----

    @Test
    public void parquetParserUnknownField() {
        tableConnectorTest("""
                "format": {
                  "name": "parquet",
                  "config": {
                    "compress": true
                  }
                }""",
                "warning: Invalid configuration: unknown field \"compress\"\n" +
                "    7|        \"compress\": true\n" +
                "              ^");
    }

    @Test
    public void parquetEncoderUnknownField() {
        viewConnectorTest("""
                "format": {
                  "name": "parquet",
                  "config": {
                    "compress": true
                  }
                }""",
                "warning: Invalid configuration: unknown field \"compress\"\n" +
                "    8|        \"compress\": true\n" +
                "              ^");
    }

    // ---- Avro format config ----

    @Test
    public void avroParserUnknownField() {
        tableConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "update_format": "debezium",
                    "compress": true
                  }
                }""",
                "warning: Invalid configuration: unknown field \"compress\"");
    }

    @Test
    public void avroParserSchemaAndRegistryMutuallyExclusive() {
        tableConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "schema": "{}",
                    "registry_urls": ["http://localhost:8081"]
                  }
                }""",
                "\"schema\" and \"registry_urls\" are mutually exclusive");
    }

    @Test
    public void avroEncoderCdcFieldRequiresRaw() {
        viewConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "update_format": "debezium",
                    "cdc_field": "op"
                  }
                }""",
                "\"cdc_field\" is only valid with \"update_format\": \"raw\"");
    }

    // ---- Delta Table transport config ----

    @Test
    public void deltaReaderMissingMode() {
        tableConnectorTest("""
                "transport": {
                  "name": "delta_table_input",
                  "config": {
                    "uri": "s3://bucket/table"
                  }
                }""",
                "required field \"mode\" is missing");
    }

    @Test
    public void deltaReaderVersionAndDatetimeExclusive() {
        tableConnectorTest("""
                "transport": {
                  "name": "delta_table_input",
                  "config": {
                    "uri": "s3://bucket/table",
                    "mode": "snapshot",
                    "version": 5,
                    "datetime": "2024-01-01T00:00:00Z"
                  }
                }""",
                "\"version\" and \"datetime\" are mutually exclusive");
    }

    @Test
    public void deltaReaderCdcFieldsOutsideCdcMode() {
        tableConnectorTest("""
                "transport": {
                  "name": "delta_table_input",
                  "config": {
                    "uri": "s3://bucket/table",
                    "mode": "snapshot",
                    "cdc_delete_filter": "col IS NULL"
                  }
                }""",
                "\"cdc_delete_filter\" is only valid with \"mode\": \"cdc\"");
    }

    private static final String SHARED_TABLE = "delta-sharing://share.schema.table";
    private static final String SHARING_ENDPOINT =
            "\"delta_sharing_endpoint\": \"https://sharing.example.com/api\"";
    private static final String SHARING_TOKEN = "\"delta_sharing_bearer_token\": \"token\"";
    private static final String SHARING_TOKEN_FILE = "\"delta_sharing_token_file\": \"/run/token\"";
    private static final String SHARING_TOKEN_ENDPOINT =
            "\"delta_sharing_token_endpoint\": \"https://auth.example.com/token\"";
    private static final String SHARING_CLIENT_ID = "\"delta_sharing_client_id\": \"client-1\"";
    private static final String SHARING_CLIENT_CERTIFICATE =
            "\"delta_sharing_client_pem\": \"CERTIFICATE\", \"delta_sharing_client_key\": \"KEY\"";

    /** A Delta input connector for the table {@code uri} with the JSON properties in {@code extra}. */
    private static String deltaReader(String uri, String... extra) {
        StringBuilder properties = new StringBuilder();
        for (String property : extra)
            properties.append(",\n    ").append(property);
        return """
                "transport": {
                  "name": "delta_table_input",
                  "config": {
                    "uri": "%s",
                    "mode": "snapshot"%s
                  }
                }""".formatted(uri, properties);
    }

    @Test
    public void deltaSharingReaderAuthenticationMethods() {
        for (String method : new String[]{SHARING_TOKEN, SHARING_TOKEN_FILE,
                SHARING_TOKEN_ENDPOINT + ", " + SHARING_CLIENT_ID + ", " + SHARING_CLIENT_CERTIFICATE}) {
            cleanTableConnectorTest(deltaReader(SHARED_TABLE, SHARING_ENDPOINT, method));
        }
        tableConnectorTest(deltaReader(SHARED_TABLE, SHARING_ENDPOINT),
                "table URI requires one of \"delta_sharing_bearer_token\"");
        tableConnectorTest(
                deltaReader(SHARED_TABLE, SHARING_ENDPOINT, SHARING_TOKEN, SHARING_TOKEN_FILE),
                "set only one of \"delta_sharing_bearer_token\"");
    }

    @Test
    public void deltaSharingReaderIncompleteClientCertificate() {
        tableConnectorTest(
                deltaReader(SHARED_TABLE, SHARING_ENDPOINT, SHARING_TOKEN_ENDPOINT, SHARING_CLIENT_ID),
                "\"delta_sharing_token_endpoint\" requires \"delta_sharing_client_pem\"",
                "\"delta_sharing_token_endpoint\" requires \"delta_sharing_client_key\"");
        tableConnectorTest(
                deltaReader(SHARED_TABLE, SHARING_ENDPOINT, SHARING_TOKEN, SHARING_CLIENT_ID),
                "\"delta_sharing_client_id\" requires \"delta_sharing_token_endpoint\"");
    }

    @Test
    public void deltaSharingReaderUriAndEndpoint() {
        tableConnectorTest(deltaReader("s3://bucket/table", SHARING_ENDPOINT, SHARING_TOKEN),
                "\"delta_sharing_endpoint\" is only valid when \"uri\" has the form",
                "\"delta_sharing_bearer_token\" is only valid when \"uri\" has the form");
        tableConnectorTest(
                deltaReader("delta-sharing://share.table", SHARING_ENDPOINT, SHARING_TOKEN),
                "invalid Delta Sharing table URI: "
                + "expected \"delta-sharing://<share>.<schema>.<table>\"");
        // Only the share can contain periods.
        cleanTableConnectorTest(
                deltaReader("delta-sharing://a.share.schema.table", SHARING_ENDPOINT, SHARING_TOKEN));
        tableConnectorTest(deltaReader(SHARED_TABLE, SHARING_TOKEN),
                "table URI requires \"delta_sharing_endpoint\"");
        tableConnectorTest(
                deltaReader(SHARED_TABLE,
                        "\"delta_sharing_endpoint\": \"http://sharing.example.com/api\"",
                        SHARING_TOKEN),
                "\"delta_sharing_endpoint\" must be an \"https://\" URL");
    }

    /** The compiler does not check a value that comes from a secret reference. */
    @Test
    public void deltaSharingReaderSecretReferences() {
        String reference = "${secret:kubernetes:sharing/%s}";
        cleanTableConnectorTest(deltaReader(reference.formatted("uri"),
                "\"delta_sharing_endpoint\": \"" + reference.formatted("endpoint") + "\"",
                "\"delta_sharing_bearer_token\": \"" + reference.formatted("token") + "\""));
    }

    @Test
    public void deltaWriterInvalidLogRetention() {
        viewConnectorTest("""
                "transport": {
                  "name": "delta_table_output",
                  "config": {
                    "uri": "s3://bucket/table",
                    "log_retention_duration": "30 days"
                  }
                }""",
                "invalid \"log_retention_duration\" value \"30 days\": "
                + "expected format \"interval <N> <unit>\"");
    }

    @Test
    public void icebergWriterMissingTableName() {
        viewConnectorTest("""
                "transport": {
                  "name": "iceberg_output",
                  "config": {
                    "catalog_type": "rest",
                    "rest.uri": "http://localhost:8181"
                  }
                }""",
                "required field \"table_name\" is missing");
    }

    @Test
    public void icebergWriterTableNameWithoutNamespace() {
        viewConnectorTest("""
                "transport": {
                  "name": "iceberg_output",
                  "config": {
                    "catalog_type": "rest",
                    "rest.uri": "http://localhost:8181",
                    "table_name": "orders"
                  }
                }""",
                "\"table_name\" must have the format \"namespace.table\"");
    }

    @Test
    public void icebergWriterZeroThreads() {
        viewConnectorTest("""
                "transport": {
                  "name": "iceberg_output",
                  "config": {
                    "catalog_type": "rest",
                    "rest.uri": "http://localhost:8181",
                    "table_name": "db.orders",
                    "threads": 0
                  }
                }""",
                "\"threads\" must be greater than 0");
    }

    @Test
    public void icebergWriterPropertyOfAnotherCatalog() {
        viewConnectorTest("""
                "transport": {
                  "name": "iceberg_output",
                  "config": {
                    "catalog_type": "rest",
                    "rest.uri": "http://localhost:8181",
                    "table_name": "db.orders",
                    "glue.region": "us-east-1"
                  }
                }""",
                "\"glue.region\" is only valid when \"catalog_type\": \"glue\"");
    }

    @Test
    public void icebergWriterHasNoTruncateMode() {
        viewConnectorTest("""
                "transport": {
                  "name": "iceberg_output",
                  "config": {
                    "catalog_type": "rest",
                    "rest.uri": "http://localhost:8181",
                    "table_name": "db.orders",
                    "mode": "truncate"
                  }
                }""",
                "truncate");
    }

    @Test
    public void deltaWriterZeroThreads() {
        viewConnectorTest("""
                "transport": {
                  "name": "delta_table_output",
                  "config": {
                    "uri": "s3://bucket/table",
                    "threads": 0
                  }
                }""",
                "\"threads\" must be greater than 0");
    }

    @Test
    public void deltaWriterSharedTable() {
        viewConnectorTest("""
                "transport": {
                  "name": "delta_table_output",
                  "config": {
                    "uri": "delta-sharing://share.schema.table"
                  }
                }""",
                "a \"delta-sharing://\" table is read-only");
    }

    @Test
    public void sendSnapshotRequiresMaterializedView() {
        String sql = """
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "send_snapshot": true,
                    "transport": {
                      "name": "delta_table_output",
                      "config": { "uri": "s3://bucket/table", "mode": "truncate" }
                    }
                  }]'
                ) AS SELECT * FROM T;""";
        this.statementsFailingInCompilation(sql,
                "\"send_snapshot\" property for view 'v' requires a materialized view");
    }

    @Test
    public void connectorOnLocalView() {
        String sql = """
                CREATE TABLE T (x INT);
                CREATE LOCAL VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {
                      "name": "delta_table_output",
                      "config": { "uri": "s3://bucket/table", "mode": "truncate" }
                    }
                  }]'
                ) AS SELECT * FROM T;
                CREATE VIEW W AS SELECT * FROM V;""";
        this.statementsFailingInCompilation(sql,
                "error: Connector on LOCAL VIEW: LOCAL VIEW (view 'v') is not an output of the " +
                "pipeline, so it cannot have connectors.");
    }

    @Test
    public void emptyConnectorListOnLocalView() {
        runCleanConnectorTest("""
                CREATE TABLE T (x INT);
                CREATE LOCAL VIEW V WITH ('connectors' = '[]') AS SELECT * FROM T;
                CREATE VIEW W AS SELECT * FROM V;""");
    }

    @Test
    public void connectorOnViewWithCte() {
        // CteToLocalViews rewrites each CTE into a LOCAL VIEW; the connectors stay on the outer view
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.options.languageOptions.cteViews = true;
        runCleanConnectorTest(compiler, """
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {
                      "name": "delta_table_output",
                      "config": { "uri": "s3://bucket/table", "mode": "truncate" }
                    }
                  }]'
                ) AS WITH cte AS (SELECT * FROM T) SELECT * FROM cte;""");
    }

    @Test
    public void sendSnapshotThroughIndexRequiresMaterializedView() {
        // The index of a non-materialized view stores no data, so it cannot serve a snapshot
        String sql = """
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "index": "ix",
                    "send_snapshot": true,
                    "transport": {
                      "name": "delta_table_output",
                      "config": { "uri": "s3://bucket/table", "mode": "truncate" }
                    }
                  }]'
                ) AS SELECT * FROM T;
                CREATE INDEX IX ON V(x);""";
        this.statementsFailingInCompilation(sql,
                "\"send_snapshot\" property for view 'v' requires a materialized view");
    }

    @Test
    public void sendSnapshotThroughIndexOfMaterializedView() {
        runCleanConnectorTest("""
                CREATE TABLE T (x INT);
                CREATE MATERIALIZED VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "index": "ix",
                    "send_snapshot": true,
                    "transport": {
                      "name": "delta_table_output",
                      "config": { "uri": "s3://bucket/table", "mode": "truncate" }
                    }
                  }]'
                ) AS SELECT * FROM T;
                CREATE INDEX IX ON V(x);""");
    }

    // ---- HTTP transport config ----

    @Test
    public void httpOutputUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "http_output",
                  "config": {
                    "backpressure": true,
                    "bufffer_size": 100
                  }
                }""",
                "warning: Invalid configuration: unknown field \"bufffer_size\"\n" +
                "    9|        \"bufffer_size\": 100\n" +
                "              ^");
    }

    // ---- S3 transport config ----

    @Test
    public void s3InputMissingRegion() {
        tableConnectorTest("""
                "transport": {
                  "name": "s3_input",
                  "config": {
                    "bucket_name": "my-bucket"
                  }
                }""",
                "required field \"region\" is missing or empty");
    }

    @Test
    public void s3InputMissingBucketName() {
        tableConnectorTest("""
                "transport": {
                  "name": "s3_input",
                  "config": {
                    "region": "us-east-1"
                  }
                }""",
                "required field \"bucket_name\" is missing or empty");
    }

    @Test
    public void s3InputUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "s3_input",
                  "config": {
                    "region": "us-east-1",
                    "bucket_name": "my-bucket",
                    "acl": "public-read"
                  }
                }""",
                "unknown field \"acl\"");
    }

    @Test
    public void s3InputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "s3_input",
                  "config": {
                    "region": "us-east-1",
                    "bucket_name": "my-bucket",
                    "prefix": "data/",
                    "max_retries": 3
                  }
                }""");
    }

    // ---- Postgres transport config ----

    @Test
    public void postgresReaderUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "query": "SELECT * FROM t",
                    "batch_size": 1000
                  }
                }""",
                "unknown field \"batch_size\"");
    }

    @Test
    public void postgresCdcReaderUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch_size": 1000
                  }
                }""",
                "unknown field \"batch_size\"");
    }

    @Test
    public void postgresCdcReaderRunSourceMigrations() {
        for (String option : new String[]{"", ", \"run_source_migrations\": true",
                ", \"run_source_migrations\": false"}) {
            cleanTableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders"%s
                  }
                }""".formatted(option));
        }
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "run_source_migrations": "no"
                  }
                }""",
                "Cannot deserialize value of type `java.lang.Boolean` from String \"no\"");
    }

    @Test
    public void postgresCdcReaderValidBatchAndMemoryBackpressure() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_fill_ms": 5000,
                      "memory_budget_ratio": 0.3,
                      "max_bytes": 4194304
                    },
                    "memory_backpressure": {
                      "activate_threshold": 0.9,
                      "resume_threshold": 0.6
                    }
                  }
                }""");
    }

    @Test
    public void postgresCdcReaderRejectsZeroBatchMemoryBudgetRatio() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "memory_budget_ratio": 0.0
                    }
                  }
                }""",
                "\"batch.memory_budget_ratio\" must be in the (0.0, 1.0] interval");
    }

    @Test
    public void postgresCdcReaderRejectsOutOfRangeBatchMemoryBudgetRatio() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "memory_budget_ratio": 1.5
                    }
                  }
                }""",
                "\"batch.memory_budget_ratio\" must be in the (0.0, 1.0] interval, got 1.5");
    }

    @Test
    public void postgresCdcReaderRejectsZeroBatchMaxBytes() {
        // The deprecated spelling, a number of bytes, is still checked, and the
        // error names the key the user wrote.
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_bytes": 0
                    }
                  }
                }""",
                "\"batch.max_bytes\" is '0'; it must be greater than 0");
    }

    @Test
    public void postgresCdcReaderBatchMaxSize() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_size": "4Mi"
                    }
                  }
                }""");
    }

    @Test
    public void postgresCdcReaderRejectsZeroBatchMaxSize() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_size": "0"
                    }
                  }
                }""",
                "\"batch.max_size\" is '0'; it must be greater than 0, for example \"32Mi\"");
    }

    /** The runtime refuses null for a size that has a default but cannot be unset. */
    @Test
    public void requiredSizesRejectNull() {
        for (String key: new String[] { "max_size", "max_bytes" })
            tableConnectorTest("""
                    "transport": {
                      "name": "postgres_cdc_input",
                      "config": {
                        "uri": "postgres://localhost/db",
                        "publication": "my_pub",
                        "source_table": "public.orders",
                        "batch": {
                          "%s": null
                        }
                      }
                    }""".formatted(key),
                    "\"batch." + key + "\" cannot be null; remove it to use the default");
        for (String key: new String[] { "max_buffer_size", "max_buffer_size_bytes" }) {
            viewConnectorTest("""
                    "transport": {
                      "name": "postgres_output",
                      "config": {
                        "uri": "postgres://localhost/db",
                        "table": "t",
                        "%s": null
                      }
                    }""".formatted(key),
                    "\"" + key + "\" cannot be null; remove it to use the default");
            viewConnectorTest("""
                    "transport": {
                      "name": "dynamodb_output",
                      "config": {
                        "table": "my-table",
                        "region": "us-east-1",
                        "%s": null
                      }
                    }""".formatted(key),
                    "\"" + key + "\" cannot be null; remove it to use the default");
        }
    }

    @Test
    public void postgresCdcReaderRejectsMalformedBatchMaxSize() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_size": "4m"
                    }
                  }
                }""",
                "\"batch.max_size\": unknown unit 'm' in size '4m'");
    }

    /** Both spellings of the batch size reach one setting, so writing both is rejected. */
    @Test
    public void postgresCdcReaderRejectsBothBatchSizeSpellings() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "batch": {
                      "max_size": "4Mi",
                      "max_bytes": 4194304
                    }
                  }
                }""",
                "\"batch.max_bytes\" is another spelling of \"batch.max_size\"");
    }

    @Test
    public void postgresCdcReaderRejectsZeroActivateThreshold() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "memory_backpressure": {
                      "activate_threshold": 0.0
                    }
                  }
                }""",
                "\"memory_backpressure.activate_threshold\" must be in the (0.0, 1.0] interval");
    }

    @Test
    public void postgresCdcReaderRejectsResumeThresholdOfOne() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "memory_backpressure": {
                      "resume_threshold": 1.0
                    }
                  }
                }""",
                "\"memory_backpressure.resume_threshold\" must be in the [0.0, 1.0) interval");
    }

    @Test
    public void postgresCdcReaderRejectsResumeGteActivateThreshold() {
        tableConnectorTest("""
                "transport": {
                  "name": "postgres_cdc_input",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "publication": "my_pub",
                    "source_table": "public.orders",
                    "memory_backpressure": {
                      "activate_threshold": 0.5,
                      "resume_threshold": 0.5
                    }
                  }
                }""",
                "must be lower than");
    }

    @Test
    public void postgresWriterCdcMissingOpColumn() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "mode": "cdc",
                    "cdc_op_column": ""
                  }
                }""",
                "\"cdc_op_column\" cannot be empty in CDC mode");
    }

    @Test
    public void postgresWriterBufferSize() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "max_buffer_size": "512Ki"
                  }
                }""");
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "max_buffer_size": "0"
                  }
                }""",
                "\"max_buffer_size\" is '0'; it must be greater than 0, for example \"1Mi\"");
    }

    @Test
    public void postgresWriterCdcOnConflictDoNothing() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "mode": "cdc",
                    "on_conflict_do_nothing": true
                  }
                }""",
                "\"on_conflict_do_nothing\" is not supported in CDC mode");
    }

    @Test
    public void postgresWriterMaterializedCdcTsColumn() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "cdc_ts_column": "my_ts"
                  }
                }""",
                "\"cdc_ts_column\" must not be set in MATERIALIZED mode");
    }

    @Test
    public void postgresWriterExtraColumns() {
        String connector = """
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "mode": "%s",
                    "extra_columns": ["batch_label", %s]
                  }
                }""";
        viewConnectorTest(connector.formatted("materialized",
                "{\"name\": \"updated_at\", \"on_update\": \"default\"}"));
        viewConnectorTest(connector.formatted("materialized",
                "{\"name\": \"updated_at\", \"on_insert\": \"default\", \"on_update\": \"default\"}"));
        viewConnectorTest(connector.formatted("cdc", "\"loaded_by\""));
        viewConnectorTest(connector.formatted("materialized", "\"  \""),
                "column name cannot be empty or blank");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"\", \"on_update\": \"default\"}"),
                "column name cannot be empty or blank");
        viewConnectorTest(connector.formatted("materialized", "\"a\\u0000b\""),
                "column name cannot contain a NUL character");
        viewConnectorTest(connector.formatted("cdc",
                        "{\"name\": \"updated_at\", \"on_update\": \"default\"}"),
                "\"on_update\" is not supported in CDC mode");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"updated_at\", \"on_update\": \"write_time\"}"),
                "\"on_update\" must be \"default\"");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"updated_at\", \"on_update\": {\"default\": null}}"),
                "\"on_update\" must be \"default\"");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"updated_at\", \"on_insert\": \"write_time\", \"on_update\": \"default\"}"),
                "\"on_insert\" must be \"default\"");
        viewConnectorTest(connector.formatted("materialized", "{\"name\": \"t\"}"),
                "extra column 't' has no effect: set `on_update`");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"t\", \"on_insert\": \"default\"}"),
                "extra column 't' has no effect: set `on_update`");
        viewConnectorTest(connector.formatted("materialized", "{\"on_update\": \"default\"}"),
                "\"name\" must be a string");
        viewConnectorTest(connector.formatted("materialized",
                        "{\"name\": \"updated_at\", \"on_update\": \"default\", \"on_delete\": \"default\"}"),
                "Unknown field \"on_delete\"");
        viewConnectorTest(connector.formatted("materialized", "7"),
                "Expected a column name or an object");
    }

    @Test
    public void postgresWriterZeroThreads() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "threads": 0
                  }
                }""",
                "\"threads\" must be at least 1");
    }

    @Test
    public void postgresWriterUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "postgres_output",
                  "config": {
                    "uri": "postgres://localhost/db",
                    "table": "t",
                    "batch_size": 1000
                  }
                }""",
                "unknown field \"batch_size\"");
    }

    // ---- Kafka transport config ----

    @Test
    public void kafkaInputMissingTopic() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "bootstrap.servers": "localhost:9092"
                  }
                }""",
                "required field \"topic\" is missing or empty");
    }

    @Test
    public void kafkaInputLegacyTopics() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topics": ["my-topic"]
                  }
                }""");
    }

    @Test
    public void kafkaInputEmptyTopics() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topics": []
                  }
                }""",
                "required field \"topic\" is missing or empty");
    }

    @Test
    public void kafkaInputTopicAndTopics() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "topics": ["my-topic"]
                  }
                }""",
                "\"topic\" and the legacy \"topics\" are mutually exclusive");
    }

    @Test
    public void kafkaInputMultipleTopics() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topics": ["a", "b"]
                  }
                }""",
                "the legacy \"topics\" accepts exactly one topic, not 2");
    }

    @Test
    public void kafkaInputInvalidLogLevel() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "log_level": "verbose"
                  }
                }""",
                "field \"log_level\": invalid value \"verbose\"");
    }

    @Test
    public void kafkaOutputMissingTopic() {
        viewConnectorTest("""
                "transport": {
                  "name": "kafka_output",
                  "config": {
                    "bootstrap.servers": "localhost:9092"
                  }
                }""",
                "required field \"topic\" is missing or empty");
    }

    @Test
    public void kafkaOutputInvalidLogLevel() {
        viewConnectorTest("""
                "transport": {
                  "name": "kafka_output",
                  "config": {
                    "topic": "my-topic",
                    "log_level": "verbose"
                  }
                }""",
                "field \"log_level\": invalid value \"verbose\"");
    }

    // ---- Iceberg transport config ----

    @Test
    public void icebergReaderMissingMode() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "metadata_location": "s3://bucket/table/metadata/v1.json"
                  }
                }""",
                "required field \"mode\" is missing");
    }

    @Test
    public void icebergReaderSnapshotIdAndDatetimeExclusive() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "metadata_location": "s3://bucket/table/metadata/v1.json",
                    "snapshot_id": 42,
                    "datetime": "2024-01-01T00:00:00Z"
                  }
                }""",
                "\"snapshot_id\" and \"datetime\" are mutually exclusive");
    }

    @Test
    public void icebergReaderMissingLocation() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot"
                  }
                }""",
                "missing metadata location");
    }

    @Test
    public void icebergReaderMetadataLocationAndCatalogTypeExclusive() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "metadata_location": "s3://bucket/table/metadata/v1.json",
                    "catalog_type": "glue",
                    "table_name": "db.orders",
                    "glue.warehouse": "s3://warehouse/"
                  }
                }""",
                "\"metadata_location\" is not supported when \"catalog_type\" is set");
    }

    @Test
    public void icebergReaderMissingTableName() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "catalog_type": "glue",
                    "glue.warehouse": "s3://warehouse/"
                  }
                }""",
                "\"table_name\" must be specified when \"catalog_type\" is set");
    }

    @Test
    public void icebergReaderGlueMissingWarehouse() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "catalog_type": "glue",
                    "table_name": "db.orders"
                  }
                }""",
                "missing Iceberg warehouse location");
    }

    @Test
    public void icebergReaderGluePropWithoutGlueCatalog() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "metadata_location": "s3://bucket/table/metadata/v1.json",
                    "glue.warehouse": "s3://warehouse/"
                  }
                }""",
                "\"glue.warehouse\" is only valid when \"catalog_type\": \"glue\"");
    }

    @Test
    public void icebergReaderRestMissingUri() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "snapshot",
                    "catalog_type": "rest",
                    "table_name": "db.orders"
                  }
                }""",
                "missing Iceberg REST catalog URI");
    }

    @Test
    public void icebergReaderInvalidMode() {
        tableConnectorTest("""
                "transport": {
                  "name": "iceberg_input",
                  "config": {
                    "mode": "batch",
                    "metadata_location": "s3://bucket/table/metadata/v1.json"
                  }
                }""",
                "field \"mode\": invalid value \"batch\"");
    }

    // ---- File transport config ----

    @Test
    public void fileInputUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "file_input",
                  "config": {
                    "path": "/data/input.csv",
                    "encoding": "utf-8"
                  }
                }""",
                "unknown field \"encoding\"");
    }

    @Test
    public void fileInputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "file_input",
                  "config": {
                    "path": "/data/input.csv",
                    "follow": true
                  }
                }""");
    }

    @Test
    public void fileInputBufferSize() {
        tableConnectorTest("""
                "transport": {
                  "name": "file_input",
                  "config": {
                    "path": "/data/input.csv",
                    "buffer_size": "64Ki"
                  }
                }""");
        tableConnectorTest("""
                "transport": {
                  "name": "file_input",
                  "config": {
                    "path": "/data/input.csv",
                    "buffer_size_bytes": 65536
                  }
                }""");
    }

    @Test
    public void fileInputMalformedBufferSize() {
        tableConnectorTest("""
                "transport": {
                  "name": "file_input",
                  "config": {
                    "path": "/data/input.csv",
                    "buffer_size": "64KB "
                  }
                }""",
                "\"buffer_size\": unknown unit 'KB ' in size '64KB '");
    }

    @Test
    public void fileOutputUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "file_output",
                  "config": {
                    "path": "/data/output.csv",
                    "encoding": "utf-8"
                  }
                }""",
                "unknown field \"encoding\"");
    }

    // ---- URL transport config ----

    @Test
    public void urlInputUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "url_input",
                  "config": {
                    "path": "https://example.com/data.csv",
                    "retries": 3
                  }
                }""",
                "unknown field \"retries\"");
    }

    @Test
    public void urlInputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "url_input",
                  "config": {
                    "path": "https://example.com/data.csv",
                    "pause_timeout": 30
                  }
                }""");
    }

    // ---- Pub/Sub transport config ----

    @Test
    public void pubSubInputSnapshotAndTimestampExclusive() {
        tableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "snapshot": "my-snapshot",
                    "timestamp": "2024-08-17T16:39:57-08:00"
                  }
                }""",
                "\"snapshot\" and \"timestamp\" are mutually exclusive");
    }

    @Test
    public void pubSubInputUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "max_messages": 100
                  }
                }""",
                "unknown field \"max_messages\"");
    }

    @Test
    public void pubSubInputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "project_id": "my-project"
                  }
                }""");
    }

    // ---- DynamoDB transport config ----

    @Test
    public void dynamodbOutputValidConfig() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1"
                  }
                }""");
    }

    @Test
    public void dynamodbOutputBufferSize() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "max_buffer_size": "2Mi"
                  }
                }""");
        // The deprecated spelling counts bytes.
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "max_buffer_size_bytes": 2097152
                  }
                }""");
    }

    @Test
    public void dynamodbOutputRejectsZeroBufferSize() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "max_buffer_size": "0"
                  }
                }""",
                "\"max_buffer_size\" is '0'; it must be greater than 0, for example \"1Mi\"");
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "max_buffer_size_bytes": 0
                  }
                }""",
                "\"max_buffer_size_bytes\" is '0'; it must be greater than 0");
    }

    @Test
    public void dynamodbOutputTableTooShort() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "ab",
                    "region": "us-east-1"
                  }
                }""",
                "DynamoDB requires 3–255 characters");
    }

    @Test
    public void dynamodbOutputTableInvalidChars() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my/table",
                    "region": "us-east-1"
                  }
                }""",
                "contains invalid characters");
    }

    @Test
    public void dynamodbOutputMissingRegion() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table"
                  }
                }""",
                "\"region\" cannot be empty");
    }

    @Test
    public void dynamodbOutputBatchSizeExceedsLimit() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "write_mode": "batch",
                    "batch_size": 26
                  }
                }""",
                "\"batch_size\" must be between 1 and 25 for \"batch\" write mode");
    }

    @Test
    public void dynamodbOutputCredentialsMustBePaired() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "aws_access_key_id": "AKIA..."
                  }
                }""",
                "\"aws_access_key_id\" and \"aws_secret_access_key\" must be specified together");
    }

    @Test
    public void dynamodbOutputZeroThreads() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "threads": 0
                  }
                }""",
                "\"threads\" must be at least 1");
    }

    @Test
    public void dynamodbOutputUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "dynamodb_output",
                  "config": {
                    "table": "my-table",
                    "region": "us-east-1",
                    "consistant_reads": true
                  }
                }""",
                "unknown field \"consistant_reads\"");
    }

    // ---- Redis transport config ----

    @Test
    public void redisOutputUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "redis_output",
                  "config": {
                    "connection_string": "redis://localhost:6379/0",
                    "ttl_seconds": 3600
                  }
                }""",
                "unknown field \"ttl_seconds\"");
    }

    @Test
    public void redisOutputValidConfig() {
        viewConnectorTest("""
                "transport": {
                  "name": "redis_output",
                  "config": {
                    "connection_string": "redis://localhost:6379/0",
                    "key_separator": "|"
                  }
                }""");
    }

    /** The TLS options, which the Redis connector shares with Postgres, draw no warning. */
    @Test
    public void redisOutputTlsConfig() {
        cleanViewConnectorTest("""
                "transport": {
                  "name": "redis_output",
                  "config": {
                    "connection_string": "rediss://localhost:6380/0",
                    "ssl_ca_pem": "ca",
                    "ssl_ca_location": null,
                    "ssl_client_location": "/client.crt",
                    "ssl_client_pem": null,
                    "ssl_client_key_location": "/client.key",
                    "ssl_client_key": null,
                    "ssl_certificate_chain_location": "/chain.pem",
                    "verify_hostname": true
                  }
                }""");
    }

    // ---- Clock transport config ----

    @Test
    public void clockInputZeroResolution() {
        tableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution_usecs": 0
                  }
                }""",
                "\"clock_resolution_usecs\" is '0'; it must be greater than 0");
    }

    @Test
    public void clockInputUnknownField() {
        tableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution_usecs": 1000,
                    "tick_rate": 60
                  }
                }""",
                "unknown field \"tick_rate\"");
    }

    @Test
    public void clockInputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution_usecs": 1000,
                    "http_driven": true
                  }
                }""");
    }

    // ---- S2 transport config ----

    @Test
    public void s2InputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "s2_input",
                  "config": {
                    "basin": "events",
                    "stream": "orders",
                    "auth_token": "${env:S2_AUTH_TOKEN}",
                    "start_from": {"SeqNum": 42}
                  }
                }""");
    }

    @Test
    public void s2InputInvalidStartFrom() {
        tableConnectorTest("""
                "transport": {
                  "name": "s2_input",
                  "config": {
                    "basin": "events",
                    "stream": "orders",
                    "auth_token": "token",
                    "start_from": {"SeqNum": -1}
                  }
                }""",
                "\"start_from\" must be \"Beginning\", \"Tail\"");
    }

    @Test
    public void s2InputMissingStream() {
        tableConnectorTest("""
                "transport": {
                  "name": "s2_input",
                  "config": {
                    "basin": "events",
                    "auth_token": "token"
                  }
                }""",
                "required field \"stream\" is missing or empty");
    }

    @Test
    public void s2OutputValidConfig() {
        viewConnectorTest("""
                "transport": {
                  "name": "s2_output",
                  "config": {
                    "basin": "events",
                    "stream": "results",
                    "auth_token": "${env:S2_AUTH_TOKEN}"
                  }
                }""");
    }

    @Test
    public void s2OutputUnknownField() {
        viewConnectorTest("""
                "transport": {
                  "name": "s2_output",
                  "config": {
                    "basin": "events",
                    "stream": "results",
                    "auth_token": "token",
                    "batch_size": 100
                  }
                }""",
                "unknown field \"batch_size\"");
    }

    // ---- NATS transport config ----

    @Test
    public void natsInputValidConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""");
    }

    @Test
    public void natsInputValidConfigByStartSequence() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "connection_timeout_secs": 30
                    },
                    "stream_name": "orders",
                    "inactivity_timeout_secs": 120,
                    "consumer_config": {
                      "deliver_policy": {"ByStartSequence": {"start_sequence": 42}},
                      "replay_policy": "Original",
                      "filter_subjects": ["orders.>"]
                    }
                  }
                }""");
    }

    @Test
    public void natsInputMissingStreamName() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "required field \"stream_name\" is missing or empty");
    }

    @Test
    public void natsInputMissingConnectionConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "required field \"connection_config\" is missing");
    }

    @Test
    public void natsInputMissingServerUrl() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "connection_timeout_secs": 10
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "required field \"connection_config.server_url\" is missing or empty");
    }

    @Test
    public void natsInputMissingDeliverPolicy() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "replay_policy": "Instant"
                    }
                  }
                }""",
                "required field \"consumer_config.deliver_policy\" is missing");
    }

    @Test
    public void natsInputInvalidReplayPolicy() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All",
                      "replay_policy": "fast"
                    }
                  }
                }""",
                "invalid value \"fast\"");
    }

    @Test
    public void natsInputUnknownFieldTopLevel() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All"
                    },
                    "max_reconnects": 5
                  }
                }""",
                "unknown field \"max_reconnects\"");
    }

    @Test
    public void natsInputUnknownFieldInConnectionConfig() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "tls_enabled": true
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "unknown field \"tls_enabled\"");
    }

    @Test
    public void natsInputZeroInactivityTimeout() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "inactivity_timeout_secs": 0,
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"inactivity_timeout_secs\" is '0'; it must be at least 1 second");
    }

    // ---- Human-readable duration fields ----

    @Test
    public void urlInputDurationField() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "url_input",
                  "config": {
                    "path": "https://example.com/data.csv",
                    "pause_linger": "1h30m"
                  }
                }""");
    }

    @Test
    public void urlInputMalformedDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "url_input",
                  "config": {
                    "path": "https://example.com/data.csv",
                    "pause_linger": "30"
                  }
                }""",
                "\"pause_linger\": '30' has no unit");
    }

    @Test
    public void kafkaInputDurationField() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "group_join_timeout": "10s"
                  }
                }""");
    }

    @Test
    public void kafkaInputLegacyTimeout() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "group_join_timeout_secs": 10
                  }
                }""");
    }

    @Test
    public void kafkaInputMalformedDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "group_join_timeout": "10sec"
                  }
                }""",
                "unknown unit 'sec' in duration '10sec'");
    }

    @Test
    public void kafkaOutputDurationField() {
        runCleanConnectorTest("""
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "transport": {
                      "name": "kafka_output",
                      "config": {
                        "topic": "my-topic",
                        "initialization_timeout": "90s"
                      }
                    }
                  }]'
                ) AS SELECT * FROM T;""");
    }

    @Test
    public void kafkaOutputMalformedDuration() {
        viewConnectorTest("""
                "transport": {
                  "name": "kafka_output",
                  "config": {
                    "topic": "my-topic",
                    "initialization_timeout": ""
                  }
                }""",
                "\"initialization_timeout\": duration is empty");
    }

    @Test
    public void pubSubInputDurationFields() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "timeout": "30s",
                    "connect_timeout": "10s"
                  }
                }""");
    }

    @Test
    public void pubSubInputLegacyTimeouts() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "timeout_seconds": 30,
                    "connect_timeout_seconds": 10
                  }
                }""");
    }

    @Test
    public void pubSubInputMalformedDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "pub_sub_input",
                  "config": {
                    "subscription": "my-sub",
                    "connect_timeout": "-10s"
                  }
                }""",
                "\"connect_timeout\": duration '-10s' cannot be negative");
    }

    @Test
    public void avroParserDurationField() {
        cleanTableConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "registry_urls": ["http://localhost:8081"],
                    "registry_timeout": "10s"
                  }
                }""");
    }

    @Test
    public void avroParserLegacyTimeout() {
        cleanTableConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "registry_urls": ["http://localhost:8081"],
                    "registry_timeout_secs": 10
                  }
                }""");
    }

    @Test
    public void avroParserMalformedDuration() {
        tableConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "registry_urls": ["http://localhost:8081"],
                    "registry_timeout": "ten seconds"
                  }
                }""",
                "unknown unit 'ten seconds';");
    }

    @Test
    public void avroEncoderDurationField() {
        runCleanConnectorTest("""
                CREATE TABLE T (x INT);
                CREATE VIEW V WITH (
                  'connectors' = '[{
                    "name": "c",
                    "format": {
                      "name": "avro",
                      "config": {
                        "registry_urls": ["http://localhost:8081"],
                        "registry_timeout": "500ms"
                      }
                    }
                  }]'
                ) AS SELECT * FROM T;""");
    }

    @Test
    public void avroEncoderMalformedDuration() {
        viewConnectorTest("""
                "format": {
                  "name": "avro",
                  "config": {
                    "registry_timeout": "10y"
                  }
                }""",
                "unknown unit 'y' in duration '10y'");
    }

    @Test
    public void clockInputDurationField() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution": "1s"
                  }
                }""");
    }

    @Test
    public void clockInputNoResolution() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "http_driven": true
                  }
                }""");
    }

    @Test
    public void clockInputZeroDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution": "0"
                  }
                }""",
                "\"clock_resolution\" is '0'; it must be greater than 0");
    }

    @Test
    public void clockInputMalformedDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "clock_input",
                  "config": {
                    "clock_resolution": "1000"
                  }
                }""",
                "\"clock_resolution\": '1000' has no unit");
    }

    @Test
    public void natsInputDurationFields() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "connection_timeout": "30s",
                      "request_timeout": "10s"
                    },
                    "stream_name": "orders",
                    "inactivity_timeout": "2m",
                    "retry_interval": "5s",
                    "consumer_config": {
                      "deliver_policy": "All",
                      "max_expiry": "30s"
                    }
                  }
                }""");
    }

    @Test
    public void natsInputMalformedConnectionDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "connection_timeout": "30 s"
                    },
                    "stream_name": "orders",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"connection_config.connection_timeout\": unknown unit ' s'");
    }

    @Test
    public void natsInputMalformedConsumerDuration() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "orders",
                    "consumer_config": {
                      "deliver_policy": "All",
                      "max_expiry": "forever"
                    }
                  }
                }""",
                "unknown unit 'forever';");
    }

    @Test
    public void natsInputInactivityTimeoutBelowMinimum() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "inactivity_timeout": "500ms",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"inactivity_timeout\" is '500ms'; it must be at least 1 second");
    }

    @Test
    public void natsInputRetryIntervalBelowMinimum() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "retry_interval": "0",
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"retry_interval\" is '0'; it must be at least 1 second");
    }

    @Test
    public void natsInputLegacyRetryIntervalBelowMinimum() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "retry_interval_secs": 0,
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"retry_interval_secs\" is '0'; it must be at least 1 second");
    }

    /**
     * A deprecated spelling takes any whole number up to {@code u64::MAX}, however JSON
     * writes it.
     */
    @Test
    public void legacyWholeNumbersAccepted() {
        for (String value : new String[] { "60", "60.0", "6e1", "18446744073709551615" })
            cleanTableConnectorTest("""
                    "transport": {
                      "name": "url_input",
                      "config": {
                        "path": "https://example.com/data.csv",
                        "pause_timeout": %s
                      }
                    }""".formatted(value));
    }

    /** A deprecated spelling rejects a fraction, a negative, and a number past {@code u64::MAX}. */
    @Test
    public void legacyNonWholeNumbersRejected() {
        for (String value : new String[] { "60.5", "-1", "20000000000000000000" })
            tableConnectorTest("""
                    "transport": {
                      "name": "url_input",
                      "config": {
                        "path": "https://example.com/data.csv",
                        "pause_timeout": %s
                      }
                    }""".formatted(value),
                    "expected a duration such as \"30s\"");
    }

    /**
     * Writing both spellings of a setting is rejected even when one of them is
     * {@code null}, because the runtime rejects the pair as a duplicate field.
     */
    @Test
    public void bothSpellingsRejectedEvenWithANull() {
        for (String pair : new String[] {
                "\"clock_resolution\": null, \"clock_resolution_usecs\": 5",
                "\"clock_resolution\": \"1s\", \"clock_resolution_usecs\": null" })
            tableConnectorTest("""
                    "transport": {
                      "name": "clock_input",
                      "config": { %s }
                    }""".formatted(pair),
                    "\"clock_resolution_usecs\" is another spelling of \"clock_resolution\"");
    }

    /** Writing both spellings of a setting is rejected, even for one with no minimum. */
    @Test
    public void kafkaInputRejectsBothSpellingsOfOneSetting() {
        tableConnectorTest("""
                "transport": {
                  "name": "kafka_input",
                  "config": {
                    "topic": "my-topic",
                    "group_join_timeout": "10s",
                    "group_join_timeout_secs": 25
                  }
                }""",
                "\"group_join_timeout_secs\" is another spelling of "
                + "\"group_join_timeout\"; write one of the two");
    }

    /**
     * The superseded `max_expires` was a `std::time::Duration`, which serde writes
     * as a `{secs, nanos}` object. The runtime still reads that, so a connector
     * stored before the rename must still compile clean.
     */
    @Test
    public void natsConsumerAcceptsTheLegacyExpiryObject() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All",
                      "max_expires": { "secs": 45, "nanos": 0 }
                    }
                  }
                }""");
    }

    /** A NATS consumer whose consumer config carries {@code expiry} as given. */
    private static String natsConsumerWithExpiry(String expiry) {
        return """
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All",
                      %s
                    }
                  }
                }""".formatted(expiry);
    }

    /**
     * The legacy {secs, nanos} object takes exactly what the runtime reads: {@code secs}
     * as a u64, {@code nanos} as a u32, either one alone, and the old key may also carry
     * a duration string.
     */
    @Test
    public void natsConsumerExpiryObjectsTheRuntimeReads() {
        for (String expiry : new String[] {
                "\"max_expires\": { \"secs\": 18446744073709551615 }",
                "\"max_expires\": { \"nanos\": 4294967295 }",
                "\"max_expires\": \"45s\"" })
            cleanTableConnectorTest(natsConsumerWithExpiry(expiry));
    }

    /**
     * A legacy {secs, nanos} object the runtime rejects is rejected here too: an unknown
     * key, an empty object, a negative or oversized field, a fractional number.
     */
    @Test
    public void natsConsumerExpiryObjectsTheRuntimeRejects() {
        for (String expiry : new String[] {
                "\"max_expires\": { \"secs\": 45, \"millis\": 0 }",
                "\"max_expires\": { }",
                "\"max_expires\": { \"secs\": -1 }",
                "\"max_expires\": { \"secs\": 18446744073709551616 }",
                "\"max_expires\": { \"nanos\": 4294967296 }",
                "\"max_expires\": { \"secs\": 1.5 }" })
            tableConnectorTest(natsConsumerWithExpiry(expiry),
                    "expected a duration such as \"30s\", or a {secs, nanos} object");
    }

    /**
     * Jackson reads a number literal past the range of a double as infinity. Such a
     * number is reported like any other value that is not a duration, rather than
     * crashing the compiler on its conversion.
     */
    @Test
    public void legacyKeyRejectsAnInfiniteNumber() {
        for (String number : new String[] { "1e400", "-1e400" })
            tableConnectorTest("""
                    "transport": {
                      "name": "url_input",
                      "config": {
                        "path": "https://example.com/data.csv",
                        "pause_timeout": %s
                      }
                    }""".formatted(number),
                    "expected a duration such as \"30s\"");
    }

    /** A deprecated spelling also takes a duration string, which means what it says. */
    @Test
    public void legacyKeyAcceptsADurationString() {
        cleanTableConnectorTest("""
                "transport": {
                  "name": "url_input",
                  "config": {
                    "path": "https://example.com/data.csv",
                    "pause_timeout": "90s"
                  }
                }""");
    }

    /**
     * The NATS consumer expiry takes a duration string, or the {secs, nanos} object its
     * deprecated spelling took, but not a bare number.
     */
    @Test
    public void natsConsumerRejectsABareNumberForTheExpiry() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "consumer_config": {
                      "deliver_policy": "All",
                      "max_expiry": 30
                    }
                  }
                }""",
                "expected a duration such as \"30s\", or a {secs, nanos} object");
    }

    @Test
    public void natsInputRejectsBothSpellingsOfOneSetting() {
        tableConnectorTest("""
                "transport": {
                  "name": "nats_input",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "stream_name": "my-stream",
                    "inactivity_timeout": "0s",
                    "inactivity_timeout_secs": 60,
                    "consumer_config": {
                      "deliver_policy": "All"
                    }
                  }
                }""",
                "\"inactivity_timeout_secs\" is another spelling of \"inactivity_timeout\"; "
                + "write one of the two");
    }

    // ---- NATS output transport config ----

    /** A nats_output connector. {@code fields} are more members of the config object. */
    private static String natsOutputBody(String fields) {
        return """
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {"server_url": "nats://localhost:4222"},
                    "subject": "orders.created"%s
                  }
                }""".formatted(fields.isEmpty() ? "" : ",\n" + fields);
    }

    @Test
    public void natsOutputValidConfig() {
        cleanViewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    },
                    "subject": "orders.created",
                    "headers": [{"key": "source", "value": "feldera"}],
                    "message_id": "none",
                    "publish_timeout": "5s",
                    "max_message_size": 65536
                  }
                },
                "format": {"name": "json"}""");
    }

    /** Optional fields of nats_output with a valid value, as {label, config fields}. */
    private static final String[][] NATS_OUTPUT_ACCEPTED = {
            {"no optional field", ""},
            {"message_id content_hash", "\"message_id\": \"content_hash\""},
            {"empty header list", "\"headers\": []"},
            {"max_message_size zero", "\"max_message_size\": 0"},
            {"publish_timeout_secs, the old spelling", "\"publish_timeout_secs\": 30"},
    };

    @Test
    public void natsOutputAcceptsValidOptionalFields() {
        for (String[] item: NATS_OUTPUT_ACCEPTED) {
            try {
                cleanViewConnectorTest(natsOutputBody(item[1]));
            } catch (AssertionError e) {
                throw new AssertionError(item[0] + ": " + item[1], e);
            }
        }
    }

    /** Invalid fields of nats_output, as {label, config fields, expected messages...}. */
    private static final String[][] NATS_OUTPUT_REJECTED = {
            {"publish_timeout below 1 second", "\"publish_timeout\": \"500ms\"", "at least 1 second"},
            {"message_id that is not known", "\"message_id\": \"random\"", "\"random\""},
            {"message_id with the wrong case", "\"message_id\": \"None\"", "\"None\""},
            {"field that is not known", "\"stream_name\": \"orders\"", "unknown field \"stream_name\""},
            {"headers that are not a list", "\"headers\": {\"key\": \"a\", \"value\": \"b\"}",
                    "warning: Invalid configuration", "headers"},
            {"header that is not an object", "\"headers\": [\"source=feldera\"]",
                    "warning: Invalid configuration", "headers"},
            {"header with a field that is not known",
                    "\"headers\": [{\"key\": \"a\", \"value\": \"b\", \"name\": \"c\"}]",
                    "unknown field \"name\""},
            {"header value that is not a string", "\"headers\": [{\"key\": \"a\", \"value\": {\"x\": 1}}]",
                    "warning: Invalid configuration", "value"},
            // The runtime reads max_message_size as a usize.
            {"negative max_message_size", "\"max_message_size\": -1", "\"max_message_size\" cannot be negative"},
            {"max_message_size that is not a number", "\"max_message_size\": \"1MiB\"",
                    "warning: Invalid configuration", "max_message_size"},
            {"publish_timeout_secs below 1 second", "\"publish_timeout_secs\": 0",
                    "\"publish_timeout_secs\" is '0'; it must be at least 1 second"},
            {"both spellings of publish_timeout", "\"publish_timeout\": \"5s\", \"publish_timeout_secs\": 5",
                    "\"publish_timeout_secs\" is another spelling of \"publish_timeout\"; write one of the two"},
            {"publish_timeout with a unit that is not known", "\"publish_timeout\": \"5 s\"",
                    "\"publish_timeout\": unknown unit ' s'"},
    };

    @Test
    public void natsOutputRejectsInvalidOptionalFields() {
        for (String[] item: NATS_OUTPUT_REJECTED) {
            try {
                viewConnectorTest(natsOutputBody(item[1]), Arrays.copyOfRange(item, 2, item.length));
            } catch (AssertionError e) {
                throw new AssertionError(item[0] + ": " + item[1], e);
            }
        }
    }

    @Test
    public void natsOutputMissingSubject() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222"
                    }
                  }
                }""",
                "required field \"subject\" is missing or empty");
    }

    @Test
    public void natsOutputMissingConnectionConfig() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "subject": "orders.created"
                  }
                }""",
                "required field \"connection_config\" is missing");
    }

    // ---- Transport names ----

    @Test
    public void unknownInputTransport() {
        tableConnectorTest("""
                "transport": {"name": "clock", "config": {}}""",
                "warning: Unknown transport", "\"clock\" is not known");
    }

    @Test
    public void unknownOutputTransport() {
        viewConnectorTest("""
                "transport": {"name": "null", "config": {}}""",
                "warning: Unknown transport", "\"null\" is not known");
    }

    @Test
    public void natsOutputMissingServerUrl() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {"server_url": " "},
                    "subject": "orders.created"
                  }
                }""",
                "required field \"connection_config.server_url\" is missing or empty");
    }

    @Test
    public void natsOutputBlankSubject() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {"server_url": "nats://localhost:4222"},
                    "subject": "  "
                  }
                }""",
                "required field \"subject\" is missing or empty");
    }

    @Test
    public void natsOutputConnectionConfigWithAuthAndTimeouts() {
        cleanViewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "auth": {"user_and_password": {"user": "u", "password": "${env:NATS_PASSWORD}"}},
                      "connection_timeout": "30s",
                      "request_timeout_secs": 10
                    },
                    "subject": "orders.created"
                  }
                }""");
    }

    @Test
    public void natsOutputMalformedConnectionTimeout() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "connection_timeout": "30 s"
                    },
                    "subject": "orders.created"
                  }
                }""",
                "\"connection_config.connection_timeout\": unknown unit ' s'");
    }

    @Test
    public void natsOutputRequestTimeoutBothSpellings() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "request_timeout": "10s",
                      "request_timeout_secs": 10
                    },
                    "subject": "orders.created"
                  }
                }""",
                "is another spelling of");
    }

    @Test
    public void natsOutputUnknownFieldInConnectionConfig() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "tls_enabled": true
                    },
                    "subject": "orders.created"
                  }
                }""",
                "unknown field \"tls_enabled\"");
    }

    @Test
    public void natsOutputUnknownFieldInAuth() {
        viewConnectorTest("""
                "transport": {
                  "name": "nats_output",
                  "config": {
                    "connection_config": {
                      "server_url": "nats://localhost:4222",
                      "auth": {"password": "p"}
                    },
                    "subject": "orders.created"
                  }
                }""",
                "unknown field \"password\"");
    }

    @Test
    public void natsOutputConfigNotAnObject() {
        viewConnectorTest("""
                "transport": {"name": "nats_output", "config": "nats://localhost:4222"}""",
                "\"transport.config\" must be a JSON object");
    }

    @Test
    public void natsOutputOnATable() {
        // A table cannot use nats_output, because it is an output transport.
        tableConnectorTest(natsOutputBody(""), "warning: Unknown transport", "\"nats_output\" is not known");
    }

    @Test
    public void natsInputOnAView() {
        viewConnectorTest("""
                "transport": {"name": "nats_input", "config": {}}""",
                "warning: Unknown transport", "\"nats_input\" is not known");
    }

    @Test
    public void internalTransportNames() {
        cleanTableConnectorTest("""
                "transport": {"name": "empty_input", "config": {}}""");
        cleanTableConnectorTest("""
                "transport": {"name": "ad_hoc_input", "config": {}}""");
        cleanTableConnectorTest("""
                "transport": {"name": "clock_input", "config": {"clock_resolution": "1s"}}""");
        cleanViewConnectorTest("""
                "transport": {"name": "null_output", "config": {}}""");
    }

    @Test
    public void oldInternalTransportNames() {
        for (String name: new String[] { "empty", "adhoc" })
            tableConnectorTest("""
                    "transport": {"name": "%s", "config": {}}""".formatted(name),
                    "warning: Unknown transport", Utilities.doubleQuote(name, true) + " is not known");
    }

    @Test
    public void unknownTransportIsNotCalledAFormat() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T (x INT) WITH ('connectors' = '[{"transport": {"name": "kafka", "config": {}}}]');""");
        compiler.getFinalCircuit(true);
        String messages = compiler.messages.toString();
        Assert.assertTrue(messages, messages.contains("warning: Unknown transport"));
        Assert.assertFalse(messages, messages.contains("Unknown format"));
    }
}
