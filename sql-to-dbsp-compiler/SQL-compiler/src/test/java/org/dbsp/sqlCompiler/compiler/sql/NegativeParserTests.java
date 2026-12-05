package org.dbsp.sqlCompiler.compiler.sql;

import org.apache.calcite.sql.parser.SqlParseException;
import org.dbsp.sqlCompiler.CompilerMain;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.sql.SQLException;
import java.util.List;

/** Parser tests that are expected to fail. */
public class NegativeParserTests extends BaseSQLTests {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.throwOnError = false;
        options.ioOptions.quiet = false;
        return options;
    }

    @Test
    public void validateKey() {
        String ddl = """
                create table git_commit (
                    git_commit_id bigint not null,
                    PRIMARY KEY (unknown)
                )""";
        this.statementsFailingInCompilation(ddl, "does not correspond to a column");
    }

    @Test
    public void testDuplicateTable() {
        String ddl = """
                CREATE TABLE T(T INT);
                CREATE TABLE T(T INT);
                """;
        this.statementsFailingInCompilation(ddl, "Duplicate declaration");
    }

    @Test
    public void testTableProperties() {
        String ddl = "CREATE TABLE T(T INT) WITH ( 5 )";
        this.statementsFailingInCompilation(ddl, "Error parsing SQL: Encountered \"5\".\n");

        // properties need to be SQL strings
        ddl = "CREATE TABLE T(T INT) WITH ( a = b )";
        this.statementsFailingInCompilation(ddl, "Error parsing SQL: Encountered \"a\".\n");

        // properties need to be SQL strings
        ddl = "CREATE TABLE T(T INT) WITH ( NULL = 'NULL' )";
        this.statementsFailingInCompilation(ddl, "Error parsing SQL: Encountered \"NULL\".\n");

        // properties cannot be an empty list
        ddl = "CREATE TABLE T(T INT) WITH ( )";
        this.statementsFailingInCompilation(ddl, "Error parsing SQL: Encountered \")\".\n");
    }

    @Test
    public void duplicatedKey() {
        String ddl = """
                create table git_commit (
                    git_commit_id bigint not null PRIMARY KEY,
                    PRIMARY KEY (git_commit_id)
                )""";
        this.statementsFailingInCompilation(ddl,  "in table with another PRIMARY KEY constraint");
    }

    @Test
    public void doubleDefaultTest() {
        String ddl = """
                CREATE TABLE productvariant_t (
                    id BIGINT DEFAULT NULL DEFAULT 1
                );""";
        this.statementsFailingInCompilation(ddl,  "Column 'id' already has a default value");
    }

    @Test
    public void defaultValueErrorPosition() {
        // The error points at the literal in the program, and is reported once
        String ddl = """
                CREATE TABLE T (
                    a DOUBLE DEFAULT 1e400
                );""";
        this.statementsFailingInCompilation(ddl,
                "(no input file):2:22: error: Compilation error: Numeric literal '1E400' out of range\n");
    }

    @Test
    public void latenessErrorPosition() {
        // The error points at the lateness expression in the program
        String ddl = """
                CREATE TABLE T (
                    ts TIMESTAMP LATENESS INTERVAL 1e400 SECONDS
                );""";
        this.statementsFailingInCompilation(ddl,
                "(no input file):2:27: error: Compilation error: Numeric literal '1E400' out of range\n");
    }

    @Test
    public void duplicatedKey2() {
        String ddl = "create table git_commit (\n" +
                "    git_commit_id bigint not null PRIMARY KEY PRIMARY KEY)";
        this.statementsFailingInCompilation(ddl, "Column 'git_commit_id' already declared a primary key");
    }

    @Test
    public void duplicatedKey0() {
        String ddl = """
                create table git_commit (
                    git_commit_id bigint not null,
                    PRIMARY KEY (git_commit_id, git_commit_id)
                )""";
        this.statementsFailingInCompilation(ddl,  "already declared as key");
    }

    @Test
    public void emptyPrimaryKey() {
        String ddl = """
                create table git_commit (
                    git_commit_id bigint not null,
                    PRIMARY KEY ()
                )""";
        this.statementsFailingInCompilation(ddl,  "Error parsing SQL");
    }

    @Test
    public void testErrorMessage() {
        // TODO: this test may become invalid once we add support, so we need
        // here some truly invalid SQL.
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation("""
                create table PART_ORDER (
                    id bigint,
                    part bigint,
                    customer bigint,
                    target_date date
                );

                create table FULFILLMENT (
                    part_order bigint,
                    fulfillment_date date
                );

                create view FLAGGED_ORDER as
                select
                    part_order.customer,
                    AVG(DATEDIFF(day, part_order.target_date, fulfillment.fulfillment_date))
                    OVER (PARTITION BY part_order.customer
                          RANGE BETWEEN INTERVAL 90 days PRECEDING and CURRENT ROW) as avg_delay
                from
                    part_order
                    join
                    fulfillment
                    on part_order.id = fulfillment.part_order;
                """);
        TestUtil.assertMessagesContain(compiler,
                "Window specification must contain an ORDER BY clause");
    }

    @Test
    public void duplicateColumnTest() {
        String ddl = "CREATE TABLE T (\n" +
                "COL1 INT" +
                ", COL1 DOUBLE" +
                ");";
        this.statementsFailingInCompilation(ddl, "Column with name 'col1' already defined");
    }

    @Test
    public void testRejectFloatType() {
        String statement = "CREATE TABLE T(c1 FLOAT);";
        this.statementsFailingInCompilation(statement, "Do not use");
    }

    /** The body of a function is compiled inside a generated program; an error on
     * the second line of the body must point at that line of the user's program */
    @Test
    public void functionBodyErrorPosition() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE FUNCTION f(a INT) RETURNS INT AS
                  a +
                  nosuch;
                CREATE VIEW V AS SELECT f(x) FROM T;""",
                "(no input file):4:3: error: Compilation error: Column 'nosuch' not found in any table\n");
    }

    @Test
    public void errorTest() throws IOException, SQLException {
        File file = createInputScript("This is not SQL");
        CompilerMessages messages = CompilerMain.execute("--noRust", file.getPath());
        Assert.assertEquals(1, messages.exitCode);
        Assert.assertEquals(1, messages.errorCount());
        CompilerMessages.Message msg = messages.getMessage(0);
        Assert.assertFalse(msg.warning);
        // The message continues with the tokens that the parser expected
        Assert.assertTrue(msg.message, msg.message.startsWith("Encountered \"not SQL\"."));

        file = createInputScript("CREATE VIEW V AS SELECT * FROM T;");
        messages = CompilerMain.execute("--noRust", file.getPath());
        Assert.assertEquals(1, messages.exitCode);
        Assert.assertEquals(1, messages.errorCount());
        msg = messages.getMessage(0);
        Assert.assertFalse(msg.warning);
        TestUtil.assertMessagesContain(messages, "Object 't' not found");

        file = createInputScript("CREATE VIEW V AS SELECT ST_MAKELINE(ST_POINT(0,0), ST_POINT(0, 0));");
        messages = CompilerMain.execute("--noRust", file.getPath());
        Assert.assertEquals(1, messages.exitCode);
        Assert.assertEquals(1, messages.errorCount());
        msg = messages.getMessage(0);
        Assert.assertFalse(msg.warning);
        TestUtil.assertMessagesContain(messages,
                "cannot convert GEOMETRY literal to class org.locationtech.jts.geom.Point\n" +
                "'LINESTRING (0 0, 0 0)'");
    }

    @Test
    public void issue6069() {
        var cc = this.getCC("""
                CREATE TABLE T(x DECIMAL);
                CREATE VIEW V AS SELECT CAST(x AS DECIMAL) FROM T;""");
        TestUtil.assertMessagesContain(cc.compiler.messages, """
                (no input file): DECIMAL precision and scale unspecified
                (no input file):1:18: warning: DECIMAL precision and scale unspecified: DECIMAL/NUMERIC type used without specifying precision and scale.
                This is interpreted as DECIMAL(38, 0)
                    1|CREATE TABLE T(x DECIMAL);
                                       ^^^^^^^
                    2|CREATE VIEW V AS SELECT CAST(x AS DECIMAL) FROM T;
                (no input file): DECIMAL precision and scale unspecified
                (no input file):2:35: warning: DECIMAL precision and scale unspecified: DECIMAL/NUMERIC type used without specifying precision and scale.
                This is interpreted as DECIMAL(38, 0)
                    1|CREATE TABLE T(x DECIMAL);
                    2|CREATE VIEW V AS SELECT CAST(x AS DECIMAL) FROM T;
                                                        ^^^^^^^""");
    }

    @Test
    public void compilerError() throws IOException, SQLException {
        String statement = "CREATE TABLE T (\n" +
                "  COL1 INT NOT NULL" +
                ", COL2 GARBAGE";
        File file = createInputScript(statement);
        CompilerMessages messages = CompilerMain.execute(file.getPath(), "--noRust");
        Assert.assertEquals(1, messages.exitCode);
        Assert.assertEquals(1, messages.errorCount());
        CompilerMessages.Message error = messages.messages.get(0);
        Assert.assertTrue(error.message.startsWith("Encountered \"<EOF>\""));
    }

    @Test
    public void warningTest() throws IOException, SQLException {
        String statements = """
                CREATE TABLE T (COL1 INT);
                CREATE TABLE S (COL1 INT);
                CREATE VIEW V AS SELECT * FROM S""";
        File file = createInputScript(statements);
        CompilerMessages messages = CompilerMain.execute(file.getPath(), "--noRust");
        Assert.assertEquals(0, messages.exitCode);
        Assert.assertEquals(1, messages.warningCount());
        Assert.assertEquals(0, messages.errorCount());
        CompilerMessages.Message error = messages.messages.get(0);
        Assert.assertTrue(error.warning);
        Assert.assertTrue(error.message.contains("Table 't' is not used"));
        Assert.assertTrue(messages.toString().contains("CREATE TABLE T"));
    }

    @Test
    public void predefinedFunctionNameTest() {
        // The rule holds for every predefined function, not just for the 'user' of
        // RegressionTests.issue3006, and quoting the name does not evade it
        String message = "has the same name as a predefined function";
        this.statementsFailingInCompilation("CREATE TABLE abs(x INT);", message);
        this.statementsFailingInCompilation("CREATE TABLE \"now\"(x INT);", message);
    }

    @Test
    public void niladicFunctionColumnTest() {
        // SQL calls USER without parentheses, so a bare 'user' is that call and not the
        // column; MetadataTests.predefinedNameColumnTest shows how to reach the column
        this.statementsFailingInCompilation("""
                CREATE TABLE T(user INT);
                CREATE VIEW V AS SELECT user FROM T;""",
                "Function 'USER' is not supported.  If you meant a column with this name, "
                + "qualify it with a table name or quote it: \"user\"");
    }

    @Test
    public void niladicDateFunctionTest() {
        // The date and time functions have a supported replacement, named first
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT current_date FROM T;""",
                "Function 'CURRENT_DATE' is not supported; use CAST(NOW() AS DATE) instead.");
    }

    @Test
    public void distinctOnWithoutOrderBy() {
        this.statementsFailingInCompilation("""
                CREATE TABLE raw(id INT, ver INT, v INT);
                CREATE VIEW v AS SELECT DISTINCT ON (id) id, ver, v FROM raw;""",
                "SELECT DISTINCT ON requires an ORDER BY clause");
    }

    @Test
    public void distinctOnOrderByMismatch() {
        // The keys are the first ORDER BY expressions, but in another order
        this.statementsFailingInCompilation("""
                CREATE TABLE raw(id INT, ver INT, v INT);
                CREATE VIEW v AS SELECT DISTINCT ON (id, ver) id, ver, v FROM raw ORDER BY ver, id, v;""",
                "2:76: error: Compilation error: The DISTINCT ON expressions must be the first ORDER BY expressions, " +
                        "written the same way and in the same order");
        // An ORDER BY position does not match a column name
        this.statementsFailingInCompilation("""
                CREATE TABLE raw(id INT, ver INT, v INT);
                CREATE VIEW v AS SELECT DISTINCT ON (id) id, ver, v FROM raw ORDER BY 1, 2;""",
                "2:71: error: Compilation error: The DISTINCT ON expressions must be the first ORDER BY expressions, " +
                        "written the same way and in the same order");
    }

    /** A StackOverflowError gets its own message, also as the cause of a parse error,
     * which then has no position */
    @Test
    public void stackOverflowMessage() {
        CompilerMessages parse = new CompilerMessages(this.testCompiler());
        parse.reportError(new SqlParseException(null, null, null, null, new StackOverflowError()));
        CompilerMessages other = new CompilerMessages(this.testCompiler());
        other.reportError(new RuntimeException(new StackOverflowError()));
        for (CompilerMessages messages : List.of(parse, other)) {
            CompilerMessages.Message message = messages.getMessage(0);
            Assert.assertEquals("Stack overflow", message.errorType);
            Assert.assertEquals("The compiler ran out of stack space. This happens when a query is " +
                    "nested too deeply. Simplify the query, for example by splitting it into several views.",
                    message.message);
        }
    }

    /** A StackOverflowError gets its own message, also as the cause of a parse error,
     * which then has no position */
    @Test
    public void stackOverflowMessage() {
        CompilerMessages parse = new CompilerMessages(this.testCompiler());
        parse.reportError(new SqlParseException(null, null, null, null, new StackOverflowError()));
        CompilerMessages other = new CompilerMessages(this.testCompiler());
        other.reportError(new RuntimeException(new StackOverflowError()));
        for (CompilerMessages messages : List.of(parse, other)) {
            CompilerMessages.Message message = messages.getMessage(0);
            Assert.assertEquals("Stack overflow", message.errorType);
            Assert.assertEquals("The compiler ran out of stack space. This happens when a query is " +
                    "nested too deeply. Simplify the query, for example by splitting it into several views.",
                    message.message);
        }
    }
}
