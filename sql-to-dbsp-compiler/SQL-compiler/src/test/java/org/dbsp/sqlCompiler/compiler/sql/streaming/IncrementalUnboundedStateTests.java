package org.dbsp.sqlCompiler.compiler.sql.streaming;

import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.sql.StreamingTestBase;
import org.dbsp.sqlCompiler.compiler.sql.tools.DiagnosticAssertions;
import org.dbsp.sqlCompiler.compiler.sql.tools.DiagnosticAssertions.Target;
import org.dbsp.sqlCompiler.compiler.visitors.outer.FindUnboundedState;
import org.junit.Test;

/** Tests for the {@link FindUnboundedState#WARNING} warnings.
 * Only incremental circuits contain the garbage collection operators that bound state,
 * so these tests compile incrementally, like the pipeline manager does. */
public class IncrementalUnboundedStateTests extends StreamingTestBase {
    /** A join over two tables that neither garbage collection nor a size bound keeps small.
     * Tests prepend the declaration of the 'orders' table to inject stream-processing indicators. */
    static final String UNBOUNDED_JOIN = """
            CREATE TABLE customers(id INT, name VARCHAR);
            CREATE VIEW V AS
            SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;""";

    /** The warning for {@link #UNBOUNDED_JOIN} when a one-line declaration of 'orders' precedes it */
    static final String JOIN_WARNING = """
            (no input file): Unbounded state
            (no input file):4:61: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                3|CREATE VIEW V AS
                4|SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;
                                                                              ^^^^^^^^^^^^^^^^^
            Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
            See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
            """;

    /** Two tables without lateness; 'append_only' marks the program as stream processing */
    static final String TABLES = """
            CREATE TABLE T(x INT, y INT) WITH ('append_only' = 'true');
            CREATE TABLE S(x INT, y INT);
            """;

    /** Compile {@code sql} and check that the {@link FindUnboundedState#WARNING} warnings,
     * rendered as the compiler prints them, are exactly {@code expected}. */
    void assertUnboundedStateWarnings(String sql, String expected) {
        this.assertUnboundedStateWarnings(this.getCC(sql).compiler, expected);
    }

    /** As {@link #assertUnboundedStateWarnings(String, String)}, compiling for the Gen-2 engine,
     * whose indexed inputs drop the primary-key columns from the value. */
    void assertUnboundedStateWarningsGen2(String sql, String expected) {
        CompilerOptions options = this.testOptions();
        options.ioOptions.gen2 = true;
        DBSPCompiler compiler = new DBSPCompiler(options);
        compiler.submitStatementsForCompilation(sql);
        compiler.getFinalCircuit(false);
        this.assertUnboundedStateWarnings(compiler, expected);
    }

    void assertUnboundedStateWarnings(DBSPCompiler compiler, String expected) {
        StringBuilder rendered = new StringBuilder();
        for (CompilerMessages.Message message : compiler.messages.messages)
            if (message.warning && message.errorType.equals(FindUnboundedState.WARNING))
                rendered.append(message);
        DiagnosticAssertions.assertEquals(Target.RENDERED, expected, rendered.toString());
    }

    void assertNoUnboundedStateWarnings(String sql) {
        this.assertUnboundedStateWarnings(sql, "");
    }

    @Test
    public void replayFallbackWarningsDoNotContainAllocationIds() {
        String sql = """
                CREATE TABLE warehouse(id INT NOT NULL PRIMARY KEY, parentId INT);
                CREATE TABLE t(i INT) WITH ('append_only' = 'true');
                CREATE VIEW v AS SELECT i FROM t;
                """;
        com.fasterxml.jackson.databind.JsonNode previous = null;
        for (int i = 0; i < 2; i++) {
            CompilerOptions options = this.testOptions();
            options.languageOptions.incrementalize = false;
            options.ioOptions.writeS3 = "capture.json";
            options.ioOptions.dumpProducerCommit = "test-compiler-revision";
            options.ioOptions.dumpRuntimeAbi = "test-runtime-build";
            DBSPCompiler compiler = new DBSPCompiler(options);
            compiler.submitStatementsForCompilation(sql);
            compiler.getFinalCircuit(false);
            compiler.throwIfErrorsOccurred();
            var diagnostics = compiler.messages.toJson(compiler.sources);
            DiagnosticAssertions.assertContains(Target.RENDERED, "; source_map", diagnostics.toString());
            if (previous != null)
                DiagnosticAssertions.assertSnapshotEquals(previous, diagnostics);
            previous = diagnostics;
        }
    }

    // ---- Programs that must not produce warnings ----

    /** Issue 7086: deduplication of a CDC stream bounds all of its state. */
    @Test
    public void deduplicationIsBounded() {
        this.assertNoUnboundedStateWarnings(DeduplicationIncrementalTests.DEDUP);
    }

    /** A view with an 'emit_final' builds a Window operator. */
    @Test
    public void emitFinalWaterlineBound() {
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE t(
                    created_at TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE,
                    amount INT,
                    id INT NOT NULL,
                    PRIMARY KEY (id, created_at));
                CREATE VIEW v WITH ('emit_final' = 'created_at') AS
                SELECT created_at, id FROM t;""");
    }

    @Test
    public void batchProgram() {
        // Without LATENESS, append_only, or NOW() the program is not a
        // stream-processing program, so the unbounded join is not reported
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL);
                """ + UNBOUNDED_JOIN);
    }

    @Test
    public void nonIncrementalProgram() {
        // The compiler reports unbounded state only for incremental circuits: the program
        // of tableLateness gives no warning when the compilation is not incremental
        CompilerOptions options = this.testOptions();
        options.languageOptions.incrementalize = false;
        DBSPCompiler compiler = new DBSPCompiler(options);
        compiler.submitStatementsForCompilation("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                """ + UNBOUNDED_JOIN);
        compiler.getFinalCircuit(false);
        this.assertUnboundedStateWarnings(compiler, "");
    }

    @Test
    public void silenced() {
        this.assertNoUnboundedStateWarnings("""
                SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON;
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                """ + UNBOUNDED_JOIN);
    }

    @Test
    public void boundedProgram() {
        // Lateness lets the compiler garbage-collect both aggregates and the join
        // that combines them, so this stream-processing program has no unbounded state
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE VIEW V AS
                SELECT CAST(ts AS DATE) AS d, COUNT(*) AS c, MAX(x) AS m
                FROM T GROUP BY CAST(ts AS DATE);""");
    }

    @Test
    public void groupBySafeCastThatCannotFail() {
        // A SAFE_CAST from INT to BIGINT never returns NULL, so it is monotone like a CAST
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts INT NOT NULL LATENESS 10, x INT NOT NULL);
                CREATE VIEW V AS SELECT SAFE_CAST(ts AS BIGINT) AS g, SUM(x) AS s
                FROM T GROUP BY SAFE_CAST(ts AS BIGINT);""");
    }

    @Test
    public void groupByHourOfTime() {
        // EXTRACT(HOUR) of a TIME is monotone, so the aggregate keeps only the recent groups
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(t TIME NOT NULL LATENESS INTERVAL 1 HOUR, x INT NOT NULL);
                CREATE VIEW V AS SELECT EXTRACT(HOUR FROM t) AS h, SUM(x) AS s
                FROM T GROUP BY EXTRACT(HOUR FROM t);""");
    }

    @Test
    public void countWithoutGroupBy() {
        // A linear aggregate keeps one accumulator per group, and without
        // GROUP BY there is a single group, however large the input
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(id BIGINT NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT COUNT(*) AS cnt FROM input;""");
    }

    @Test
    public void aggregateOverEmptyInput() {
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(id BIGINT NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT MIN(id) AS m FROM input WHERE false;""");
    }

    @Test
    public void maxWithoutGroupByAppendOnly() {
        // Without deletions MAX only has to remember the current maximum
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(id BIGINT NOT NULL, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE VIEW output AS SELECT MAX(id) AS m FROM input;""");
    }

    @Test
    public void nowOutsideTemporalFilter() {
        // NOW() marks a program as stream processing only inside a temporal filter;
        // computing the current time in a projection does not, and the compiler
        // reports that use separately as an inefficient pattern
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id INT, name VARCHAR);
                CREATE VIEW V AS
                SELECT o.id, o.ts, c.name, NOW() AS at FROM orders o JOIN customers c ON o.customer = c.id;""");
    }

    @Test
    public void groupByBooleans() {
        // Boolean keys have a bounded number of values, so the linear aggregate
        // keeps a bounded number of accumulators
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(paid BOOLEAN NOT NULL, shipped BOOLEAN, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT paid, shipped, COUNT(*) AS cnt FROM input GROUP BY paid, shipped;""");
    }

    @Test
    public void groupByTenBooleans() {
        // Ten booleans admit exactly MAX_KEY_VALUES = 1024 groups, which is still bounded
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(b0 BOOLEAN NOT NULL, b1 BOOLEAN NOT NULL, b2 BOOLEAN NOT NULL, b3 BOOLEAN NOT NULL,
                                   b4 BOOLEAN NOT NULL, b5 BOOLEAN NOT NULL, b6 BOOLEAN NOT NULL, b7 BOOLEAN NOT NULL,
                                   b8 BOOLEAN NOT NULL, b9 BOOLEAN NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS
                SELECT b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, COUNT(*) AS cnt
                FROM input GROUP BY b0, b1, b2, b3, b4, b5, b6, b7, b8, b9;""");
    }

    @Test
    public void groupByTinyint() {
        // A TINYINT key admits 256 values, and 257 when it is nullable
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(code TINYINT, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT code, COUNT(*) AS cnt FROM input GROUP BY code;""");
    }

    @Test
    public void groupByTinyintAndBoolean() {
        // 256 times 2 is within MAX_KEY_VALUES = 1024
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE input(code TINYINT NOT NULL, paid BOOLEAN NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT code, paid, COUNT(*) AS cnt FROM input GROUP BY code, paid;""");
    }

    @Test
    public void chainAggregateByBoolean() {
        // Over an append-only table MAX keeps one running value per group, a chain aggregate,
        // and a boolean key allows a bounded number of groups
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(id INT, x INT, flag BOOLEAN NOT NULL, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE VIEW V AS SELECT flag, MAX(x) AS m FROM T GROUP BY flag;""");
    }

    @Test
    public void distinctOverBooleans() {
        // A distinct keeps one entry per distinct row, and boolean rows have a bounded domain
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(paid BOOLEAN NOT NULL, shipped BOOLEAN, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE VIEW V AS SELECT DISTINCT paid, shipped FROM T;""");
    }

    // ---- Programs that must produce warnings ----

    @Test
    public void tableLateness() {
        // The only warning carries the silencing hint
        this.assertUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                """ + UNBOUNDED_JOIN, JOIN_WARNING);
    }

    @Test
    public void groupBySafeCastThatCanFail() {
        // A SAFE_CAST from BIGINT to INT returns NULL below and above the INT range, so it
        // is not monotone for either position of NULL in the order
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL);
                CREATE VIEW V AS SELECT SAFE_CAST(ts AS INT) AS g, SUM(x) AS s
                FROM T GROUP BY SAFE_CAST(ts AS INT);""",
                """
                (no input file): Unbounded state
                (no input file):2:52: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    2|CREATE VIEW V AS SELECT SAFE_CAST(ts AS INT) AS g, SUM(x) AS s
                                                                         ^^^^^^
                    3|FROM T GROUP BY SAFE_CAST(ts AS INT);
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void viewLateness() {
        this.assertUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL);
                """ + UNBOUNDED_JOIN + """

                LATENESS V.ts INTERVAL 1 HOUR;""",
                """
                (no input file): Unbounded state
                (no input file):4:61: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;
                                                                                  ^^^^^^^^^^^^^^^^^
                    5|LATENESS V.ts INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void appendOnly() {
        this.assertUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                """ + UNBOUNDED_JOIN, JOIN_WARNING);
    }

    @Test
    public void asError() {
        this.statementsFailingInCompilation("""
                SET FELDERA_WARNINGS_ARE_ERRORS = ON;
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                """ + UNBOUNDED_JOIN,
                """
                (no input file): Unbounded state
                (no input file):5:61: error: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;
                                                                                  ^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void localView() {
        // The optimizer removes the local view, but the warning still names it, because the
        // compiler remembers which view each Calcite relational operator was compiled for
        this.assertUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                CREATE TABLE customers(id INT, name VARCHAR);
                CREATE LOCAL VIEW joined AS
                SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;
                CREATE VIEW V AS SELECT id, name FROM joined WHERE id > 0;""",
                """
                (no input file): Unbounded state
                (no input file):4:61: warning: Unbounded state: The state of a JOIN in the code implementing view 'joined' may grow without bound
                    4|SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id;
                                                                                  ^^^^^^^^^^^^^^^^^
                    5|CREATE VIEW V AS SELECT id, name FROM joined WHERE id > 0;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void temporalFilter() {
        // The temporal filter bounds the orders side of the join; the customers side stays unbounded
        this.assertUnboundedStateWarnings("""
                CREATE TABLE orders(id INT, customer INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id INT, name VARCHAR);
                CREATE VIEW V AS
                SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id
                WHERE o.ts >= NOW() - INTERVAL 1 HOUR;""",
                """
                (no input file): Unbounded state
                (no input file):4:61: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|SELECT o.id, o.ts, c.name FROM orders o JOIN customers c ON o.customer = c.id
                                                                                  ^^^^^^^^^^^^^^^^^
                    5|WHERE o.ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void recursiveView() {
        // The recursion reads table E directly, so its history of deltas is unbounded.
        // The compiler synthesizes the operators inside the recursion without source
        // positions, so the warning points at the statement of the closest output view.
        this.assertUnboundedStateWarnings("""
                CREATE TABLE E(x INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                DECLARE RECURSIVE VIEW R(x INT);
                CREATE VIEW R AS SELECT x FROM E UNION SELECT x + 1 FROM R WHERE x < 10;""",
                """
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of a UNION in the code implementing view 'r' may grow without bound
                    2|DECLARE RECURSIVE VIEW R(x INT);
                    3|CREATE VIEW R AS SELECT x FROM E UNION SELECT x + 1 FROM R WHERE x < 10;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void recursiveViewBoundedInput() {
        // A temporal filter bounds the stream entering the recursion, but not the fixpoint:
        // the operators on the recursion itself are reported, and only silencing removes them
        this.assertUnboundedStateWarnings("""
                CREATE TABLE E(x INT, ts TIMESTAMP NOT NULL);
                CREATE LOCAL VIEW recent AS SELECT x FROM E WHERE ts >= NOW() - INTERVAL 1 HOUR;
                DECLARE RECURSIVE VIEW R(x INT);
                CREATE VIEW R AS SELECT x FROM recent UNION SELECT x + 1 FROM R WHERE x < 10;""",
                """
                (no input file): Unbounded state
                (no input file):4:1: warning: Unbounded state: The state of a UNION in the code implementing view 'r' may grow without bound
                    3|DECLARE RECURSIVE VIEW R(x INT);
                    4|CREATE VIEW R AS SELECT x FROM recent UNION SELECT x + 1 FROM R WHERE x < 10;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void mutualRecursionBoundedInput() {
        this.assertUnboundedStateWarnings("""
                CREATE TABLE E(x INT, ts TIMESTAMP NOT NULL);
                CREATE LOCAL VIEW recent AS SELECT x FROM E WHERE ts >= NOW() - INTERVAL 1 HOUR;
                DECLARE RECURSIVE VIEW A(x INT);
                DECLARE RECURSIVE VIEW B(x INT);
                CREATE VIEW A AS SELECT x FROM recent UNION SELECT x FROM B;
                CREATE VIEW B AS SELECT x + 1 AS x FROM A WHERE x < 10;""",
                """
                (no input file): Unbounded state
                (no input file):5:1: warning: Unbounded state: The state of a UNION in the code implementing view 'a' may grow without bound
                    5|CREATE VIEW A AS SELECT x FROM recent UNION SELECT x FROM B;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                    6|CREATE VIEW B AS SELECT x + 1 AS x FROM A WHERE x < 10;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void recursiveViewBoundedOperatorsBesideCycle() {
        // The MIN aggregate and the join depend only on the bounded stream that enters the
        // recursion, so they are not reported; the UNION on the recursion itself is
        this.assertUnboundedStateWarnings("""
                CREATE TABLE E(x INT, ts TIMESTAMP NOT NULL);
                CREATE LOCAL VIEW recent AS SELECT x FROM E WHERE ts >= NOW() - INTERVAL 1 HOUR;
                DECLARE RECURSIVE VIEW R(x INT);
                CREATE VIEW R AS
                SELECT x FROM recent WHERE x > (SELECT MIN(x) FROM recent)
                UNION SELECT x + 1 FROM R WHERE x < 10;""",
                """
                (no input file): Unbounded state
                (no input file):4:1: warning: Unbounded state: The state of a UNION in the code implementing view 'r' may grow without bound
                    4|CREATE VIEW R AS
                    5|SELECT x FROM recent WHERE x > (SELECT MIN(x) FROM recent)
                    6|UNION SELECT x + 1 FROM R WHERE x < 10;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void recursiveViewJoinsUnboundedTable() {
        // The join with table G brings an unbounded stream into the recursion and is reported
        // together with the UNION on the recursion itself
        this.assertUnboundedStateWarnings("""
                CREATE TABLE E(x INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE G(x INT, y INT);
                CREATE LOCAL VIEW recent AS SELECT x FROM E WHERE ts >= NOW() - INTERVAL 1 HOUR;
                DECLARE RECURSIVE VIEW R(x INT);
                CREATE VIEW R AS SELECT x FROM recent UNION SELECT G.y FROM R JOIN G ON R.x = G.x;""",
                """
                (no input file): Unbounded state
                (no input file):5:73: warning: Unbounded state: The state of a JOIN in the code implementing view 'r' may grow without bound
                    4|DECLARE RECURSIVE VIEW R(x INT);
                    5|CREATE VIEW R AS SELECT x FROM recent UNION SELECT G.y FROM R JOIN G ON R.x = G.x;
                                                                                              ^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:1: warning: Unbounded state: The state of a UNION in the code implementing view 'r' may grow without bound
                    4|DECLARE RECURSIVE VIEW R(x INT);
                    5|CREATE VIEW R AS SELECT x FROM recent UNION SELECT G.y FROM R JOIN G ON R.x = G.x;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                """);
    }

    /** A join of recent events with a table over its PRIMARY KEY, aggregated downstream */
    static final String JOIN_ON_PRIMARY_KEY = """
            CREATE TABLE events(id INT, customer INT, ts TIMESTAMP NOT NULL);
            CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
            CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
            CREATE VIEW V AS
            SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;""";

    /** The warnings for {@link #JOIN_ON_PRIMARY_KEY}: each recent event matches at most one
     * customer, so the join output is bounded like its event input and the aggregate downstream
     * is not reported; the join itself still retains the whole customers table */
    static final String JOIN_ON_PRIMARY_KEY_WARNINGS = """
            (no input file): Unbounded state
            (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
                               ^^^^^^^^^
                3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
            Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
            See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
            (no input file): Unbounded state
            (no input file):5:68: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                4|CREATE VIEW V AS
                5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                                                                     ^^^^^^^^^^^^^^^^^
            """;

    @Test
    public void joinOnPrimaryKey() {
        this.assertUnboundedStateWarnings(JOIN_ON_PRIMARY_KEY, JOIN_ON_PRIMARY_KEY_WARNINGS);
    }

    /** The Gen-2 engine keeps the key columns of an indexed input only in its index */
    @Test
    public void joinOnPrimaryKeyGen2() {
        this.assertUnboundedStateWarningsGen2(JOIN_ON_PRIMARY_KEY, JOIN_ON_PRIMARY_KEY_WARNINGS);
    }

    @Test
    public void joinOnNonKeyColumn() {
        // A join on a column that is not a key of customers can multiply the events,
        // so the aggregate downstream is reported as well
        this.assertUnboundedStateWarnings("""
                CREATE TABLE events(id INT, customer INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
                CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW V AS
                SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.region_id GROUP BY c.region;""",
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:68: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.region_id GROUP BY c.region;
                                                                                         ^^^^^^^^^^^^^^^^^^^^^^^^
                (no input file): Unbounded state
                (no input file):5:18: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.region_id GROUP BY c.region;
                                       ^^^^^^^^
                """);
    }

    @Test
    public void leftJoinOnPrimaryKey() {
        // A left join adds the unmatched left rows, which the bounded left input also bounds
        this.assertUnboundedStateWarnings("""
                CREATE TABLE events(id INT, customer INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
                CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW V AS
                SELECT c.region, COUNT(*) AS cnt FROM recent e LEFT JOIN customers c ON e.customer = c.id GROUP BY c.region;""",
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region_id INT, region VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:73: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e LEFT JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                                                                              ^^^^^^^^^^^^^^^^^
                """);
    }

    @Test
    public void joinOnWidenedVarcharKey() {
        // The join compares the VARCHAR(255) key cast to VARCHAR; the cast loses nothing,
        // so the key analysis still sees the key and the aggregate is not reported
        this.assertUnboundedStateWarnings("""
                CREATE TABLE events(id INT, customer VARCHAR, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id VARCHAR(255) NOT NULL PRIMARY KEY, region VARCHAR);
                CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW V AS
                SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;""",
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id VARCHAR(255) NOT NULL PRIMARY KEY, region VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:68: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                                                                         ^^^^^^^^^^^^^^^^^
                """);
    }

    @Test
    public void joinOnWidenedIntegerKey() {
        // An INT key cast to BIGINT keeps its value and its comparison
        this.assertUnboundedStateWarnings("""
                CREATE TABLE events(id INT, customer BIGINT, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region VARCHAR);
                CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW V AS
                SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;""",
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, region VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:68: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                                                                         ^^^^^^^^^^^^^^^^^
                """);
    }

    @Test
    public void joinOnCharKey() {
        // CHAR comparisons ignore trailing spaces, so the cast of the CHAR(10) key to VARCHAR
        // does not preserve the key and the aggregate downstream is reported
        this.assertUnboundedStateWarnings("""
                CREATE TABLE events(id INT, customer VARCHAR, ts TIMESTAMP NOT NULL);
                CREATE TABLE customers(id CHAR(10) NOT NULL PRIMARY KEY, region VARCHAR);
                CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW V AS
                SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;""",
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id CHAR(10) NOT NULL PRIMARY KEY, region VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE LOCAL VIEW recent AS SELECT * FROM events WHERE ts >= NOW() - INTERVAL 1 HOUR;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):5:68: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                                                                         ^^^^^^^^^^^^^^^^^
                (no input file): Unbounded state
                (no input file):5:18: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    4|CREATE VIEW V AS
                    5|SELECT c.region, COUNT(*) AS cnt FROM recent e JOIN customers c ON e.customer = c.id GROUP BY c.region;
                                       ^^^^^^^^
                """);
    }

    @Test
    public void primaryKey() {
        // The index of a table with a PRIMARY KEY grows with the table,
        // unless the declaration bounds the table size
        String program = """
                CREATE TABLE events(id INT, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, name VARCHAR)%s;
                CREATE VIEW V AS SELECT e.ts, c.name FROM events e JOIN customers c ON e.id = c.id;""";
        // Only the first warning explains how to silence them
        this.assertUnboundedStateWarnings(String.format(program, ""),
                """
                (no input file): Unbounded state
                (no input file):2:14: warning: Unbounded state: The index of table 'customers' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, name VARCHAR);
                                   ^^^^^^^^^
                    3|CREATE VIEW V AS SELECT e.ts, c.name FROM events e JOIN customers c ON e.id = c.id;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):3:72: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, name VARCHAR);
                    3|CREATE VIEW V AS SELECT e.ts, c.name FROM events e JOIN customers c ON e.id = c.id;
                                                                                             ^^^^^^^^^^^
                """);
        this.assertUnboundedStateWarnings(String.format(program, " WITH ('expected_size' = '1000')"),
                """
                (no input file): Unbounded state
                (no input file):3:72: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE customers(id INT NOT NULL PRIMARY KEY, name VARCHAR) WITH ('expected_size' = '1000');
                    3|CREATE VIEW V AS SELECT e.ts, c.name FROM events e JOIN customers c ON e.id = c.id;
                                                                                             ^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void chainAggregateById() {
        // One running value per group is still one per distinct id
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(id INT, x INT, flag BOOLEAN NOT NULL, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE VIEW V AS SELECT id, MAX(x) AS m FROM T GROUP BY id;""",
                """
                (no input file): Unbounded state
                (no input file):2:29: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    1|CREATE TABLE T(id INT, x INT, flag BOOLEAN NOT NULL, ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                    2|CREATE VIEW V AS SELECT id, MAX(x) AS m FROM T GROUP BY id;
                                                  ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void maxWithoutGroupBy() {
        // Unlike COUNT, MAX is not linear: to handle deletions it keeps the whole input
        this.assertUnboundedStateWarnings("""
                CREATE TABLE input(id BIGINT NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS SELECT MAX(id) AS m FROM input;""",
                """
                (no input file): Unbounded state
                (no input file):2:30: warning: Unbounded state: The state of an aggregate in the code implementing view 'output' may grow without bound
                    1|CREATE TABLE input(id BIGINT NOT NULL, ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                    2|CREATE VIEW output AS SELECT MAX(id) AS m FROM input;
                                                   ^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void groupByElevenBooleans() {
        // Eleven booleans admit 2048 groups, one doubling past MAX_KEY_VALUES
        this.assertUnboundedStateWarnings("""
                CREATE TABLE input(b0 BOOLEAN NOT NULL, b1 BOOLEAN NOT NULL, b2 BOOLEAN NOT NULL, b3 BOOLEAN NOT NULL,
                                   b4 BOOLEAN NOT NULL, b5 BOOLEAN NOT NULL, b6 BOOLEAN NOT NULL, b7 BOOLEAN NOT NULL,
                                   b8 BOOLEAN NOT NULL, b9 BOOLEAN NOT NULL, b10 BOOLEAN NOT NULL,
                                   ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS
                SELECT b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, COUNT(*) AS cnt
                FROM input GROUP BY b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10;""",
                """
                (no input file): Unbounded state
                (no input file):6:53: warning: Unbounded state: The state of an aggregate in the code implementing view 'output' may grow without bound
                    6|SELECT b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, COUNT(*) AS cnt
                                                                          ^^^^^^^^
                    7|FROM input GROUP BY b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void groupByManyBooleans() {
        // Seven nullable booleans allow 3^7 = 2187 groups, more than the bound the analysis accepts
        this.assertUnboundedStateWarnings("""
                CREATE TABLE input(b0 BOOLEAN, b1 BOOLEAN, b2 BOOLEAN, b3 BOOLEAN, b4 BOOLEAN, b5 BOOLEAN, b6 BOOLEAN,
                                   ts TIMESTAMP LATENESS INTERVAL 10 DAYS);
                CREATE VIEW output AS
                SELECT b0, b1, b2, b3, b4, b5, b6, COUNT(*) AS cnt FROM input GROUP BY b0, b1, b2, b3, b4, b5, b6;""",
                """
                (no input file): Unbounded state
                (no input file):4:36: warning: Unbounded state: The state of an aggregate in the code implementing view 'output' may grow without bound
                    3|CREATE VIEW output AS
                    4|SELECT b0, b1, b2, b3, b4, b5, b6, COUNT(*) AS cnt FROM input GROUP BY b0, b1, b2, b3, b4, b5, b6;
                                                         ^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void limitThenAggregate() {
        // ORDER BY x LIMIT 5 outputs at most five rows, so the aggregate over them has a
        // bounded input and is not reported; the top-k itself still retains the whole input
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(x INT, y INT, flag BOOLEAN NOT NULL) WITH ('append_only' = 'true');
                CREATE LOCAL VIEW top AS SELECT * FROM T ORDER BY x LIMIT 5;
                CREATE VIEW V AS SELECT x, MAX(y) AS m FROM top GROUP BY x;""",
                """
                (no input file): Unbounded state
                (no input file):2:1: warning: Unbounded state: The state of an ORDER BY with LIMIT in the code implementing view 'top' may grow without bound
                    2|CREATE LOCAL VIEW top AS SELECT * FROM T ORDER BY x LIMIT 5;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                    3|CREATE VIEW V AS SELECT x, MAX(y) AS m FROM top GROUP BY x;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void topKPerBoolean() {
        // Three rows per value of a boolean partition key: a bounded output
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(x INT, y INT, flag BOOLEAN NOT NULL) WITH ('append_only' = 'true');
                CREATE LOCAL VIEW top AS
                SELECT * FROM (SELECT x, y, flag, ROW_NUMBER() OVER (PARTITION BY flag ORDER BY y) AS rn FROM T) WHERE rn <= 3;
                CREATE VIEW V AS SELECT x, MAX(y) AS m FROM top GROUP BY x;""",
                """
                (no input file): Unbounded state
                (no input file):3:35: warning: Unbounded state: The state of a window function in the code implementing view 'top' may grow without bound
                    3|SELECT * FROM (SELECT x, y, flag, ROW_NUMBER() OVER (PARTITION BY flag ORDER BY y) AS rn FROM T) WHERE rn <= 3;
                                                        ^^^^^^^^^^^^
                    4|CREATE VIEW V AS SELECT x, MAX(y) AS m FROM top GROUP BY x;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void topKPerInteger() {
        // Three rows per value of an integer partition key: as many rows as there are keys
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(x INT, y INT, flag BOOLEAN NOT NULL) WITH ('append_only' = 'true');
                CREATE LOCAL VIEW top AS
                SELECT * FROM (SELECT x, y, flag, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM T) WHERE rn <= 3;
                CREATE VIEW V AS SELECT flag, MAX(y) AS m FROM top GROUP BY flag;""",
                """
                (no input file): Unbounded state
                (no input file):3:35: warning: Unbounded state: The state of a window function in the code implementing view 'top' may grow without bound
                    3|SELECT * FROM (SELECT x, y, flag, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM T) WHERE rn <= 3;
                                                        ^^^^^^^^^^^^
                    4|CREATE VIEW V AS SELECT flag, MAX(y) AS m FROM top GROUP BY flag;
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):4:31: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    3|SELECT * FROM (SELECT x, y, flag, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM T) WHERE rn <= 3;
                    4|CREATE VIEW V AS SELECT flag, MAX(y) AS m FROM top GROUP BY flag;
                                                    ^^^^^^
                """);
    }

    @Test
    public void orderByLimit() {
        this.assertUnboundedStateWarnings(TABLES + "CREATE VIEW V AS SELECT * FROM T ORDER BY x LIMIT 5;",
                """
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of an ORDER BY with LIMIT in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT, y INT);
                    3|CREATE VIEW V AS SELECT * FROM T ORDER BY x LIMIT 5;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void distinct() {
        this.assertUnboundedStateWarnings(TABLES + "CREATE VIEW V AS SELECT DISTINCT x FROM T;",
                """
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of a DISTINCT in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT, y INT);
                    3|CREATE VIEW V AS SELECT DISTINCT x FROM T;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void windowFunction() {
        this.assertUnboundedStateWarnings(TABLES + """
                CREATE VIEW V AS SELECT * FROM (SELECT x, y, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM T) WHERE rn <= 2;""",
                """
                (no input file): Unbounded state
                (no input file):3:46: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT, y INT);
                    3|CREATE VIEW V AS SELECT * FROM (SELECT x, y, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM T) WHERE rn <= 2;
                                                                   ^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void lagPartitionedByLatenessColumn() {
        // The traces of a LAG grow with its input: only a waterline of the first ORDER BY
        // column bounds them
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE VIEW V AS SELECT ts, x, LAG(x) OVER (PARTITION BY ts ORDER BY x) AS prev FROM T;""",
                """
                (no input file): Unbounded state
                (no input file):2:32: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    1|CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                    2|CREATE VIEW V AS SELECT ts, x, LAG(x) OVER (PARTITION BY ts ORDER BY x) AS prev FROM T;
                                                     ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void lagOverAggregateGroupedByLatenessColumn() {
        // A RetainKeys bounds the state of the aggregate, but not its output, which has a row for
        // every group; the LAG keeps every row of its input
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE LOCAL VIEW A AS SELECT ts, SUM(x) AS s FROM T GROUP BY ts;
                CREATE VIEW V AS SELECT ts, s, LAG(s) OVER (PARTITION BY ts ORDER BY s) AS prev FROM A;""",
                """
                (no input file): Unbounded state
                (no input file):3:32: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    2|CREATE LOCAL VIEW A AS SELECT ts, SUM(x) AS s FROM T GROUP BY ts;
                    3|CREATE VIEW V AS SELECT ts, s, LAG(s) OVER (PARTITION BY ts ORDER BY s) AS prev FROM A;
                                                     ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE LOCAL VIEW A AS SELECT window_start AS ws, SUM(x) AS s FROM TABLE(TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL 1 HOUR)) GROUP BY window_start;
                CREATE VIEW V AS SELECT ws, s, LAG(s) OVER (PARTITION BY ws ORDER BY s) AS prev FROM A;""",
                """
                (no input file): Unbounded state
                (no input file):3:32: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    2|CREATE LOCAL VIEW A AS SELECT window_start AS ws, SUM(x) AS s FROM TABLE(TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL 1 HOUR)) GROUP BY window_start;
                    3|CREATE VIEW V AS SELECT ws, s, LAG(s) OVER (PARTITION BY ws ORDER BY s) AS prev FROM A;
                                                     ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void starJoinOfWindowAggregates() {
        // Three window aggregates compile to a star join of the rows and three rolling
        // aggregates.  The waterline of ts bounds each input of the star join
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(k INT NOT NULL, ts INT NOT NULL LATENESS 10, v INT NOT NULL);
                CREATE VIEW V AS SELECT k, ts, v,
                    SUM(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s5,
                    SUM(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 20 PRECEDING AND CURRENT ROW) AS s20,
                    SUM(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 50 PRECEDING AND CURRENT ROW) AS s50
                FROM T;""");
    }

    @Test
    public void starJoinOfAggregatesGroupedByLatenessColumn() {
        // The star join reads the aggregates through noop operators, which carry the streams
        // that the RetainKeys of the aggregates prune
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT, y INT);
                CREATE VIEW V AS SELECT ts, MIN(x) AS lo, MAX(y) AS hi, SUM(x) AS s FROM T GROUP BY ts;""");
    }

    @Test
    public void joinOverAggregateGroupedByLatenessColumn() {
        // A RetainKeys bounds the state of the aggregate, but not its output, which has a row for
        // every group; the join keeps every row of A, since s has no waterline
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, x INT);
                CREATE TABLE B(s INT, y INT) WITH ('expected_size' = '100');
                CREATE LOCAL VIEW A AS SELECT ts, SUM(x) AS s FROM T GROUP BY ts;
                CREATE VIEW W AS SELECT A.ts, B.y FROM A JOIN B ON A.s = B.s;""",
                """
                (no input file): Unbounded state
                (no input file):4:52: warning: Unbounded state: The state of a JOIN in the code implementing view 'w' may grow without bound
                    3|CREATE LOCAL VIEW A AS SELECT ts, SUM(x) AS s FROM T GROUP BY ts;
                    4|CREATE VIEW W AS SELECT A.ts, B.y FROM A JOIN B ON A.s = B.s;
                                                                         ^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void lagOverTemporalFilter() {
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL, x INT);
                CREATE VIEW V AS SELECT ts, x, LAG(x) OVER (PARTITION BY ts ORDER BY x) AS prev
                FROM T WHERE ts >= NOW() - INTERVAL 1 HOUR;""");
    }

    @Test
    public void lagOrderedByLatenessColumn() {
        // The waterline of the first ORDER BY column bounds the traces of LAG and LEAD
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, k INT, x INT);
                CREATE VIEW V AS SELECT ts, k, x,
                LAG(x) OVER (PARTITION BY k ORDER BY ts) AS prev_x,
                LEAD(x, 2) OVER (PARTITION BY k ORDER BY ts) AS next_x FROM T;""");
    }

    @Test
    public void lagOrderedByLatenessColumnDescending() {
        // In descending order the rows that can still change come first, so the waterline
        // does not bound the traces
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, k INT, x INT);
                CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts DESC) AS prev FROM T;""",
                """
                (no input file): Unbounded state
                (no input file):2:35: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    1|CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, k INT, x INT);
                    2|CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts DESC) AS prev FROM T;
                                                        ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void lagOrderedByNullableLatenessColumn() {
        // NULL values are never late and sort first in ascending order, next to the oldest
        // rows, so the waterline does not bound the traces.  The warning says so when only the
        // NULL order keeps the waterline from bounding them
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOUR, k INT, x INT);
                CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts) AS prev FROM T;""",
                """
                (no input file): Unbounded state
                (no input file):2:35: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound, because the first ORDER BY column is nullable and NULL values sort first; with NULLS LAST or a NOT NULL column the state is bounded
                    1|CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOUR, k INT, x INT);
                    2|CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts) AS prev FROM T;
                                                        ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
        // With NULLS LAST the NULL values sort after the rows at or above the waterline
        this.assertNoUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOUR, k INT, x INT);
                CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts NULLS LAST) AS prev FROM T;""");
        // In descending order NULLS LAST does not bound the state, so the warning does not suggest it
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOUR, k INT, x INT);
                CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts DESC NULLS FIRST) AS prev FROM T;""",
                """
                (no input file): Unbounded state
                (no input file):2:35: warning: Unbounded state: The state of a window function in the code implementing view 'v' may grow without bound
                    1|CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOUR, k INT, x INT);
                    2|CREATE VIEW V AS SELECT ts, k, x, LAG(x) OVER (PARTITION BY k ORDER BY ts DESC NULLS FIRST) AS prev FROM T;
                                                        ^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void joinOfAggregateOutput() {
        // Issue 8121.  Table B has no LATENESS, so the join keeps each row of the aggregate
        // output; the GC operator of the aggregate output does not bound the state of the join
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts BIGINT NOT NULL LATENESS 10, x INT);
                CREATE TABLE B(k BIGINT, y INT);
                CREATE LOCAL VIEW A AS SELECT ts, COUNT(*) AS c FROM T GROUP BY ts;
                CREATE VIEW V AS SELECT A.ts, A.c, B.y FROM A JOIN B ON A.ts = B.k;""",
                """
                (no input file): Unbounded state
                (no input file):4:57: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    3|CREATE LOCAL VIEW A AS SELECT ts, COUNT(*) AS c FROM T GROUP BY ts;
                    4|CREATE VIEW V AS SELECT A.ts, A.c, B.y FROM A JOIN B ON A.ts = B.k;
                                                                              ^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }

    @Test
    public void sessionKeepsItsInput() {
        // SESSION is built on a LAG partitioned by the session key and ordered by ts, an
        // aggregate of the bounds of each session, and a join.  The waterline of ts bounds the
        // state of the LAG, but the aggregate and the join keep every row; the warnings point at
        // the SESSION call
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, k INT);
                CREATE VIEW V AS SELECT * FROM
                TABLE(SESSION(TABLE T, DESCRIPTOR(ts), DESCRIPTOR(k), INTERVAL 10 MINUTES));""",
                """
                (no input file): Unbounded state
                (no input file):3:7: warning: Unbounded state: The state of an aggregate in the code implementing view 'v' may grow without bound
                    2|CREATE VIEW V AS SELECT * FROM
                    3|TABLE(SESSION(TABLE T, DESCRIPTOR(ts), DESCRIPTOR(k), INTERVAL 10 MINUTES));
                            ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):3:7: warning: Unbounded state: The state of a JOIN in the code implementing view 'v' may grow without bound
                    2|CREATE VIEW V AS SELECT * FROM
                    3|TABLE(SESSION(TABLE T, DESCRIPTOR(ts), DESCRIPTOR(k), INTERVAL 10 MINUTES));
                            ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                """);
    }

    @Test
    public void except() {
        // EXCEPT applies DISTINCT to both inputs; the two identical warnings are reported once
        this.assertUnboundedStateWarnings("""
                CREATE TABLE T(x INT) WITH ('append_only' = 'true');
                CREATE TABLE S(x INT);
                CREATE VIEW V AS SELECT x FROM T EXCEPT SELECT x FROM S;""",
                """
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of a DISTINCT in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT);
                    3|CREATE VIEW V AS SELECT x FROM T EXCEPT SELECT x FROM S;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of an EXCEPT in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT);
                    3|CREATE VIEW V AS SELECT x FROM T EXCEPT SELECT x FROM S;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                """);
    }

    @Test
    public void exceptAll() {
        this.assertUnboundedStateWarnings(TABLES + "CREATE VIEW V AS SELECT x FROM T EXCEPT ALL SELECT x FROM S;",
                """
                (no input file): Unbounded state
                (no input file):3:1: warning: Unbounded state: The state of an EXCEPT ALL in the code implementing view 'v' may grow without bound
                    2|CREATE TABLE S(x INT, y INT);
                    3|CREATE VIEW V AS SELECT x FROM T EXCEPT ALL SELECT x FROM S;
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON
                See https://docs.feldera.com/sql/streaming#unbounded-state-warnings
                """);
    }
}
