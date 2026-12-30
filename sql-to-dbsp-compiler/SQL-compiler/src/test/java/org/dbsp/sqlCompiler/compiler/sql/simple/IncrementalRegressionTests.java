package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPControlledKeyFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainKeysOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainNValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceTableOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuit;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitDispatcher;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariantExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU64Literal;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeTypedBox;
import org.junit.Assert;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** Regression tests that executed in incremental mode */
public class IncrementalRegressionTests extends SqlIoTest {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.throwOnError = false;
        options.languageOptions.incrementalize = true;
        options.languageOptions.optimizationLevel = 2;
        // This will make the generated code use SourceSet operators:
        // options.ioOptions.emitHandles = false;
        // Without the following flag ORDER BY causes failures
        options.languageOptions.ignoreOrderBy = true;
        return options;
    }

    @Test
    public void issue3941() {
        String sql = """
                create table P(cik integer, pts integer);
                CREATE VIEW V AS SELECT
                  lead(pts) OVER (PARTITION BY cik ORDER BY pts ASC),
                  COUNT(*) OVER (ORDER BY cik RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS sk_companyid,
                  lead(pts) OVER (PARTITION BY cik % 2 ORDER BY pts ASC)
                FROM P;""";
        this.getCCS(sql);
    }

    @Test
    public void issue4447() {
        var ccs = this.getCCS("""
            CREATE TABLE TT(id INT, pid INT);
            CREATE VIEW V AS SELECT ARRAY_AGG(id ORDER BY pid) FROM TT;""");
        ccs.step("INSERT INTO TT VALUES(10, 10);", """
                 array  | weight
                ----------------
                 { 10 } | 1""");
        ccs.step("INSERT INTO TT VALUES(5, 5);", """
                 array  | weight
                ----------------
                 { 10 } | -1
                 { 5, 10 } | 1""");
    }

    @Test
    public void internalIssue143() {
        this.compileRustTestCase("""
                CREATE TABLE T(x INT);
                CREATE VIEW V as SELECT x as "timestamp" FROM T;
                LATENESS trades."timestamp" INTERVAL 1 HOUR;""");
    }

    @Test
    public void issue3164() {
        this.getCCS("""
             CREATE TABLE T(x INTEGER LATENESS 10);
             CREATE VIEW V AS SELECT MAP['x', x] FROM T;""");
    }

    @Test
    public void issue3126() {
        this.getCCS("CREATE VIEW e AS SELECT * FROM error_view;");
    }

    @Test
    public void issue3125() {
        this.getCCS("""
                CREATE TABLE purchase0 (
                   customer_id INT,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOURS,
                   amount BIGINT
                );
                
                CREATE TABLE purchase1 (
                   customer_id INT,
                   ts TIMESTAMP NOT NULL,
                   amount BIGINT
                );
                
                CREATE MATERIALIZED VIEW late_records AS (SELECT * FROM purchase1 EXCEPT SELECT * FROM purchase0);""");
    }

    @Test
    public void issue3145() {
        this.compileRustTestCase("""
                CREATE TABLE array_tbl(
                id INT,
                c1 INT ARRAY NOT NULL,
                c2 INT ARRAY,
                c3 MAP<VARCHAR, INT> ARRAY);
                CREATE MATERIALIZED VIEW max_emp AS SELECT
                MAX(c1) AS max FROM array_tbl WHERE FALSE;""");
    }

    @Test
    public void issue3153() {
        this.compileRustTestCase("""
                CREATE TABLE timestamp_tbl(
                c1 TIMESTAMP NOT NULL,
                c2 TIMESTAMP);
                CREATE LOCAL VIEW atbl_long_interval AS SELECT
                (c1 - c2)MONTH AS months
                FROM timestamp_tbl;
                CREATE MATERIALIZED VIEW v AS SELECT
                CAST(months AS VARCHAR) AS res
                FROM atbl_long_interval;""");
    }

    @Test
    public void issue3119() {
        this.compileRustTestCase("""
                CREATE TABLE row_tbl(id INT, c1 INT NOT NULL, c2 VARCHAR, c3 VARCHAR);
                CREATE MATERIALIZED VIEW v_max AS SELECT
                MAX(ROW(c1, c2, c3)) AS c1
                FROM row_tbl;""");
    }

    @Test
    public void wrongLateness() {
        this.statementsFailingInCompilation("""
                create table t (
                    x BIGINT NOT NULL LATENESS INTERVAL 5 MINUTES
                );
                create view v as select * from t;""",
                "Cannot apply '-' to arguments of type '<BIGINT> - <INTERVAL MINUTE>'");
        this.statementsFailingInCompilation("""
                create table t (
                    x VARCHAR NOT NULL LATENESS 5.0
                );
                create view v as select * from t;""",
                "Cannot subtract 5.0 from column 'x' of type VARCHAR");
    }

    @Test
    public void issue2881() {
        String sql = """
                CREATE TABLE transactions (
                    transaction_id INT NOT NULL PRIMARY KEY,
                    transaction_timestamp TIMESTAMP NOT NULL LATENESS INTERVAL 1 WEEK,
                    account_id INT NOT NULL,
                    amount DECIMAL(10, 2) NOT NULL
                );
                
                CREATE VIEW weekly_financial_final
                WITH ('emit_final' = 'week')
                AS SELECT
                    TIMESTAMP_TRUNC(transaction_timestamp, WEEK) as week,
                    account_id,
                    SUM(amount) AS weekly_balance
                FROM
                    transactions
                GROUP BY
                    TIMESTAMP_TRUNC(transaction_timestamp, WEEK), account_id;""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue2822() {
        String sql = """
                CREATE TABLE purchase (
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOURS,
                   amount BIGINT
                );
                
                CREATE MATERIALIZED VIEW daily_total
                WITH ('emit_final' = 'd') AS SELECT
                    TIMESTAMP_TRUNC(ts, DAY) as d,
                    SUM(amount) AS total
                FROM purchase
                GROUP BY TIMESTAMP_TRUNC(ts, DAY);""";
        var ccs = this.getCCS(sql);
        ccs.step("""
                -- Waterline is now 2020-01-01
                INSERT INTO purchase VALUES('2020-01-01 00:00:01', 10);
                INSERT INTO purchase VALUES('2020-01-01 01:00:00', 20);""", """
                  d | sum | weight
                 -----------------""");
        ccs.step("""                                
                -- Waterline still at 2020-01-01 due to lateness
                INSERT INTO purchase VALUES('2020-01-02 00:10:00', 15);""", """ 
                 d | sum | weight
                ------------------""");
        ccs.step("""
                -- Waterline moves to 2020-01-02
                INSERT INTO purchase VALUES('2020-01-02 02:00:00', 65);""", """
                 d | sum | weight
                ------------------
                2020-01-01 00:00:00 | 30 | 1""");
    }

    @Test
    public void issue2584() {
        String sql = """
                create table t (
                    x int,
                    ts timestamp
                );
                
                create view v as
                select *
                from t
                where x = 5 and ts > now();""";
        var ccs = this.getCCS(sql);
        CircuitVisitor visitor = new CircuitVisitor(ccs.compiler) {
            int window = 0;

            @Override
            public void postorder(DBSPWindowOperator operator) {
                this.window++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.window);
            }
        };
        ccs.visit(visitor);
    }

    @Test
    public void issue2530() {
        String sql = """
                create table r(
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create table l (
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create view v as
                select
                    l.id as id,
                    l.ts as lts,
                    r.ts as rts
                from
                    l left asof join r
                    MATCH_CONDITION (r.ts <= l.ts)
                ON
                    l.id = r.id;

                CREATE VIEW agg1 as
                SELECT
                    MAX(id)
                FROM
                    v
                GROUP BY lts;""";
        var ccs = this.getCCS(sql);
        CircuitVisitor visitor = new CircuitVisitor(ccs.compiler) {
            int integrateTraceKeys = 0;
            int integrateTraceValues = 0;
            int integrateTraceValuesLastN = 0;

            @Override
            public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) {
                this.integrateTraceKeys++;
            }

            @Override
            public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) {
                this.integrateTraceValues++;
            }

            @Override
            public void postorder(DBSPIntegrateTraceRetainNValuesOperator operator) {
                this.integrateTraceValuesLastN++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(2, this.integrateTraceKeys);
                Assert.assertEquals(1, this.integrateTraceValues);
                Assert.assertEquals(1, this.integrateTraceValuesLastN);
            }
        };
        ccs.visit(visitor);
    }

    @Test
    public void asofDeterministicCircuit() {
        // Compiling a program twice must give the same circuit and the same Rust code.
        // For each ASOF join with bounded state the compiler adds two operators that
        // discard old rows from the join inputs: an IntegrateTraceRetainValues operator
        // for the left input and an IntegrateTraceRetainNValues operator for the right input.
        // LowerAsof sets their position in the circuit with extra dependency edges on the join.
        // The order of these edges was different from one compilation to the next,
        // thus the two operators changed places.
        // One compilation shows only one of the possible orders, so compile many times.
        String sql = """
                create table l1 (
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create table r1 (
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create table l2 (
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create table r2 (
                    id BIGINT NOT NULL,
                    ts timestamp NOT NULL LATENESS INTERVAL 0 days
                );

                create view v1 as
                select l1.id as id, l1.ts as lts, r1.ts as rts
                from l1 left asof join r1
                    MATCH_CONDITION (r1.ts <= l1.ts)
                ON l1.id = r1.id;

                create view v2 as
                select l2.id as id, l2.ts as lts, r2.ts as rts
                from l2 left asof join r2
                    MATCH_CONDITION (r2.ts <= l2.ts)
                ON l2.id = r2.id;""";
        Set<String> circuits = new HashSet<>();
        for (int i = 0; i < 30; i++) {
            var cc = this.getCC(sql);
            StringBuilder operators = new StringBuilder();
            cc.visit(new CircuitVisitor(cc.compiler) {
                @Override
                public void postorder(DBSPOperator operator) {
                    operators.append(operator.getClass().getSimpleName()).append("\n");
                }
            });
            circuits.add(operators.toString());
        }
        // The Rust code contains operator ids, which are different for each compilation
        // in the same JVM. Thus compare the sequence of operators, not the Rust code.
        Assert.assertEquals(1, circuits.size());
        String operators = circuits.iterator().next();
        Assert.assertTrue(operators.contains(DBSPIntegrateTraceRetainValuesOperator.class.getSimpleName()));
        Assert.assertTrue(operators.contains(DBSPIntegrateTraceRetainNValuesOperator.class.getSimpleName()));
    }

    @Test
    public void issue2502() {
        // Generates DBSPPartitionedRollingAggregateWithWaterlineOperator
        String sql = """
                CREATE TABLE customer (
                    id BIGINT NOT NULL,
                    name varchar,
                    state VARCHAR,
                    ts TIMESTAMP LATENESS INTERVAL 7 DAYS
                );

                -- Credit card transactions.
                CREATE TABLE transaction (
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 10 MINUTES,
                    amt DOUBLE,
                    customer_id BIGINT NOT NULL,
                    cc_num BIGINT NOT NULL,
                    state VARCHAR
                );

                CREATE LOCAL VIEW enriched_transaction AS
                SELECT
                    transaction.*,
                    CASE
                        WHEN transaction.state = customer.state THEN FALSE ELSE TRUE
                    END AS out_of_state
                FROM
                    transaction LEFT ASOF JOIN customer
                    MATCH_CONDITION ( transaction.ts >= customer.ts )
                    ON transaction.customer_id = customer.id;

                CREATE LOCAL VIEW transaction_with_history AS
                SELECT
                    *,
                    COUNT(case when out_of_state then 1 else 0 end) OVER window_30_day as out_of_state_count
                FROM
                    enriched_transaction
                WINDOW window_30_day AS (PARTITION BY customer_id ORDER BY ts RANGE BETWEEN INTERVAL 30 DAYS PRECEDING AND CURRENT ROW);

                CREATE LOCAL VIEW red_transactions AS
                SELECT
                    *
                FROM
                    transaction_with_history
                WHERE
                    out_of_state AND out_of_state_count < 5;

                CREATE LOCAL VIEW green_transactions AS
                SELECT
                    *
                FROM
                    transaction_with_history
                WHERE
                    (NOT out_of_state) OR out_of_state_count >= 5;

                CREATE VIEW user_stats AS
                SELECT
                        customer_id,
                        SUM(red_amt) as red_amt,
                        SUM(green_amt) as green_amt,
                        SUM(amt) as total_amt
                FROM (
                    SELECT customer_id, 0.0 as amt, 0.0 as green_amt, amt as red_amt FROM red_transactions
                    UNION ALL
                    SELECT customer_id, 0.0 as amt, amt as green_amt, 0.0 as red_amt FROM green_transactions
                    UNION ALL
                    SELECT customer_id, amt, 0.0 as green_amt, 0.0 as red_amt FROM transaction
                ) AS combined_tables
                GROUP BY customer_id;""";
        var ccs = this.getCCS(sql);
        ccs.step("""
                INSERT INTO TRANSACTION VALUES ('2024-01-01 00:00:00', 1, 0, 10, 'ca');
                INSERT INTO CUSTOMER VALUES (0, 'a', 'ca', '2024-01-01 00:00:00');""", """
                  customer_id | red_amd | green_amt | total_amt | weight
                 --------------------------------------------------------
                            0 |       0 |         1 |         1 | 1""");
    }

    @Test
    public void issue2514() {
        String sql = """
                CREATE TABLE transaction (
                    ts TIMESTAMP LATENESS INTERVAL 1 DAYS,
                    amt DOUBLE,
                    customer_id BIGINT NOT NULL,
                    state VARCHAR
                );

                CREATE MATERIALIZED VIEW red_transactions AS
                SELECT
                    *
                FROM
                    transaction
                WHERE
                    state = 'CA';""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue2517() {
        String sql = """
                CREATE TABLE transaction (
                    ts TIMESTAMP LATENESS INTERVAL 1 DAYS,
                    state VARCHAR
                ) with ('materialized' = 'true');

                CREATE MATERIALIZED VIEW red_transactions AS
                SELECT
                    *
                FROM
                    transaction;""";
        CompilerCircuitStream ccs = this.getCCS(sql);
        ccs.step("insert into transaction values (NULL, 'CA');", """
                 ts | state | weight
                ---------------------
                    | CA| 1""");
        ccs.step("insert into transaction values (NULL, 'WA');", """
                 ts | state | weight
                ---------------------
                    | WA| 1""");
    }

    @Test
    public void testControl() {
        // Test using a control table to save changes from a query
        String query = """
                CREATE TABLE T(COL1 INT, COL2 BIGINT);
                create table control (id int);

                CREATE LOCAL VIEW test  AS
                SELECT
                    COL1,
                    COUNT(*),
                    SUM(COL2)
                FROM T
                GROUP BY T.COL1;

                CREATE VIEW output as
                select * from
                test where exists (select 1 from control);""";
        this.compileRustTestCase(query);
    }

    @Test
    public void issue2243() {
        String sql = """
                CREATE TABLE CUSTOMER (cc_num bigint not null, ts timestamp lateness interval 0 day);
                CREATE TABLE TRANSACTION (cc_num bigint not null, ts timestamp lateness interval 0 day);

                CREATE VIEW V AS
                SELECT t.*
                FROM
                transaction as t JOIN customer as c
                ON
                    t.cc_num = c.cc_num
                WHERE
                    t.ts <= c.ts and t.ts + INTERVAL 7 DAY >= c.ts;

                create view V2 as
                select SUM(5) from v group by ts;""";
        CompilerCircuitStream ccs = this.getCCS(sql);
        CircuitVisitor visitor = new CircuitVisitor(ccs.compiler) {
            int integrateTraceKeys = 0;
            int integrateTraceValues = 0;

            @Override
            public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) {
                this.integrateTraceKeys++;
            }

            @Override
            public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) {
                this.integrateTraceValues++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.integrateTraceKeys);
                Assert.assertEquals(2, this.integrateTraceValues);
            }
        };
        InnerVisitor findBoolCasts = new InnerVisitor(ccs.compiler) {
            int unsafeBoolCasts = 0;

            @Override
            public void postorder(DBSPCastExpression expression) {
                if (!expression.getType().mayBeNull &&
                        expression.getType().is(DBSPTypeBool.class) &&
                        expression.source.getType().mayBeNull)
                    unsafeBoolCasts++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(0, this.unsafeBoolCasts);
            }
        };
        ccs.visit(visitor);
        ccs.visit(findBoolCasts.getCircuitVisitor(false));
    }

    @Test
    public void issue2242() {
        String sql = """
                create table TRANSACTION (
                    cc_num bigint,
                    unix_time timestamp,
                    id bigint
                );

                CREATE VIEW TRANSACTION_MONTHLY_AGGREGATE AS
                select cc_num, window_start as month_start, COUNT(*) num_transactions from TABLE(
                  TUMBLE(
                    TABLE transaction,
                    DESCRIPTOR(unix_time),
                    INTERVAL 1 MONTH))
                GROUP BY cc_num, window_start;
                """;
        this.statementsFailingInCompilation(sql, "Tumbling window intervals must be 'short'");
    }

    @Test
    public void issue2039() {
        String sql = """
                CREATE TABLE transactions (
                    id INT NOT NULL PRIMARY KEY,
                    ts TIMESTAMP LATENESS INTERVAL 0 HOURS,
                    user_id INT,
                    AMOUNT DECIMAL
                );""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue2043() {
        String sql =
                """
                CREATE TABLE transactions (
                    id INT NOT NULL PRIMARY KEY,
                    ts TIMESTAMP LATENESS INTERVAL 0 SECONDS,
                    user_id INT,
                    AMOUNT DECIMAL
                ) with ('materialized' = 'true');

                CREATE MATERIALIZED VIEW window_computation AS SELECT
                    user_id,
                    COUNT(*) AS transaction_count_by_user
                    FROM transactions
                    WHERE ts > NOW() - INTERVAL 1 DAY and ts <= NOW()
                    GROUP BY user_id;""";
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue2018() {
        String sql = """
                CREATE TABLE customer (
                    c_id INT NOT NULL,
                    c_d_id INT NOT NULL,
                    c_w_id INT NOT NULL,
                    c_first VARCHAR(16),
                    c_middle CHAR(2),
                    c_last VARCHAR(16),
                    c_street_1 VARCHAR(20),
                    c_street_2 VARCHAR(20),
                    c_city VARCHAR(20),
                    c_state CHAR(2),
                    c_zip CHAR(9),
                    c_phone CHAR(16),
                    c_since TIMESTAMP,
                    c_credit CHAR(2),
                    c_credit_lim DECIMAL(12,2),
                    c_discount DECIMAL(4,4),
                    c_balance DECIMAL(12,2),
                    c_ytd_payment DECIMAL(12,2),
                    c_payment_cnt INT,
                    c_delivery_cnt INT,
                    c_data VARCHAR(500),
                    PRIMARY KEY (c_w_id, c_d_id, c_id),
                    FOREIGN KEY (c_w_id, c_d_id) REFERENCES district(d_w_id, d_id)
                );

                CREATE TABLE transaction_parameters (
                    txn_id INT NOT NULL PRIMARY KEY,
                    w_id INT,
                    d_id INT,
                    c_id INT,
                    c_w_id INT,
                    c_d_id INT,
                    c_last VARCHAR(20), -- TODO check
                    h_amount DECIMAL(5,2),
                    h_date TIMESTAMP,
                    datetime_ TIMESTAMP
                );

                -- incremental fails with this query present
                CREATE VIEW cust_enum AS
                SELECT c.c_first, c.c_middle, c.c_id,
                    c.c_street_1, c.c_street_2, c.c_city, c.c_state, c.c_zip,
                    c.c_phone, c.c_credit, c.c_credit_lim,
                    c.c_discount, c.c_balance, c.c_since
                FROM customer AS c,
                     transaction_parameters AS t
                WHERE c.c_last = t.c_last
                  AND c.c_d_id = t.c_d_id
                  AND c.c_w_id = t.c_w_id
                ORDER BY c_first;

                CREATE VIEW cust_agg AS
                SELECT ARRAY_AGG(c_id ORDER BY c_first) AS cust_array
                FROM (SELECT c.c_id, c.c_first
                      FROM customer AS c,
                          transaction_parameters AS t
                      WHERE c.c_last = t.c_last
                        AND c.c_d_id = t.c_d_id
                        AND c.c_w_id = t.c_w_id
                      ORDER BY c_first);

                CREATE VIEW cust_med AS
                SELECT c.c_first, c.c_middle, c.c_id,
                    c.c_street_1, c.c_street_2, c.c_city, c.c_state, c.c_zip,
                    c.c_phone, c.c_credit, c.c_credit_lim,
                    c.c_discount, c.c_balance, c.c_since
                FROM customer as c,
                     cust_agg as a,
                     transaction_parameters as t
                WHERE c.c_id = a.cust_array[(ARRAY_LENGTH(a.cust_array) / 2) + 1];
                """;
        this.compileRustTestCase(sql);
    }

    @Test
    public void issue3621() {
        this.getCCS("""
                DECLARE RECURSIVE VIEW rv1(x VARCHAR NULL);
                CREATE MATERIALIZED VIEW rv1 AS SELECT null as x;
                
                DECLARE RECURSIVE VIEW rv2(x VARCHAR);
                CREATE MATERIALIZED VIEW rv2 AS SELECT null as x;
                
                DECLARE RECURSIVE VIEW rv3(x VARCHAR);
                CREATE MATERIALIZED VIEW rv3 AS SELECT CAST('foo' as varchar) as x;
                
                DECLARE RECURSIVE VIEW rv4(x VARCHAR NULL);
                CREATE MATERIALIZED VIEW rv4 AS SELECT CAST('foo' as varchar) as x;
                
                DECLARE RECURSIVE VIEW rv5(x VARCHAR NOT NULL);
                CREATE MATERIALIZED VIEW rv5 AS SELECT CAST('foo' as varchar) as x;
                
                DECLARE RECURSIVE VIEW rv6(x VARCHAR);
                CREATE MATERIALIZED VIEW rv6 AS SELECT 'foo' as x;
                
                DECLARE RECURSIVE VIEW rv7(type_path VARCHAR ARRAY NOT NULL);
                CREATE MATERIALIZED VIEW rv7
                AS select array[cast('event' as varchar)] as type_path;

                DECLARE RECURSIVE VIEW rv8(type_path VARCHAR ARRAY NOT NULL);
                CREATE MATERIALIZED VIEW rv8
                AS select cast(array['event'] as VARCHAR ARRAY) as type_path;
                
                DECLARE RECURSIVE VIEW rv9(type_path BIGINT);
                CREATE MATERIALIZED VIEW rv9
                AS select 1 as type_path;""");
    }

    /** Two views compute the same non-linear aggregate.  CSE must merge the two
     * aggregate operators, which otherwise have the same persistent id. */
    @Test
    public void duplicatePersistentIds() {
        this.getCCS("""
                CREATE TABLE t(r BIGINT, k BIGINT);
                CREATE VIEW v1 AS SELECT k, MIN(r) AS a FROM t GROUP BY k;
                CREATE VIEW v2 AS SELECT k, MIN(r) AS a FROM t GROUP BY k;""");
    }

    /** Two views compute the same fold aggregate.  CSE must merge the two
     * aggregate operators, which otherwise have the same persistent id. */
    @Test
    public void duplicateFoldAggregates() {
        this.getCCS("""
                CREATE TABLE t(r BIGINT, k BIGINT);
                CREATE VIEW v1 AS SELECT k, ARRAY_AGG(r) AS a FROM t GROUP BY k;
                CREATE VIEW v2 AS SELECT k, ARRAY_AGG(r) AS a FROM t GROUP BY k;""");
    }

    /** The LEFT JOINs of the subqueries in two views read one aggregate.  CSE must merge
     * the indexes that compute the same value from it, which otherwise have the same
     * persistent id. */
    @Test
    public void issue7832() {
        this.getCC("""
                CREATE TABLE e (a VARCHAR NOT NULL, b VARCHAR NOT NULL, c VARCHAR NOT NULL);
                CREATE TABLE r (a VARCHAR NOT NULL, b VARCHAR NOT NULL, c VARCHAR NOT NULL);
                CREATE TABLE s (k VARCHAR NOT NULL PRIMARY KEY);
                CREATE TABLE t (k VARCHAR NOT NULL PRIMARY KEY);
                CREATE TABLE u (k VARCHAR NOT NULL PRIMARY KEY);
                CREATE TABLE p (k VARCHAR NOT NULL PRIMARY KEY);
                CREATE VIEW v1 AS SELECT r.a FROM e, r WHERE r.b = e.b
                    AND (SELECT MIN(1) FROM s s1, UNNEST(ARRAY[0]) AS x WHERE s1.k = e.a) IS NULL
                    AND (SELECT MIN(1) FROM s s2, UNNEST(ARRAY[0]) AS x WHERE s2.k = r.a) IS NULL;
                CREATE VIEW v2 AS SELECT t.k FROM t, u, p WHERE p.k = t.k
                    AND (SELECT MIN(1) FROM s s3, UNNEST(ARRAY[0]) AS x WHERE s3.k = t.k) IS NULL;""");
    }

    /** Two views differ only in the strictness of a NOW() bound.  CSE must not
     * merge their window operators. */
    @Test
    public void windowBoundsNotMerged() {
        var ccs = this.getCCS("""
                CREATE TABLE t(ts TIMESTAMP NOT NULL, v INT);
                CREATE VIEW ge AS SELECT v FROM t WHERE ts >= NOW() - INTERVAL 1 HOUR;
                CREATE VIEW gt AS SELECT v FROM t WHERE ts > NOW() - INTERVAL 1 HOUR;""");
        // The row with v = 1 is exactly on the lower bound
        ccs.stepMultiView("""
                INSERT INTO now VALUES('2024-01-01 12:00:00');
                INSERT INTO t VALUES('2024-01-01 11:00:00', 1);
                INSERT INTO t VALUES('2024-01-01 11:30:00', 2);""", Map.of(
                "ge", """
                 v | weight
                ------------
                 1 | 1
                 2 | 1""",
                "gt", """
                 v | weight
                ------------
                 2 | 1"""));
    }

    @Test
    public void cseTest() {
        var ccs = this.getCCS("""
                CREATE TABLE t(cco DECIMAL(8, 2), er DECIMAL(8, 2), cwr DECIMAL(8, 2), smr DECIMAL(8, 2));
                CREATE VIEW V AS SELECT
                (coalesce(bround(bround(t.cwr / NULLIF(coalesce(
                        1,
                        1
                    ), 0), 2) / NULLIF(coalesce(
                        CASE
                    WHEN PARSE_JSON(t.cco)['u'] IS NULL
                      AND PARSE_JSON(t.cco)['n'] IS NULL THEN NULL
                    ELSE COALESCE(CAST(PARSE_JSON(t.cco)['u'] AS DECIMAL(28,0)), 0) +
                         COALESCE(CAST(PARSE_JSON(t.cco)['n'] AS DECIMAL) / 1000000000, 0)
                END,
                        CASE
                    WHEN PARSE_JSON(t.er)['u'] IS NULL
                      AND PARSE_JSON(t.er)['n'] IS NULL THEN NULL
                    ELSE COALESCE(CAST(PARSE_JSON(t.er)['u'] AS DECIMAL(28,0)), 0) +
                         COALESCE(CAST(PARSE_JSON(t.er)['n'] AS DECIMAL) / 1000000000, 0)
                END,
                        1
                    ), 0), 2), 0)
                    + coalesce(bround(bround(t.smr / NULLIF(coalesce(
                        1,
                        1
                    ), 0), 2) / NULLIF(coalesce(
                        CASE
                    WHEN PARSE_JSON(t.cco)['u'] IS NULL
                      AND PARSE_JSON(t.cco)['n'] IS NULL THEN NULL
                    ELSE COALESCE(CAST(PARSE_JSON(t.cco)['u'] AS DECIMAL(28,0)), 0) +
                         COALESCE(CAST(PARSE_JSON(t.cco)['n'] AS DECIMAL) / 1000000000, 0)
                END,
                        CASE
                    WHEN PARSE_JSON(t.er)['u'] IS NULL
                      AND PARSE_JSON(t.er)['n'] IS NULL THEN NULL
                    ELSE COALESCE(CAST(PARSE_JSON(t.er)['u'] AS DECIMAL(28,0)), 0) +
                         COALESCE(CAST(PARSE_JSON(t.er)['n'] AS DECIMAL) / 1000000000, 0)
                END,
                        1
                    ), 0), 2), 0))::decimal(28,2) as x
                FROM t;""");
        int[] calls = new int[1];
        InnerVisitor visitor = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPApplyExpression expression) {
                if (expression.function.toString().contains("parse_json"))
                    calls[0]++;
            }
        };
        ccs.visit(visitor.getCircuitVisitor(false));
        Assert.assertEquals(2, calls[0]);
    }

    @Test
    public void illegalDecimalTest() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(c DECIMAL(48, 18));""",
                "Maximum precision supported for DECIMAL");
    }

    @Test
    public void calciteIssue6978() {
        String sql = """
                CREATE TABLE T(x DECIMAL(6, 2), z INT);
                CREATE TABLE S(y INT);
                CREATE VIEW V AS SELECT
                   y,
                   coalesce((select sum(X) from T
                             where y = T.z limit 1), 0) as w
                FROM S;""";
        this.getCCS(sql);
    }

    @Test
    public void issue3918() {
        String sql = """
                CREATE TABLE T(x DECIMAL(6, 2), z INT);
                CREATE TABLE S(y INT);
                CREATE VIEW V AS SELECT
                   y,
                   (select sum(X) from T
                             where y = T.z limit 1) as w
                FROM S;""";
        this.getCCS(sql);
    }

    @Test
    public void aggTree() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, od INT, val DECIMAL(5, 2), ct INT, e BOOLEAN);
                CREATE VIEW V AS SELECT
                    MAX(CASE WHEN od = 0 THEN 1 ELSE 0 END),
                    MAX(CASE WHEN od = 1 THEN 1 ELSE 0 END),
                    COUNT(*),
                    SUM(val),
                    COUNT(DISTINCT id),
                    MIN(CASE WHEN (od = 0 AND e) THEN 1 ELSE 0 END),
                    MIN(CASE WHEN (od = 1 AND e) THEN 1 ELSE 0 END),
                    MAX(CASE WHEN e THEN 1 ELSE 0 END),
                    MIN(CASE WHEN (od = 0 AND e) THEN ROUND(val, 0) ELSE 0.0 END)
                FROM T""");
        Map<DBSPOperator, Integer> depthMap = new HashMap<>();
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPJoinIndexOperator operator) {
                // Check that no long chains of JoinIndex operators are produced
                int depth = 0;
                if (operator.left().operator.is(DBSPJoinIndexOperator.class))
                    depth = depthMap.get(operator.left().operator) + 1;
                if (operator.right().operator.is(DBSPJoinIndexOperator.class))
                    depth = Math.max(depth, depthMap.get(operator.right().operator) + 1);
                depthMap.put(operator, depth);
                Assert.assertTrue(depth <= 3);
            }
        });
    }

    @Test
    public void issue5491() {
        this.getCCS("""
                CREATE TABLE T(
                   id INT,
                   i INT NOT NULL LATENESS 1,
                   d DATE NOT NULL LATENESS INTERVAL 1 DAY,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 DAY
                );
                CREATE TABLE S(
                   id INT,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 DAY,
                   d DATE NOT NULL LATENESS INTERVAL 1 DAY,
                   i INT NOT NULL LATENESS 1
                );
                CREATE VIEW V AS SELECT
                   S.*, T.*
                FROM T JOIN S
                ON T.id = S.id
                WHERE T.ts < S.ts AND S.TS - INTERVAL 1 HOUR < T.ts;""");
    }

    @Test
    public void issue5156() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x TIMESTAMP, y INT, z INT);
                CREATE VIEW V AS SELECT T.x FROM T WHERE T.x < NOW();""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override public void postorder(DBSPWindowOperator window) {
                // The only field used is the window's key, which is not repeated in the value
                Assert.assertEquals(0,
                        window.left().getOutputIndexedZSetType().elementType.getToplevelFieldCount());
            }
        });
    }

    private void testDateTemporalFilter(String comparison) {
        var ccs = this.getCCS("""
                CREATE TABLE employee (
                    id STRING NOT NULL,
                    entry_date DATE,
                    PRIMARY KEY (id)
                );
                CREATE VIEW label_result AS
                SELECT id AS entity_id
                FROM employee
                WHERE entry_date %s;
                """.formatted(comparison));
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int windows;

            @Override public void postorder(DBSPWindowOperator window) {
                this.windows++;
                DBSPType keyType = window.left().getOutputIndexedZSetType().keyType;
                Assert.assertTrue(keyType.sameType(DBSPTypeDate.INSTANCE));
                DBSPType expectedControlType = new DBSPTypeRawTuple(
                        new DBSPTypeTypedBox(keyType, false),
                        new DBSPTypeTypedBox(keyType, false));
                Assert.assertTrue(window.right().outputType().sameType(expectedControlType));
            }

            @Override public void endVisit() {
                Assert.assertEquals(1, this.windows);
            }
        });
    }

    @Test
    public void dateTemporalFilterWithLowerBound() {
        this.testDateTemporalFilter(">= CAST(NOW() AS DATE) - INTERVAL '1' YEAR");
    }

    @Test
    public void dateTemporalFilterWithUpperBound() {
        this.testDateTemporalFilter("<= CAST(NOW() AS DATE) + INTERVAL '1' YEAR");
    }

    private void testIntegerTemporalFilter(String comparison) {
        var ccs = this.getCCS("""
                CREATE TABLE events (
                    id STRING NOT NULL,
                    event_epoch BIGINT NOT NULL,
                    PRIMARY KEY (id)
                );
                CREATE VIEW recent_events AS
                SELECT id AS entity_id
                FROM events
                WHERE event_epoch %s;
                """.formatted(comparison));
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int windows;

            @Override public void postorder(DBSPWindowOperator window) {
                this.windows++;
                DBSPType keyType = window.left().getOutputIndexedZSetType().keyType;
                Assert.assertTrue(keyType.sameType(
                        DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT64, false)));
                DBSPType expectedControlType = new DBSPTypeRawTuple(
                        new DBSPTypeTypedBox(keyType, false),
                        new DBSPTypeTypedBox(keyType, false));
                Assert.assertTrue(window.right().outputType().sameType(expectedControlType));
            }

            @Override public void endVisit() {
                Assert.assertEquals(1, this.windows);
            }
        });
    }

    @Test
    public void integerTemporalFilterWithLowerBound() {
        this.testIntegerTemporalFilter(">= CAST(NOW() AS BIGINT) - 86400");
    }

    @Test
    public void integerTemporalFilterWithUpperBound() {
        this.testIntegerTemporalFilter("<= CAST(NOW() AS BIGINT) + 86400");
    }

    @Test
    public void issue4503() {
        this.getCC("""
                CREATE TABLE T (
                    id VARCHAR NOT NULL,
                    h VARCHAR NOT NULL,
                    b BIGINT NOT NULL LATENESS 2,
                    r INTEGER
                ) WITH ('append_only'='true');
                
                CREATE VIEW V AS
                SELECT *
                FROM (
                    SELECT
                        *,
                        SUM(r) OVER (
                            PARTITION BY id, h
                            ORDER BY b
                        ) AS rn
                    FROM T
                ) WHERE rn = 1;""");
    }

    @Test
    public void issue4660() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x BIGINT NOT NULL);
                CREATE VIEW V AS SELECT MAX(x) OVER () FROM T;""");
        ccs.step("", """
                 max | weight
                --------------""");
        ccs.step("INSERT INTO T VALUES(1), (2), (-1);", """
                 max | weight
                --------------
                   2 | 3""");
    }

    @Test
    public void issue4694() {
        this.getCCS("""
              CREATE TABLE test_table1 (
                 id UUID NOT NULL PRIMARY KEY,
                 ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE,
                 value VARCHAR
              ) WITH ('append_only' = 'true', 'materialized' = 'true');

              CREATE TABLE test_table2 (
                  id UUID NOT NULL PRIMARY KEY,
                  ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE,
                  value VARCHAR
              ) WITH ('append_only' = 'true', 'materialized' = 'true');

              CREATE LOCAL VIEW test_union AS
              SELECT id, ts, value, NULL AS fake_field
              FROM test_table1
              UNION ALL
              SELECT id, ts, value, id AS fake_field
              FROM test_table2;

              CREATE LOCAL VIEW test_agg AS
              SELECT id, ARG_MAX (value, ts)
                  FILTER (WHERE value IS NOT NULL) AS value,
                  ARG_MAX (fake_field, ts)
                  FILTER (WHERE fake_field IS NOT NULL) AS fake_field
              FROM test_union
              GROUP BY id;

              CREATE MATERIALIZED VIEW test_mat AS
              SELECT id FROM test_agg;""");
    }

    Map<String, String> collectHashes(CompilerCircuit cc) {
        HashMap<String, String> result = new HashMap<>();
        CircuitVisitor vis = new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPOperator operator) {
                result.put(operator.getNodeName(true), operator.getNodeName(false));
            }
        };
        cc.getCircuit().accept(vis);
        return result;
    }

    @Test
    public void testMerkleHints() {
        // Hints should not change hashes
        var cc0 = this.getCC("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast(T) */ * FROM T JOIN T AS S USING (x);""");
        Assert.assertEquals(0, cc0.compiler.messages.exitCode);
        Map<String, String> hash0 = this.collectHashes(cc0);

        var cc1 = this.getCC("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT * FROM T JOIN T AS S USING (x);""");
        Assert.assertEquals(0, cc1.compiler.messages.exitCode);
        Map<String, String> hash1 = this.collectHashes(cc1);
        Assert.assertEquals(hash0, hash1);
    }

    @Test
    public void testHashes() {
        var cc0 = this.getCC("""
                CREATE TABLE t1(x int) WITH ('materialized'='true');
                CREATE MATERIALIZED VIEW v1 AS SELECT COUNT(*) AS c FROM t1;""");
        var cc1 = this.getCC("""
                CREATE TABLE t1(x int) WITH ('materialized'='true');
                CREATE MATERIALIZED VIEW v1 AS SELECT COUNT(*) AS c FROM t1;
                CREATE MATERIALIZED VIEW v2 AS SELECT COUNT(*) AS c FROM t1;""");
        // Check that all hashes from cc1 appear unchanged in cc1
        Map<String, String> hash0 = this.collectHashes(cc0);
        Map<String, String> hash1 = this.collectHashes(cc1);
        Assert.assertTrue(hash1.keySet().containsAll(hash0.keySet()));
        Assert.assertEquals(hash0.size() + 1, hash1.size());
    }

    @Test
    public void testHashes2() {
        final String tables = """
                CREATE TABLE LINEITEM (
                        L_ORDERKEY    INTEGER NOT NULL,
                        L_PARTKEY     INTEGER NOT NULL,
                        L_SUPPKEY     INTEGER NOT NULL,
                        L_LINENUMBER  INTEGER NOT NULL,
                        L_QUANTITY    DECIMAL(15,2) NOT NULL,
                        L_EXTENDEDPRICE  DECIMAL(15,2) NOT NULL,
                        L_DISCOUNT    DECIMAL(15,2) NOT NULL,
                        L_TAX         DECIMAL(15,2) NOT NULL,
                        L_RETURNFLAG  CHAR(1) NOT NULL,
                        L_LINESTATUS  CHAR(1) NOT NULL,
                        L_SHIPDATE    DATE NOT NULL,
                        L_COMMITDATE  DATE NOT NULL,
                        L_RECEIPTDATE DATE NOT NULL,
                        L_SHIPINSTRUCT CHAR(25) NOT NULL,
                        L_SHIPMODE     CHAR(10) NOT NULL,
                        L_COMMENT      VARCHAR(44) NOT NULL
                );
                
                -- Orders
                CREATE TABLE ORDERS  (
                        O_ORDERKEY       INTEGER NOT NULL,
                        O_CUSTKEY        INTEGER NOT NULL,
                        O_ORDERSTATUS    CHAR(1) NOT NULL,
                        O_TOTALPRICE     DECIMAL(15,2) NOT NULL,
                        O_ORDERDATE      DATE NOT NULL,
                        O_ORDERPRIORITY  CHAR(15) NOT NULL,
                        O_CLERK          CHAR(15) NOT NULL,
                        O_SHIPPRIORITY   INTEGER NOT NULL,
                        O_COMMENT        VARCHAR(79) NOT NULL
                );
                
                -- Part
                CREATE TABLE PART (
                        P_PARTKEY     INTEGER NOT NULL,
                        P_NAME        VARCHAR(55) NOT NULL,
                        P_MFGR        CHAR(25) NOT NULL,
                        P_BRAND       CHAR(10) NOT NULL,
                        P_TYPE        VARCHAR(25) NOT NULL,
                        P_SIZE        INTEGER NOT NULL,
                        P_CONTAINER   CHAR(10) NOT NULL,
                        P_RETAILPRICE DECIMAL(15,2) NOT NULL,
                        P_COMMENT     VARCHAR(23) NOT NULL
                );
                
                -- Customer
                CREATE TABLE CUSTOMER (
                        C_CUSTKEY     INTEGER NOT NULL,
                        C_NAME        VARCHAR(25) NOT NULL,
                        C_ADDRESS     VARCHAR(40) NOT NULL,
                        C_NATIONKEY   INTEGER NOT NULL,
                        C_PHONE       CHAR(15) NOT NULL,
                        C_ACCTBAL     DECIMAL(15,2)   NOT NULL,
                        C_MKTSEGMENT  CHAR(10) NOT NULL,
                        C_COMMENT     VARCHAR(117) NOT NULL
                );
                
                -- Supplier
                CREATE TABLE SUPPLIER (
                        S_SUPPKEY     INTEGER NOT NULL,
                        S_NAME        CHAR(25) NOT NULL,
                        S_ADDRESS     VARCHAR(40) NOT NULL,
                        S_NATIONKEY   INTEGER NOT NULL,
                        S_PHONE       CHAR(15) NOT NULL,
                        S_ACCTBAL     DECIMAL(15,2) NOT NULL,
                        S_COMMENT     VARCHAR(101) NOT NULL
                );
                
                -- Part supplies
                CREATE TABLE PARTSUPP (
                        PS_PARTKEY     INTEGER NOT NULL,
                        PS_SUPPKEY     INTEGER NOT NULL,
                        PS_AVAILQTY    INTEGER NOT NULL,
                        PS_SUPPLYCOST  DECIMAL(15,2)  NOT NULL,
                        PS_COMMENT     VARCHAR(199) NOT NULL
                );
                
                -- Nation
                CREATE TABLE NATION  (
                        N_NATIONKEY  INTEGER NOT NULL,
                        N_NAME       CHAR(25) NOT NULL,
                        N_REGIONKEY  INTEGER NOT NULL,
                        N_COMMENT    VARCHAR(152)
                );
                
                -- Region
                CREATE TABLE REGION  (
                        R_REGIONKEY  INTEGER NOT NULL,
                        R_NAME       CHAR(25) NOT NULL,
                        R_COMMENT    VARCHAR(152)
                );""";
        final String q1 = """                
                -- Pricing Summary Report
                create materialized view q1
                as select
                        l_returnflag,
                        l_linestatus,
                        sum(l_quantity) as sum_qty,
                        sum(l_extendedprice) as sum_base_price,
                        sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
                        sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
                        avg(l_quantity) as avg_qty,
                        avg(l_extendedprice) as avg_price,
                        avg(l_discount) as avg_disc,
                        count(*) as count_order
                from
                        lineitem
                where
                        l_shipdate <= date '1998-12-01' - interval '90' day
                group by
                        l_returnflag,
                        l_linestatus
                order by
                        l_returnflag,
                        l_linestatus;""";
        final String q2 = """
                -- Minimum Cost Supplier
                create materialized view q2
                as select
                        s_acctbal,
                        s_name,
                        n_name,
                        p_partkey,
                        p_mfgr,
                        s_address,
                        s_phone,
                        s_comment
                from
                        part,
                        supplier,
                        partsupp,
                        nation,
                        region
                where
                        p_partkey = ps_partkey
                        and s_suppkey = ps_suppkey
                        and p_size = 15
                        and p_type like '%BRASS'
                        and s_nationkey = n_nationkey
                        and n_regionkey = r_regionkey
                        and r_name = 'EUROPE'
                        and ps_supplycost = (
                                select
                                        min(ps_supplycost)
                                from
                                        partsupp,
                                        supplier,
                                        nation,
                                        region
                                where
                                        p_partkey = ps_partkey
                                        and s_suppkey = ps_suppkey
                                        and s_nationkey = n_nationkey
                                        and n_regionkey = r_regionkey
                                        and r_name = 'EUROPE'
                        )
                order by
                        s_acctbal desc,
                        n_name,
                        s_name,
                        p_partkey
                limit 100;""";
        final String q3 = """
                -- Shipping Priority
                create materialized view q3
                as select
                        l_orderkey,
                        sum(l_extendedprice * (1 - l_discount)) as revenue,
                        o_orderdate,
                        o_shippriority
                from
                        customer,
                        orders,
                        lineitem
                where
                        c_mktsegment = 'BUILDING'
                        and c_custkey = o_custkey
                        and l_orderkey = o_orderkey
                        and o_orderdate < date '1995-03-15'
                        and l_shipdate > date '1995-03-15'
                group by
                        l_orderkey,
                        o_orderdate,
                        o_shippriority
                order by
                        revenue desc,
                        o_orderdate
                limit 10;""";
        final String q4 = """
                -- Order Priority Checking
                create materialized view q4
                as select
                        o_orderpriority,
                        count(*) as order_count
                from
                        orders
                where
                        o_orderdate >= date '1993-07-01'
                        and o_orderdate < date '1993-07-01' + interval '3' month
                        and exists (
                                select
                                        *
                                from
                                        lineitem
                                where
                                        l_orderkey = o_orderkey
                                        and l_commitdate < l_receiptdate
                        )
                group by
                        o_orderpriority
                order by
                        o_orderpriority;""";
        final String q5 = """
                create materialized view q5
                as select
                        n_name,
                        sum(l_extendedprice * (1 - l_discount)) as revenue
                from
                        customer,
                        orders,
                        lineitem,
                        supplier,
                        nation,
                        region
                where
                        c_custkey = o_custkey
                        and l_orderkey = o_orderkey
                        and l_suppkey = s_suppkey
                        and c_nationkey = s_nationkey
                        and s_nationkey = n_nationkey
                        and n_regionkey = r_regionkey
                        and r_name = 'ASIA'
                        and o_orderdate >= date '1994-01-01'
                        and o_orderdate < date '1994-01-01' + interval '1' year
                group by
                        n_name
                order by
                        revenue desc;""";
        final String q6 = """
                -- Forecasting Revenue Change
                create materialized view q6
                as select
                        sum(l_extendedprice * l_discount) as revenue
                from
                        lineitem
                where
                        l_shipdate >= date '1994-01-01'
                        and l_shipdate < date '1994-01-01' + interval '1' year
                        and l_discount between .06 - 0.01 and .06 + 0.01
                        and l_quantity < 24;""";
        final String q7 = """
                -- Volume Shipping
                create materialized view q7
                as select
                        supp_nation,
                        cust_nation,
                        l_year,
                        sum(volume) as revenue
                from
                        (
                                select
                                        n1.n_name as supp_nation,
                                        n2.n_name as cust_nation,
                                        year(l_shipdate) as l_year,
                                        l_extendedprice * (1 - l_discount) as volume
                                from
                                        supplier,
                                        lineitem,
                                        orders,
                                        customer,
                                        nation n1,
                                        nation n2
                                where
                                        s_suppkey = l_suppkey
                                        and o_orderkey = l_orderkey
                                        and c_custkey = o_custkey
                                        and s_nationkey = n1.n_nationkey
                                        and c_nationkey = n2.n_nationkey
                                        and (
                                                (n1.n_name = 'FRANCE' and n2.n_name = 'GERMANY')
                                                or (n1.n_name = 'GERMANY' and n2.n_name = 'FRANCE')
                                        )
                                        and l_shipdate between date '1995-01-01' and date '1996-12-31'
                        ) as shipping
                group by
                        supp_nation,
                        cust_nation,
                        l_year
                order by
                        supp_nation,
                        cust_nation,
                        l_year;""";
        final String q8 = """                
                -- National Market Share
                create materialized view q8
                as select
                        o_year,
                        sum(case
                                when nation = 'BRAZIL' then volume
                                else 0
                        end) / sum(volume) as mkt_share
                from
                        (
                                select
                                        year(o_orderdate) as o_year,
                                        l_extendedprice * (1 - l_discount) as volume,
                                        n2.n_name as nation
                                from
                                        part,
                                        supplier,
                                        lineitem,
                                        orders,
                                        customer,
                                        nation n1,
                                        nation n2,
                                        region
                                where
                                        p_partkey = l_partkey
                                        and s_suppkey = l_suppkey
                                        and l_orderkey = o_orderkey
                                        and o_custkey = c_custkey
                                        and c_nationkey = n1.n_nationkey
                                        and n1.n_regionkey = r_regionkey
                                        and r_name = 'AMERICA'
                                        and s_nationkey = n2.n_nationkey
                                        and o_orderdate between date '1995-01-01' and date '1996-12-31'
                                        and p_type = 'ECONOMY ANODIZED STEEL'
                        ) as all_nations
                group by
                        o_year
                order by
                        o_year;""";

        final String q9 = """
                -- Product Type Profit Measure
                create materialized view q9
                as select
                        nation,
                        o_year,
                        sum(amount) as sum_profit
                from
                        (
                                select
                                        n_name as nation,
                                        year(o_orderdate) as o_year,
                                        l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity as amount
                                from
                                        part,
                                        supplier,
                                        lineitem,
                                        partsupp,
                                        orders,
                                        nation
                                where
                                        s_suppkey = l_suppkey
                                        and ps_suppkey = l_suppkey
                                        and ps_partkey = l_partkey
                                        and p_partkey = l_partkey
                                        and o_orderkey = l_orderkey
                                        and s_nationkey = n_nationkey
                                        and p_name like '%green%'
                        ) as profit
                group by
                        nation,
                        o_year
                order by
                        nation,
                        o_year desc;""";

        final String q10 = """
                create materialized view q10
                as select
                      c_custkey,
                      c_name,
                      sum(l_extendedprice * (1 - l_discount)) as revenue,
                      c_acctbal,
                      n_name,
                      c_address,
                      c_phone,
                      c_comment
                from
                      customer,
                      orders,
                      lineitem,
                      nation
                where
                      c_custkey = o_custkey
                      and l_orderkey = o_orderkey
                      and o_orderdate >= date '1993-10-01'
                      and o_orderdate < date '1993-10-01' + interval '3' month
                      and l_returnflag = 'R'
                      and c_nationkey = n_nationkey
                group by
                      c_custkey,
                      c_name,
                      c_acctbal,
                      c_phone,
                      n_name,
                      c_address,
                      c_comment
                order by
                      revenue desc
                limit 20;""";

        String common = tables + q1 + q2 + q3 + q4 + q5 + q7 + q8 + q9 + q10;
        var cc0 = this.getCCS(common);
        System.out.println(cc0.compiler.messages);
        Map<String, String> hash0 = this.collectHashes(cc0);
        Set<String> hash0keys = new HashSet<>(hash0.keySet());
        var cc1 = this.getCCS(common + q6);
        Map<String, String> hash1 = this.collectHashes(cc1);

        hash0keys.removeAll(hash1.keySet());
        for (String k : hash0keys)
            // Nothing should be printed
            System.out.println(hash0.get(k));
        Assert.assertTrue(hash1.keySet().containsAll(hash0.keySet()));
    }

    @Test
    public void issue4799() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, s VARCHAR);
                CREATE VIEW v AS (
                    SELECT
                        T.id,
                        R.sid,
                        R.o
                    FROM T
                    CROSS JOIN UNNEST(split(T.s, '/')) WITH ORDINALITY AS R(sid, o)
                    WHERE sid <> ''
                );""");
        // Validated on postgres by replacing 'split' with 'string_to_array'
        ccs.step("INSERT INTO T VALUES(0, 'a/b/c'), (1, '/a//b'), (2, 'd');", """
                 id | sid | o | weight
                -----------------------
                 0  | a|    1 | 1
                 0  | b|    2 | 1
                 0  | c|    3 | 1
                 1  | a|    2 | 1
                 1  | b|    4 | 1
                 2  | d|    1 | 1""");
    }

    @Test
    public void unnestNullableRowsWithOrdinalityAndLateness() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                               items ROW(i INT, label VARCHAR) ARRAY);
                CREATE VIEW V AS SELECT x.ord, T.ts, x.label, x.i
                FROM T CROSS JOIN UNNEST(T.items) WITH ORDINALITY AS x(i, label, ord);""")
                .withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO T VALUES ('2024-01-01 10:00:00',
                    ARRAY[ROW(4, 'x'), CAST(NULL AS ROW(i INT, label VARCHAR))]);""", """
                 ord | ts                  | label | i
                ----------------------------------------
                 1   | 2024-01-01 10:00:00 | x     | 4
                 2   | 2024-01-01 10:00:00 |NULL   | NULL""");
    }

    @Test
    public void unnestOrdinalityLateness() {
        // Waterline analysis of UNNEST WITH ORDINALITY whose element type differs from the ordinality type
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr VARCHAR ARRAY);
                CREATE VIEW V AS SELECT T.ts, x.s, x.o FROM T, UNNEST(T.arr) WITH ORDINALITY AS x(s, o);""")
                .withStringTrim();
        ccs.stepWeightOne("INSERT INTO T VALUES ('2024-01-01 10:00:00', ARRAY['a', 'b']);", """
                 ts                  | s | o
                -------------------------------
                 2024-01-01 10:00:00 | a | 1
                 2024-01-01 10:00:00 | b | 2""");
    }

    @Test
    public void outerJoin() {
        // Validated on postgres
        var ccs = this.getCCS("""
                CREATE TABLE tab0(x int);
                CREATE TABLE tab2(x int);
                CREATE VIEW V AS SELECT ALL * FROM tab2 AS cor0 LEFT OUTER JOIN tab0 AS cor1 ON NULL IS NOT NULL;""");
        // The optimizer should reduce this to just a Map operator
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPJoinBaseOperator node) {
                Assert.fail("Should have been removed");
            }
        });
        ccs.step("""
                INSERT INTO tab0 VALUES(1), (2);
                INSERT INTO tab2 VALUES(3), (4);""", """
                 x0 | x1 | weight
                ------------------
                  3 |    | 1
                  4 |    | 1""");
    }

    @Test
    public void issue4876() {
        this.statementsFailingInCompilation("""
                CREATE TABLE tbl(roww ROW(i1 INT, v1 VARCHAR NULL));
                CREATE VIEW v AS SELECT
                roww = ROW(4, 'cat', 'dog') AS roww
                FROM tbl;""", "Unequal number of entries in ROW expressions");
    }

    @Test
    public void issue4880() {
        var ccs = this.getCCS("""
                CREATE TABLE tbl(roww ROW(i1 INT, v1 VARCHAR NULL));
                
                CREATE MATERIALIZED VIEW v AS SELECT
                roww <=> NULL AS roww FROM tbl;""");
        ccs.step("INSERT INTO tbl VALUES(ROW(ROW(4, 'var')));", """
                 roww | weight
                ---------------
                 false | 1""");
    }

    @Test
    public void asofTest() {
        this.getCCS("""
                CREATE TABLE data_entity_1 (
                    unique_id_a VARCHAR NOT NULL PRIMARY KEY,
                    join_key_a VARCHAR NOT NULL,
                    event_timestamp TIMESTAMP
                );
                
                CREATE TABLE data_entity_2 (
                    key_part_1 VARCHAR NOT NULL,
                    join_key_b VARCHAR NOT NULL,
                    record_timestamp TIMESTAMP,
                    PRIMARY KEY (key_part_1, join_key_b)
                );
                
                CREATE VIEW combined_view AS
                SELECT "t1".*, "t2".* FROM data_entity_1 as t1
                LEFT ASOF JOIN "data_entity_2" AS "t2"
                MATCH_CONDITION ( t1.event_timestamp >= t2.record_timestamp )
                ON "t1"."join_key_a" = "t2"."join_key_b";""");
    }

    @Test
    public void issue4899() {
        this.getCCS("""
                CREATE TABLE source_stream_a (
                    common_join_attribute SMALLINT,
                    join_key_a2 VARCHAR,
                    join_key_a1 VARCHAR,
                    event_timestamp TIMESTAMP
                );
                
                CREATE TABLE reference_table_b (
                    join_key_b1 VARCHAR NOT NULL PRIMARY KEY,
                    common_join_attribute SMALLINT,
                    event_timestamp TIMESTAMP
                );
                
                CREATE TABLE source_stream_c (
                    join_key_b1 VARCHAR NOT NULL,
                    join_key_c2 VARCHAR NOT NULL,
                    common_join_attribute SMALLINT,
                    epoch_ts_c BIGINT LATENESS 10::BIGINT,
                    timestamp_c TIMESTAMP,
                    event_timestamp TIMESTAMP,
                    PRIMARY KEY (join_key_b1, join_key_c2)
                );
                
                CREATE VIEW combined_view
                AS
                SELECT t1.* FROM source_stream_a AS t1
                LEFT JOIN reference_table_b AS t2
                ON t1.common_join_attribute = t2.common_join_attribute AND t1.join_key_a1 = t2.join_key_b1
                LEFT ASOF JOIN source_stream_c AS t3
                MATCH_CONDITION ( t1.event_timestamp >= t3.event_timestamp )
                ON t1.common_join_attribute = t3.common_join_attribute AND t1.join_key_a2 = t3.join_key_c2
                 AND t1.join_key_a1 = t3.join_key_b1;""");
    }

    @Test
    public void asof3Test() {
        this.getCCS("""
                CREATE TABLE source_table_a (
                    join_key_1 SMALLINT,
                    timestamp_key_a BIGINT LATENESS 10::BIGINT,
                    join_key_2 VARCHAR,
                    join_key_3 VARCHAR
                );
                
                CREATE TABLE source_table_b (
                    join_key_2 VARCHAR NOT NULL,
                    join_key_3 VARCHAR NOT NULL,
                    join_key_1 SMALLINT,
                    timestamp_key_b BIGINT LATENESS 10::BIGINT,
                    PRIMARY KEY (join_key_2, join_key_3)
                );
                
                CREATE VIEW combined_view
                AS SELECT "t1".*
                 FROM "source_table_a" AS "t1"
                 LEFT ASOF JOIN "source_table_b" AS "t2"
                 MATCH_CONDITION ( t1.timestamp_key_a >= t2.timestamp_key_b )
                  ON "t1"."join_key_1" = "t2"."join_key_1" AND "t1"."join_key_3" = "t2"."join_key_3" AND "t1"."join_key_2" = "t2"."join_key_2";
                
                LATENESS combined_view.timestamp_key_a 10::BIGINT;
                LATENESS combined_view.timestamp_key_b 10::BIGINT;""");
    }

    @Test
    public void asof4Test() {
        this.getCCS("""
                CREATE TABLE source_stream_a (
                    join_key_1 SMALLINT,
                    join_key_2 VARCHAR,
                    join_key_3 VARCHAR,
                    event_timestamp TIMESTAMP
                );
                
                CREATE TABLE reference_table_b (
                    join_key_1 SMALLINT,
                    event_timestamp TIMESTAMP
                );
                
                CREATE TABLE source_stream_c (
                    join_key_3 VARCHAR NOT NULL,
                    join_key_2 VARCHAR NOT NULL,
                    join_key_1 SMALLINT,
                    event_timestamp TIMESTAMP,
                    PRIMARY KEY (join_key_3, join_key_2)
                );
                
                CREATE VIEW intermediate_view_1 AS
                SELECT * from source_stream_c;
                
                CREATE VIEW intermediate_view_2
                AS SELECT "t1".* FROM "source_stream_a" AS "t1"
                LEFT ASOF JOIN "intermediate_view_1" AS "t2"
                MATCH_CONDITION ( t1.event_timestamp >= t2.event_timestamp )
                ON "t1"."join_key_1" = "t2"."join_key_1" AND "t1"."join_key_2" = "t2"."join_key_2" AND "t1"."join_key_3" = "t2"."join_key_3";
                
                CREATE VIEW final_view
                AS SELECT * from intermediate_view_2 as v1
                LEFT ASOF JOIN "reference_table_b" AS "t3"
                MATCH_CONDITION ( v1.event_timestamp >= t3.event_timestamp )
                ON "v1"."join_key_1" = "t3"."join_key_1" ;""");
    }

    @Test
    public void issue4924() {
        var ccs = this.getCCS("""
                CREATE TABLE tbl(x INT, y INT);
                CREATE MATERIALIZED VIEW v AS SELECT
                ARRAY(SELECT x, y FROM tbl) AS arr;""");
        ccs.addPair(new Change("tbl",
                new DBSPZSetExpression(
                        new DBSPTupleExpression(
                                new DBSPI32Literal(2, true),
                                new DBSPI32Literal(3, true)))),
                new Change("v", new DBSPZSetExpression(
                        new DBSPTupleExpression(
                                new DBSPArrayExpression(
                                        new DBSPTupleExpression(
                                                new DBSPI32Literal(2, true),
                                                new DBSPI32Literal(3, true)))))));
    }

    @Test
    public void asofTest1() {
        this.getCC("""
                CREATE TABLE S (
                   id uuid,
                   ts TIMESTAMP LATENESS INTERVAL 1 MONTH
                );
                
                CREATE TABLE C (
                    id uuid,
                    ts timestamp NOT NULL LATENESS INTERVAL 1 HOUR
                );
                
                create view V0 AS
                SELECT c.*
                FROM C LEFT ASOF JOIN S
                    MATCH_CONDITION ( c.ts >= s.ts )
                    ON c.id = s.id;
                
                CREATE VIEW V1 AS
                SELECT ts FROM V0;""");
    }

    @Test
    public void issue5032a() {
        this.statementsFailingInCompilation("""
                CREATE TABLE tbl1(id INT,
                roww ROW(i1 INT, v1 VARCHAR NULL) NOT NULL);
                
                CREATE TABLE tbl2(id INT,
                roww ROW(i1 INT, v1 VARCHAR NULL) NOT NULL);
                
                CREATE MATERIALIZED VIEW v AS SELECT
                t1.id, t1.roww AS t1_roww, t2.roww AS t2_roww
                FROM tbl1 t1
                LEFT ASOF JOIN tbl2 t2
                MATCH_CONDITION ( t1.roww >= t2.roww)
                ON t1.id = t2.id""", "Not yet implemented: Join on struct types");
    }

    @Test
    public void issue5032() {
        this.statementsFailingInCompilation("""
                CREATE TABLE tbl1(id INT,
                roww ROW(i1 INT, v1 VARCHAR NULL));
                
                CREATE TABLE tbl2(id INT,
                roww ROW(i1 INT, v1 VARCHAR NULL));
                
                CREATE MATERIALIZED VIEW v AS SELECT
                t1.id, t1.roww AS t1_roww, t2.roww AS t2_roww
                FROM tbl1 t1
                LEFT ASOF JOIN tbl2 t2
                MATCH_CONDITION ( t1.roww >= t2.roww)
                ON t1.id = t2.id;""", "Not yet implemented: Join on struct types");
    }

    @Test
    public void testUnnestVariant() {
        var ccs = this.getCCS("""
                CREATE TABLE X(v VARCHAR);
                CREATE LOCAL VIEW S AS SELECT CAST(PARSE_JSON(v) AS variant array) as v FROM x;
                CREATE VIEW V AS (
                    SELECT a['x'], b
                    FROM S, UNNEST(S.v) WITH ORDINALITY AS t(a, b)
                );""");
        ccs.addPair(
                new Change("X", new DBSPZSetExpression(
                        new DBSPTupleExpression(
                                new DBSPStringLiteral("[ {\"x\": 1}, {\"x\": 2}, null ]", true)
                        )
                )),
                new Change("V", new DBSPZSetExpression(
                        new DBSPTupleExpression(
                                new DBSPVariantExpression(new DBSPU64Literal(CalciteObject.EMPTY, 1L, false), true),
                                new DBSPI32Literal(1)),
                        new DBSPTupleExpression(
                                new DBSPVariantExpression(new DBSPU64Literal(CalciteObject.EMPTY, 2L, false), true),
                                new DBSPI32Literal(2)),
                        new DBSPTupleExpression(
                                new DBSPVariantExpression(null, true),
                                new DBSPI32Literal(3)))
                ));
    }

    @Test
    public void testCSEUDF() {
        var ccs = this.getCCS("""
                CREATE FUNCTION CONVERT_TIMESTAMP(d VARCHAR)
                RETURNS TIMESTAMP
                AS ( IF( d IS NULL, NULL, COALESCE(
                    -- ISO 8601 formats with timezone (Z suffix)
                    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S Z', d),
                    PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%S.%3fZ', d),
                    PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', d))));
                CREATE VIEW V AS SELECT CONVERT_TIMESTAMP('2020-01-01 10:00:00');""");
        // CSE should ensure that there are only 3 calls to parse_timestamp;
        // without it, there would be 6 calls.
        InnerVisitor visitor = new InnerVisitor(ccs.compiler) {
            int calls = 0;

            @Override
            public void postorder(DBSPApplyExpression expression) {
                if (expression.function.is(DBSPPathExpression.class)) {
                    String str = expression.function.toString();
                    if (str.equalsIgnoreCase("parse_timestamp"))
                        this.calls++;
                }
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(3, this.calls);
            }
        };
        ccs.visit(visitor.getCircuitVisitor(true));
    }

    @Test
    public void windowErrorTest() {
        var ccs = this.getCCS("""
                CREATE TABLE T (
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 24 HOURS,
                    p VARCHAR,
                    m DECIMAL(38, 7)
                );

                CREATE LOCAL VIEW V0 AS
                SELECT *
                FROM T
                WHERE ts >= NOW() - INTERVAL 1 MINUTE
                AND p IS NOT NULL
                AND m > 0;

                CREATE VIEW V1 AS
                SELECT COUNT(*)
                FROM V0
                GROUP BY p;""");
        ccs.step("""
                INSERT INTO now VALUES('2024-01-01 12:00:00');
                INSERT INTO T VALUES('2024-01-01 11:59:30', 'a', 1.0);
                INSERT INTO T VALUES('2024-01-01 11:59:40', 'a', 2.0);
                -- outside the 1 minute window
                INSERT INTO T VALUES('2024-01-01 11:58:00', 'a', 3.0);
                -- p is NULL
                INSERT INTO T VALUES('2024-01-01 11:59:50', NULL, 4.0);
                -- m is not positive
                INSERT INTO T VALUES('2024-01-01 11:59:50', 'b', 0.0);
                INSERT INTO T VALUES('2024-01-01 11:59:55', 'b', 5.0);""",
                """
                 count | weight
                ----------------
                 2     | 1
                 1     | 1""");
        // Time advances past the window, so all rows expire.
        ccs.step("INSERT INTO now VALUES('2024-01-01 12:01:00');",
                """
                 count | weight
                ----------------
                 2     | -1
                 1     | -1""");
        // A row that arrives after the window has moved, but is still inside it.
        // The second row precedes the window yet is within the 24 hour lateness bound.
        ccs.step("""
                INSERT INTO T VALUES('2024-01-01 12:00:50', 'a', 1.0);
                INSERT INTO T VALUES('2024-01-01 06:00:00', 'a', 1.0);""",
                """
                 count | weight
                ----------------
                 1     | 1""");
        ccs.step("REMOVE FROM T VALUES('2024-01-01 12:00:50', 'a', 1.0);",
                """
                 count | weight
                ----------------
                 1     | -1""");
    }

    @Test
    public void windowErrorNullTimestampTest() {
        // Same as windowErrorTest, but 'ts' is nullable and some rows have a NULL timestamp.
        var ccs = this.getCCS("""
                CREATE TABLE T (
                    ts TIMESTAMP LATENESS INTERVAL 24 HOURS,
                    p VARCHAR,
                    m DECIMAL(38, 7)
                );

                CREATE LOCAL VIEW V0 AS
                SELECT *
                FROM T
                WHERE ts >= NOW() - INTERVAL 1 MINUTE
                AND p IS NOT NULL
                AND m > 0;

                CREATE VIEW V1 AS
                SELECT COUNT(*)
                FROM V0
                GROUP BY p;""");
        // NULL >= NOW() - INTERVAL 1 MINUTE is NULL, so rows with a NULL timestamp never
        // reach V1, no matter what the other columns hold.
        ccs.step("""
                INSERT INTO now VALUES('2024-01-01 12:00:00');
                INSERT INTO T VALUES('2024-01-01 11:59:30', 'a', 1.0);
                INSERT INTO T VALUES(NULL, 'a', 2.0);
                INSERT INTO T VALUES(NULL, NULL, 3.0);
                INSERT INTO T VALUES(NULL, 'b', 0.0);
                INSERT INTO T VALUES('2024-01-01 11:59:55', 'b', 5.0);""",
                """
                 count | weight
                ----------------
                 1     | 2""");
        // Group 'a' grows to two rows; the new NULL timestamp changes nothing.
        ccs.step("""
                INSERT INTO T VALUES('2024-01-01 11:59:59', 'a', 7.0);
                INSERT INTO T VALUES(NULL, 'c', 9.0);""",
                """
                 count | weight
                ----------------
                 1     | -1
                 2     | 1""");
        // Deleting a NULL timestamp row changes nothing either.
        ccs.step("REMOVE FROM T VALUES(NULL, 'a', 2.0);",
                """
                 count | weight
                ----------------""");
        // The window slides to 11:59:45, so 'a's oldest row expires.
        ccs.step("INSERT INTO now VALUES('2024-01-01 12:00:45');",
                """
                 count | weight
                ----------------
                 2     | -1
                 1     | 1""");
        // The window slides past every timestamp, so both groups disappear.
        ccs.step("INSERT INTO now VALUES('2024-01-01 12:01:00');",
                """
                 count | weight
                ----------------
                 1     | -2""");
    }

    @Test
    public void windowNullGroupKeyTest() {
        // A nullable column narrowed by IS NOT NULL, combined with a NOW() filter, and then
        // used both as a GROUP BY key and as an output column.  The key must stay nullable:
        // narrowing it would make the aggregate unwrap a NULL key and panic the worker.
        var ccs = this.getCCS("""
                CREATE TABLE t (
                    ts  TIMESTAMP NOT NULL LATENESS INTERVAL 24 HOURS,
                    k   VARCHAR,
                    v   DECIMAL(38,7)
                );

                CREATE LOCAL VIEW filtered AS
                SELECT * FROM t
                WHERE ts >= NOW() - INTERVAL 1 MINUTE
                  AND k IS NOT NULL;

                CREATE VIEW agg AS
                SELECT k, COUNT(*) FROM filtered GROUP BY k;""").withStringTrim();
        ccs.step("""
                INSERT INTO now VALUES('2024-01-01 12:00:00');
                INSERT INTO t VALUES('2024-01-01 11:59:30', 'a', 1.0);
                INSERT INTO t VALUES('2024-01-01 11:59:40', NULL, 2.0);""",
                """
                 k | count | weight
                --------------------
                 a | 1     | 1""");
        // Retracting a NULL key, as a CDC before-image does.
        ccs.step("REMOVE FROM t VALUES('2024-01-01 11:59:40', NULL, 2.0);",
                """
                 k | count | weight
                --------------------""");
        // The window slides past the surviving row.
        ccs.step("INSERT INTO now VALUES('2024-01-01 12:01:00');",
                """
                 k | count | weight
                --------------------
                 a | 1     | -1""");
        // Only NULL keys, so no group ever forms.
        ccs.step("""
                INSERT INTO t VALUES('2024-01-01 12:00:50', NULL, 3.0);
                INSERT INTO t VALUES('2024-01-01 12:00:55', NULL, 4.0);""",
                """
                 k | count | weight
                --------------------""");
    }

    // Check that the maximum width in a circuit (except inputs) is less than the specified one.
    void checkNarrow(CompilerCircuit cc, int maxWidth) {
        var inner = new InnerVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPType type) {
                if (type.is(DBSPTypeAny.class) || type.is(DBSPTypeFunction.class))
                    return;
                Assert.assertTrue(type.getToplevelFieldCount() < maxWidth);
            }
        };
        var outer = new CircuitDispatcher(cc.compiler, inner, false) {
            @Override
            public void postorder(DBSPSourceTableOperator operator) {
                // skip
            }

            @Override
            public void postorder(DBSPUnaryOperator operator) {
                // Do not analyze operators whose input is the source
                if (operator.input().node().is(DBSPSourceTableOperator.class))
                    return;
                super.postorder(operator);
            }
        };
        cc.visit(outer);
    }

    @Test
    public void deindexOptimize() {
        String sql = """
                create table U (
                  bsin uuid not null,
                  uid varchar,
                  em varchar,
                  site_id varchar,
                  repl varchar,
                  email varchar,
                  ts TIMESTAMP,
                  sts TIMESTAMP
                );
                
                create view seg2c_2
                as select
                    bsin
                from
                    U
                where
                     site_id = 'x'
                    AND (
                       (ts >= NOW() AND
                        ts <= NOW() + INTERVAL 1 months)
                        OR
                        sts >= NOW() - INTERVAL 30 DAYS)
                    ;""";
        var ccs = this.getCCS(sql);
        this.checkNarrow(ccs, 8);
    }

    static final String WIDE_DATA = """
                CREATE TYPE Properties AS (
                   flagA BOOLEAN NULL,
                   flagB BOOLEAN NULL,
                   flagC BOOLEAN NULL,
                   ts1 VARCHAR NULL,
                   ts2 VARCHAR NULL,
                   ts3 VARCHAR NULL,
                   ts4 VARCHAR NULL,
                   ts5 VARCHAR NULL,
                   ts6 VARCHAR NULL,
                   value INT NULL
                );

                CREATE TABLE input_table (
                  key UUID NOT NULL PRIMARY KEY,
                  colA VARCHAR,
                  colB VARCHAR,
                  colC MAP<VARCHAR, VARCHAR>,
                  colD Properties,
                  colE VARCHAR,
                  colF VARCHAR,
                  colG VARCHAR
                );
            
                CREATE FUNCTION CONVERT_TS(d VARCHAR)
                RETURNS TIMESTAMP
                AS PARSE_TIMESTAMP('%m/%e/%Y %H:%M:%S', d);
            
                CREATE LOCAL VIEW V AS
                SELECT
                  key,
                  colA,
                  colB,
                  colC,
                  input_table.colD.flagA,
                  input_table.colD.flagB,
                  input_table.colD.flagC,
                  CONVERT_TS(input_table.colD.ts1) ts1,
                  CONVERT_TS(input_table.colD.ts2) ts2,
                  CONVERT_TS(input_table.colD.ts3) ts3,
                  input_table.colD.ts4,
                  CONVERT_TS(input_table.colD.ts5) ts5,
                  CONVERT_TS(input_table.colD.ts6) ts6,
                  input_table.colD.value,
                  colE,
                  colF,
                  colG
                FROM input_table;
            """;

    @Test
    public void unusedRemoval() {
        String sql = WIDE_DATA + """
                CREATE VIEW V1 AS
                SELECT key
                FROM V
                WHERE
                    colE = 'x'
                    AND V.flagA = TRUE
                    AND V.flagB = TRUE
                    AND V.flagC = TRUE
                    AND (
                        V.ts1 >= NOW() - INTERVAL 180 DAYS
                        OR V.ts2 >= NOW() - INTERVAL 180 DAYS
                        OR V.ts3 >= NOW() - INTERVAL 180 DAYS
                    )
                    AND V.ts4 IS NULL
                    AND (
                        V.ts1 >= NOW() - INTERVAL 180 DAYS
                        OR V.ts3 IS NOT NULL
                    );
                """;
        var cc = this.getCC(sql);
        this.checkNarrow(cc, 10);
    }

    @Test
    public void issue5182() {
        var cc = this.getCC("""
                create table T(
                m map<varchar, varchar>,
                -- three unused fields
                a INT,
                b INT,
                c INT,
                id UUID,
                -- two more unused fields
                d INT,
                e INT);
                
                create view V
                as SELECT
                    S.v,
                    u.id
                FROM
                    T u, unnest(u.m) as S(k, v)
                WHERE S.k = 'x';
                """);
        this.checkNarrow(cc, 4);
    }

    @Test
    public void issue5182a() {
        var cc = this.getCC(WIDE_DATA + """
                create view CE
                as SELECT
                    T.val,
                    V.key
                FROM
                    V, unnest(V.colC) as t(k, val)
                WHERE T.val = 'a';
                """);
        this.checkNarrow(cc, 10);
    }

    @Test
    public void issue5182b() {
        var cc = this.getCC("""
                    CREATE TYPE Properties AS (
                       flagA BOOLEAN NULL,
                       flagB BOOLEAN NULL,
                       flagC BOOLEAN NULL,
                       ts1 VARCHAR NULL,
                       ts2 VARCHAR NULL,
                       ts3 VARCHAR NULL,
                       ts4 VARCHAR NULL,
                       ts5 VARCHAR NULL,
                       ts6 VARCHAR NULL,
                       value INT NULL
                    );
                
                    create type C as (
                       type VARCHAR,
                       value VARCHAR
                    );
    
                    CREATE TABLE input_table (
                      key UUID NOT NULL PRIMARY KEY,
                      colA VARCHAR,
                      colB VARCHAR,
                      colC MAP<VARCHAR, C>,
                      colD Properties,
                      colE VARCHAR,
                      colF VARCHAR,
                      colG VARCHAR
                    );
                
                    CREATE FUNCTION CONVERT_TS(d VARCHAR)
                    RETURNS TIMESTAMP
                    AS PARSE_TIMESTAMP('%m/%e/%Y %H:%M:%S', d);
                
                    CREATE LOCAL VIEW V AS
                    SELECT
                      key,
                      colA,
                      colB,
                      colC,
                      input_table.colD.flagA,
                      input_table.colD.flagB,
                      input_table.colD.flagC,
                      CONVERT_TS(input_table.colD.ts1) ts1,
                      CONVERT_TS(input_table.colD.ts2) ts2,
                      CONVERT_TS(input_table.colD.ts3) ts3,
                      input_table.colD.ts4,
                      CONVERT_TS(input_table.colD.ts5) ts5,
                      CONVERT_TS(input_table.colD.ts6) ts6,
                      input_table.colD.value,
                      colE,
                      colF,
                      colG
                    FROM input_table;
                CREATE VIEW CE AS SELECT
                    t.val.type,
                    V.key
                FROM V, UNNEST(V.colC) AS t(k, val)
                WHERE t.val.type not like '%.com%';""");
        this.checkNarrow(cc, 10);
    }

    @Test
    public void projectionBug() {
        this.getCCS("""
                CREATE TABLE flows(ts TIMESTAMP NOT NULL LATENESS INTERVAL 5 SECONDS)
                WITH ('append_only' = 'true');
                
                CREATE LOCAL VIEW tumble AS SELECT
                            MIN(ts) AS ts_min,
                            MAX(ts) AS ts_max,
                            window_start,
                            window_end
                FROM TABLE(
                        TUMBLE(
                            TABLE flows,
                            DESCRIPTOR(ts),
                            INTERVAL '1' MINUTES
                        )
                    )
                    GROUP BY window_start, window_end;
                
                CREATE VIEW final
                    WITH ('emit_final' = 'window_end')
                    AS SELECT window_start, window_end
                    FROM tumble""");
    }

    @Test
    public void starJoinFlatmapTest() {
        // Check GC for StarJoinFilterMapOperator
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT, y INT LATENESS 1);
                CREATE VIEW V WITH ('emit_final' = 'y')
                AS SELECT
                y,
                MIN(x),
                MAX(x),
                STDDEV(x),
                ARG_MAX(y, x)
                FROM T GROUP BY y
                HAVING y > 1;""");
        // Because of emit_final nothing is emitted in the first step
        ccs.step("INSERT INTO T VALUES(0, 0), (1, 2), (2, 2)", """
                 y | min | max | stddev | arg_max | weight
                -------------------------------------------""");
        ccs.blockForCompaction();
        // Insert one tuple which produces no output yet; output for
        // data inserted so far is now emitted.
        ccs.step("INSERT INTO T VALUES(1, 5)", """
                 y | min | max | stddev | arg_max | weight
                -------------------------------------------
                 2 |   1 |   2 |      1 |       2 | 1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int joins = 0;

            @Override
            public void postorder(DBSPStarJoinFilterMapOperator operator) {
                this.joins++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.joins);
            }
        });
    }

    @Test
    public void testEmitFinalStarJoin() {
        // Test waterline propagation through star join.
        // This will fail if propagation is not good enough because of the 'emit_final' view annotation.
        this.getCCS("""
                CREATE TABLE T (
                  ts TIMESTAMP NOT NULL LATENESS INTERVAL 5 MINUTE,
                  a VARCHAR NOT NULL
                );
                
                CREATE TABLE flows (
                    ts TIMESTAMP NOT NULL LATENESS INTERVAL 5 SECONDS,
                    src VARCHAR NOT NULL,
                    sequence_number BIGINT
                );
                
                CREATE LOCAL VIEW tumble AS
                    SELECT
                            window_start,
                            window_end,
                            MIN(ts) AS ts_min,
                            MAX(ts) AS ts_max,
                            window_end - INTERVAL 5 MINUTE as delayed_window_end,
                            src,
                            MAX(sequence_number) AS sequence_number
                    FROM TABLE(
                        TUMBLE(
                            TABLE flows,
                            DESCRIPTOR(ts),
                            INTERVAL '1' MINUTES
                        )
                    )
                    GROUP BY src, window_start, window_end;
                
                CREATE VIEW final
                    WITH ('emit_final' = 'delayed_window_end')
                    AS SELECT *
                    FROM tumble
                     LEFT ASOF JOIN T
                        MATCH_CONDITION(tumble.delayed_window_end >= T.ts)
                        ON tumble.src = T.a;""");
    }

    @Test
    public void issue5811() {
        var ccs = this.getCCS("""
                CREATE TABLE purchase (
                  ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                  amount BIGINT
                ) WITH ('append_only' = 'true');
                
                CREATE MATERIALIZED VIEW join_lateness_view
                AS SELECT
                  a.ts AS a_ts,
                  a.amount + b.amount AS total
                FROM purchase a
                JOIN purchase b
                ON a.ts = b.ts;""");
        ccs.step("INSERT INTO purchase VALUES(TIMESTAMP '2020-01-01 10:00:00', 10)", """
                  ts                  | amount | weight
                 ----------------------------------------
                  2020-01-01 10:00:00 | 20     | 1""");
        // Insert late value, no change
        ccs.step("INSERT INTO purchase VALUES(TIMESTAMP '2020-01-01 8:00:00', 10)", """
                  ts                  | amount | weight
                 ----------------------------------------""");
        ccs.step("REMOVE FROM purchase VALUES(TIMESTAMP '2020-01-01 10:00:00', 10)", """
                  ts                  | amount | weight
                 ----------------------------------------
                  2020-01-01 10:00:00 | 20     | -1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int gc = 0;

            @Override
            public void postorder(DBSPIntegrateTraceRetainKeysOperator node) {
                this.gc++;
            }

            @Override
            public void endVisit() {
                // If MergeGC didn't work, this would return 2 --
                // but we wouldn't get to this point anyway.
                Assert.assertEquals(1, this.gc);
            }
        });
    }

    /** A view with LATENESS computed from error_view and with LATENESS.  Its own late rows
     * are not reported, as documented in docs/sql/system.md. */
    @Test
    public void latenessViewOverErrorView() {
        var cc = this.getCC("""
                CREATE TABLE err_source(x INT, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                CREATE VIEW err_pass AS SELECT * FROM err_source;
                CREATE VIEW err_late AS
                SELECT table_or_view_name, message, metadata, CAST(message AS TIMESTAMP) AS ts FROM error_view;
                LATENESS err_late.ts INTERVAL 1 HOUR;""");
        cc.visit(new CircuitVisitor(cc.compiler) {
            int filters = 0;
            final Set<OutputPort> errorPortsRead = new HashSet<>();

            @Override
            public void postorder(DBSPOperator operator) {
                if (operator.is(DBSPControlledKeyFilterOperator.class))
                    this.filters++;
                for (OutputPort input : operator.inputs)
                    if (input.node().is(DBSPControlledKeyFilterOperator.class) && input.port() == 1)
                        this.errorPortsRead.add(input);
            }

            @Override
            public void endVisit() {
                // One filter for the table, one for the view over error_view
                Assert.assertEquals(2, this.filters);
                // Only the table's late rows reach error_view
                Assert.assertEquals(1, this.errorPortsRead.size());
            }
        });
    }

    /** Run the same steps on the program with and without its LATENESS clause.
     * No input row is late, so both programs must produce the same outputs. */
    void runWithAndWithoutLateness(String sql, Consumer<CompilerCircuitStream> steps) {
        Assert.assertTrue(sql.contains(" LATENESS 10"));
        for (String program : List.of(sql, sql.replace(" LATENESS 10", ""))) {
            CompilerCircuitStream ccs = this.getCCS(program).compactAfterEachStep();
            steps.accept(ccs);
        }
    }

    /** A row inserted above the waterline changes the LEAD of its predecessor,
     * which can be below the waterline.  Expected outputs validated with Postgres. */
    void checkLeadBelowWaterline(String lead) {
        String sql = """
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, v BIGINT NOT NULL);
                CREATE LOCAL VIEW V AS SELECT ts, LEAD_CALL AS nv FROM t;
                CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;"""
                .replace("LEAD_CALL", lead);
        // Comments show V
        this.runWithAndWithoutLateness(sql, ccs -> {
            ccs.step("INSERT INTO t VALUES(10, 1);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(50, 2);",
                    //  ts  | nv
                    // ----------
                    //  10  | 2
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | -1
                     10 | 2 | 1
                     50 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(45, 3);",
                    //  ts  | nv
                    // ----------
                    //  10  | 3
                    //  45  | 2
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 2 | -1
                     10 | 3 | 1
                     45 | 2 | 1""");
        });
    }

    @Test
    public void issue7236() {
        // LEAD with ASC and LAG with DESC produce the same result
        this.checkLeadBelowWaterline("LEAD(v, 1, 0) OVER (ORDER BY ts)");
        this.checkLeadBelowWaterline("LAG(v, 1, 0) OVER (ORDER BY ts DESC)");
    }

    /** A row with a NULL sort column is never late.  With LAG and NULLS FIRST, or LEAD and
     * NULLS LAST, the rows that such a row changes are non-NULL rows, which can be below
     * the waterline.  Expected outputs validated with Postgres. */
    void checkNullBelowWaterline(String lag) {
        String sql = """
                CREATE TABLE t (ts BIGINT LATENESS 10, v BIGINT NOT NULL);
                CREATE LOCAL VIEW V AS SELECT ts, LAG_CALL AS nv FROM t;
                CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;"""
                .replace("LAG_CALL", lag);
        // Comments show V
        this.runWithAndWithoutLateness(sql, ccs -> {
            ccs.step("INSERT INTO t VALUES(10, 1);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(50, 2);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    //  50  | 1
                    """
                     ts | m | weight
                    -----------------
                     50 | 1 | 1""");
            // The NULL row becomes the neighbor of 10, which is below the waterline 40
            ccs.step("INSERT INTO t VALUES(NULL, 3);",
                    //  ts  | nv
                    // ----------
                    //  NULL| 0
                    //  10  | 3
                    //  50  | 1
                    """
                     ts  | m | weight
                    ------------------
                     10  | 0 | -1
                     10  | 3 | 1
                     NULL| 0 | 1""");
        });
    }

    @Test
    public void issue7236NullsFirst() {
        this.checkNullBelowWaterline("LAG(v, 1, 0) OVER (ORDER BY ts NULLS FIRST)");
        this.checkNullBelowWaterline("LEAD(v, 1, 0) OVER (ORDER BY ts DESC NULLS LAST)");
    }

    /** A LAG sorted on a column without LATENESS changes rows with any timestamp.
     * Expected outputs validated with Postgres. */
    @Test
    public void issue7236OtherSortColumn() {
        String sql = """
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, v BIGINT NOT NULL);
                CREATE LOCAL VIEW V AS SELECT ts, LAG(v, 1, 0) OVER (ORDER BY v) AS nv FROM t;
                CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;""";
        // Comments show V
        this.runWithAndWithoutLateness(sql, ccs -> {
            ccs.step("INSERT INTO t VALUES(10, 5);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(50, 1);",
                    //  ts  | nv
                    // ----------
                    //  10  | 1
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | -1
                     10 | 1 | 1
                     50 | 0 | 1""");
            // 45 is not late; in the order of v it becomes the predecessor of 10
            ccs.step("INSERT INTO t VALUES(45, 3);",
                    //  ts  | nv
                    // ----------
                    //  10  | 3
                    //  45  | 1
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 1 | -1
                     10 | 3 | 1
                     45 | 1 | 1""");
        });
    }

    /** Only the first sort column can keep its waterline; here it is v DESC, so ts has none.
     * Expected outputs validated with Postgres. */
    @Test
    public void issue7236MultiColumnSort() {
        String sql = """
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, v BIGINT NOT NULL, w BIGINT NOT NULL);
                CREATE LOCAL VIEW V AS SELECT ts, LAG(w, 1, 0) OVER (ORDER BY v DESC, ts) AS nv FROM t;
                CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;""";
        // Comments show V
        this.runWithAndWithoutLateness(sql, ccs -> {
            ccs.step("INSERT INTO t VALUES(10, 5, 1);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(50, 9, 2);",
                    //  ts  | nv
                    // ----------
                    //  10  | 2
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | -1
                     10 | 2 | 1
                     50 | 0 | 1""");
            // 45 is not late; in the order of v DESC it becomes the predecessor of 10
            ccs.step("INSERT INTO t VALUES(45, 7, 3);",
                    //  ts  | nv
                    // ----------
                    //  10  | 3
                    //  45  | 2
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 2 | -1
                     10 | 3 | 1
                     45 | 2 | 1""");
        });
    }

    /** Issue 8121: a join reads the output of an aggregate whose output integral is garbage
     * collected.  Table b has no LATENESS, so a row of b is never late, and it can match a
     * group below the waterline of ts.  Expected outputs validated with Postgres. */
    @Test
    public void issue8121JoinOfAggregateOutput() {
        String sql = """
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, x INT);
                CREATE TABLE b (k BIGINT, y INT);
                CREATE LOCAL VIEW A AS SELECT ts, COUNT(*) AS c FROM t GROUP BY ts;
                CREATE VIEW V AS SELECT A.ts, A.c, b.y FROM A JOIN b ON A.ts = b.k;""";
        this.runWithAndWithoutLateness(sql, ccs -> {
            // Enough steps for the compaction after each step to prune the integrals
            for (int ts = 100; ts <= 4000; ts += 100)
                ccs.step("INSERT INTO t VALUES(" + ts + ", 1);", """
                         ts | c | y | weight
                        ---------------------""");
            ccs.step("INSERT INTO b VALUES(100, 7);", """
                     ts | c | y | weight
                    ---------------------
                     100 | 1 | 7 | 1""");
        });
    }

    /** LEAD within a partition changes the predecessor in the same partition.
     * Expected outputs validated with Postgres. */
    @Test
    public void issue7236Partitioned() {
        String sql = """
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, k BIGINT NOT NULL, v BIGINT NOT NULL);
                CREATE LOCAL VIEW V AS SELECT ts, LEAD(v, 1, 0) OVER (PARTITION BY k ORDER BY ts) AS nv FROM t;
                CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;""";
        // Comments show V
        this.runWithAndWithoutLateness(sql, ccs -> {
            ccs.step("INSERT INTO t VALUES(10, 1, 1);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(20, 2, 5);",
                    //  ts  | nv
                    // ----------
                    //  10  | 0
                    //  20  | 0
                    """
                     ts | m | weight
                    -----------------
                     20 | 0 | 1""");
            ccs.step("INSERT INTO t VALUES(50, 1, 2);",
                    //  ts  | nv
                    // ----------
                    //  10  | 2
                    //  20  | 0
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 0 | -1
                     10 | 2 | 1
                     50 | 0 | 1""");
            // 45 is not late; in partition 1 it becomes the successor of 10
            ccs.step("INSERT INTO t VALUES(45, 1, 3);",
                    //  ts  | nv
                    // ----------
                    //  10  | 3
                    //  20  | 0
                    //  45  | 2
                    //  50  | 0
                    """
                     ts | m | weight
                    -----------------
                     10 | 2 | -1
                     10 | 3 | 1
                     45 | 2 | 1""");
        });
    }

    /** LAG and LEAD that change rows on the ascending side of the sort column keep its waterline. */
    @Test
    public void issue7236KeepsWaterline() {
        String[][] cases = {
                { "NOT NULL", "LAG(v, 1, 0) OVER (ORDER BY ts)" },
                { "NOT NULL", "LEAD(v, 1, 0) OVER (ORDER BY ts DESC)" },
                { "", "LAG(v, 1, 0) OVER (ORDER BY ts NULLS LAST)" },
                { "", "LEAD(v, 1, 0) OVER (ORDER BY ts DESC NULLS FIRST)" },
        };
        for (String[] c : cases) {
            String sql = """
                    CREATE TABLE t (ts BIGINT NULLABILITY LATENESS 10, v BIGINT NOT NULL);
                    CREATE LOCAL VIEW V AS SELECT ts, LAG_CALL AS nv FROM t;
                    CREATE VIEW C AS SELECT ts, MAX(nv) AS m FROM V GROUP BY ts;"""
                    .replace("NULLABILITY", c[0])
                    .replace("LAG_CALL", c[1]);
            CompilerCircuit cc = this.getCC(sql);
            cc.visit(new CircuitVisitor(cc.compiler) {
                int retainKeys = 0;

                @Override
                public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) {
                    this.retainKeys++;
                }

                @Override
                public void endVisit() {
                    // The LAG input and the GROUP BY integral
                    Assert.assertEquals(c[1], 2, this.retainKeys);
                }
            });
        }
    }

    /** DATEDIFF(DAY, d, literal) decreases as d grows, so it has no waterline.
     * The program runs with and without LATENESS; no input row is late. */
    @Test
    public void datediffLiteralSecond() {
        String sql = """
                CREATE TABLE T (ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                CREATE VIEW V AS SELECT DATEDIFF(DAY, CAST(ts AS DATE), DATE '2030-01-01') AS d, COUNT(*) AS c
                FROM T GROUP BY DATEDIFF(DAY, CAST(ts AS DATE), DATE '2030-01-01');""";
        for (String program : new String[] { sql, sql.replace(" LATENESS INTERVAL 1 HOUR", "") }) {
            var ccs = this.getCCS(program).compactAfterEachStep();
            ccs.step("INSERT INTO T VALUES('2024-01-10 12:00:00');", """
                     d    | c | weight
                    ---------------------
                     2183 | 1 | 1""");
            ccs.step("INSERT INTO T VALUES('2024-01-20 12:00:00');", """
                     d    | c | weight
                    ---------------------
                     2173 | 1 | 1""");
            ccs.step("INSERT INTO T VALUES('2024-01-20 13:00:00');", """
                     d    | c | weight
                    ---------------------
                     2173 | 1 | -1
                     2173 | 2 | 1""");
        }
    }

    /** DATEDIFF(unit, constant, d) grows with d, so the GROUP BY keeps a waterline. */
    @Test
    public void datediffConstantFirst() {
        String[][] cases = {
                { "DAY", "DATE '2000-01-01'" },
                { "MONTH", "DATE '2000-01-01'" },
                { "QUARTER", "DATE '2000-01-01'" },
                { "DAY", "CAST(TIMESTAMP '2000-01-01 00:00:00' AS DATE)" },
        };
        for (String[] c : cases) {
            String unit = c[0] + " " + c[1];
            String sql = """
                    CREATE TABLE T (ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR);
                    CREATE VIEW V AS SELECT COUNT(*) AS c FROM T
                    GROUP BY DATEDIFF(UNIT, FIRST, CAST(ts AS DATE));"""
                    .replace("UNIT", c[0])
                    .replace("FIRST", c[1]);
            CompilerCircuit cc = this.getCC(sql);
            cc.visit(new CircuitVisitor(cc.compiler) {
                int retainKeys = 0;

                @Override
                public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) {
                    this.retainKeys++;
                }

                @Override
                public void endVisit() {
                    Assert.assertEquals(unit, 1, this.retainKeys);
                }
            });
        }
    }

    @Test
    public void issue7212() {
        var ccs = this.getCCS("""
                CREATE TABLE T(k INT NOT NULL, a INT);
                CREATE TABLE S(k INT NOT NULL, b INT);
                CREATE VIEW V AS SELECT * FROM T WHERE T.a NOT IN (SELECT S.b FROM S WHERE S.k = T.k);""");
        // Expected outputs validated with Postgres
        // k=1: a matches; k=2: no match; k=3: a is NULL; k=4: NULL in S;
        // k=5 and k=6: no S rows, so NOT IN is TRUE even for a NULL a
        ccs.step("""
                INSERT INTO T VALUES (1, 10), (2, 20), (3, NULL), (4, 40), (5, 50), (6, NULL);
                INSERT INTO S VALUES (1, 10), (1, 20), (2, 30), (3, 30), (4, NULL), (4, 41);""", """
                 k | a    | weight
                -------------------
                 2 | 20   | 1
                 5 | 50   | 1
                 6 |NULL  | 1""");
        ccs.step("INSERT INTO S VALUES (2, 20);", """
                 k | a  | weight
                -----------------
                 2 | 20 | -1""");
        ccs.step("REMOVE FROM S VALUES (4, NULL);", """
                 k | a  | weight
                -----------------
                 4 | 40 | 1""");
        ccs.step("INSERT INTO S VALUES (6, 1);", """
                 k | a    | weight
                -------------------
                 6 |NULL  | -1""");
    }

    @Test
    public void issue8033() {
        // Every grouping set () produces one row, also for an empty input
        var ccs = this.getCCS("""
                CREATE TABLE orders (id INT NOT NULL, cust INT, amount INT NOT NULL, status VARCHAR);
                CREATE VIEW r AS SELECT status, cust, COUNT(*) AS n, SUM(amount) AS s, GROUPING(status, cust) AS g
                FROM orders GROUP BY ROLLUP(status, cust);
                CREATE VIEW c AS SELECT status, cust, COUNT(*) AS n FROM orders GROUP BY CUBE(status, cust);
                CREATE VIEW gs AS SELECT status, cust, COUNT(*) AS n
                FROM orders GROUP BY GROUPING SETS ((status), (cust), ());
                CREATE VIEW d AS SELECT status, COUNT(*) AS n FROM orders GROUP BY GROUPING SETS ((), (), (status));
                CREATE VIEW na AS SELECT status FROM orders GROUP BY ROLLUP(status);
                CREATE VIEW dr AS SELECT status, SUM(amount) AS s, COUNT(DISTINCT cust) AS dc, COUNT(*) AS n
                FROM orders GROUP BY ROLLUP(status);""").withStringTrim();
        // Expected outputs validated with Postgres
        ccs.stepMultiView("", Map.of(
                "r", """
                 status | cust | n | s    | g | weight
                ---------------------------------------
                NULL    |NULL  | 0 |NULL  | 3 | 1""",
                "c", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | 1""",
                "gs", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | 1""",
                "d", """
                 status | n | weight
                --------------------
                NULL    | 0 | 2""",
                "na", """
                 status | weight
                ----------------
                NULL    | 1""",
                "dr", """
                 status | s    | dc | n | weight
                --------------------------------
                NULL    |NULL  | 0  | 0 | 1"""));
        ccs.stepMultiView("INSERT INTO orders VALUES (1, 2, 5, 'paid');", Map.of(
                "r", """
                 status | cust | n | s    | g | weight
                ---------------------------------------
                NULL    |NULL  | 0 |NULL  | 3 | -1
                NULL    |NULL  | 1 | 5    | 3 | 1
                 paid   |NULL  | 1 | 5    | 1 | 1
                 paid   | 2    | 1 | 5    | 0 | 1""",
                "c", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | -1
                NULL    |NULL  | 1 | 1
                NULL    | 2    | 1 | 1
                 paid   |NULL  | 1 | 1
                 paid   | 2    | 1 | 1""",
                "gs", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | -1
                NULL    |NULL  | 1 | 1
                NULL    | 2    | 1 | 1
                 paid   |NULL  | 1 | 1""",
                "d", """
                 status | n | weight
                --------------------
                NULL    | 0 | -2
                NULL    | 1 | 2
                 paid   | 1 | 1""",
                "na", """
                 status | weight
                ----------------
                 paid   | 1""",
                "dr", """
                 status | s    | dc | n | weight
                --------------------------------
                NULL    |NULL  | 0  | 0 | -1
                NULL    | 5    | 1  | 1 | 1
                 paid   | 5    | 1  | 1 | 1"""));
        // Deleting the only row restores the output of the empty input
        ccs.stepMultiView("REMOVE FROM orders VALUES (1, 2, 5, 'paid');", Map.of(
                "r", """
                 status | cust | n | s    | g | weight
                ---------------------------------------
                NULL    |NULL  | 0 |NULL  | 3 | 1
                NULL    |NULL  | 1 | 5    | 3 | -1
                 paid   |NULL  | 1 | 5    | 1 | -1
                 paid   | 2    | 1 | 5    | 0 | -1""",
                "c", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | 1
                NULL    |NULL  | 1 | -1
                NULL    | 2    | 1 | -1
                 paid   |NULL  | 1 | -1
                 paid   | 2    | 1 | -1""",
                "gs", """
                 status | cust | n | weight
                ---------------------------
                NULL    |NULL  | 0 | 1
                NULL    |NULL  | 1 | -1
                NULL    | 2    | 1 | -1
                 paid   |NULL  | 1 | -1""",
                "d", """
                 status | n | weight
                --------------------
                NULL    | 0 | 2
                NULL    | 1 | -2
                 paid   | 1 | -1""",
                "na", """
                 status | weight
                ----------------
                 paid   | -1""",
                "dr", """
                 status | s    | dc | n | weight
                --------------------------------
                NULL    |NULL  | 0  | 0 | 1
                NULL    | 5    | 1  | 1 | -1
                 paid   | 5    | 1  | 1 | -1"""));
    }

    /** Variance of large DOUBLE values with small deviations.
     * Validated on Postgres */
    @Test
    public void issue8258() {
        var ccs = this.getCCS("""
                CREATE TABLE samples (example INT NOT NULL, t BIGINT NOT NULL, x DOUBLE NOT NULL);
                CREATE VIEW wins AS
                SELECT t, CAST(ROUND(vp, 2) AS VARCHAR) AS vp, CAST(ROUND(sp, 4) AS VARCHAR) AS sp
                FROM (SELECT t, VAR_POP(x) OVER w AS vp, STDDEV_POP(x) OVER w AS sp
                      FROM samples
                      WINDOW w AS (PARTITION BY example ORDER BY t ROWS BETWEEN 4 PRECEDING AND CURRENT ROW))
                WHERE t >= 4;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO samples VALUES (1, 0, 1445191307978), (1, 1, 1445191308963),
                (1, 2, 1445191308963), (1, 3, 1445191309228), (1, 4, 1445191310353);""", """
                 t | vp        | sp
                ---------------------------
                 4 | 576554.0  | 759.3115""");
        ccs.stepWeightOne("INSERT INTO samples VALUES (1, 5, 1445191311377);", """
                 t | vp        | sp
                ---------------------------
                 5 | 903673.76 | 950.6176""");

        ccs = this.getCCS("""
                CREATE TABLE s (g INT NOT NULL, x DOUBLE NOT NULL);
                CREATE VIEW groups AS
                SELECT g, CAST(ROUND(VAR_POP(x), 2) AS VARCHAR) AS vp,
                       CAST(ROUND(VAR_SAMP(x), 2) AS VARCHAR) AS vs,
                       CAST(ROUND(STDDEV_POP(x), 4) AS VARCHAR) AS sp,
                       CAST(ROUND(STDDEV_SAMP(x), 4) AS VARCHAR) AS ss
                FROM s GROUP BY g;""").withStringTrim();
        ccs.stepWeightOne("""
                INSERT INTO s VALUES (1, 1609459229000), (1, 1609459236000), (1, 1609459243000),
                (1, 1609459244000), (1, 1609459247000), (2, 1609459229000);""", """
                 g | vp         | vs         | sp        | ss
                -------------------------------------------------------
                 1 | 42160000.0 | 52700000.0 | 6493.0732 | 7259.4766
                 2 | 0.0        |NULL        | 0.0       |NULL""");
    }

    /** Window variance of integers, where some frames hold only NULL values.
     * Validated on Postgres */
    @Test
    public void issue8258a() {
        var ccs = this.getCCS("""
                CREATE TABLE s (t INT NOT NULL, x INT);
                CREATE VIEW v AS
                SELECT t, VAR_POP(x) OVER w AS vp, VAR_SAMP(x) OVER w AS vs
                FROM s
                WINDOW w AS (ORDER BY t ROWS BETWEEN 2 PRECEDING AND CURRENT ROW);""");
        ccs.stepWeightOne("INSERT INTO s VALUES (1, NULL), (2, 2), (3, 4), (4, NULL), (5, 6);", """
                 t | vp | vs
                -------------
                 1 |NULL|NULL
                 2 | 0  |NULL
                 3 | 1  | 2
                 4 | 1  | 2
                 5 | 1  | 2""");
    }

    /** Infinities and NaN, which are not equal to their mean */
    @Test
    public void issue8658() {
        // Validated on Postgres
        String aggregates = """
                CAST(VAR_POP(x) %1$s AS VARCHAR) AS vp, CAST(STDDEV_POP(x) %1$s AS VARCHAR) AS dp,
                CAST(COVAR_POP(x, y) %1$s AS VARCHAR) AS cp, CAST(VAR_SAMP(x) %1$s AS VARCHAR) AS vs,
                CAST(COVAR_SAMP(x, y) %1$s AS VARCHAR) AS cs, CAST(REGR_SXX(x, y) %1$s AS VARCHAR) AS xx,
                CAST(REGR_SYY(x, y) %1$s AS VARCHAR) AS yy
                """;
        var ccs = this.getCCS("CREATE TABLE t (k INT, x DOUBLE, y DOUBLE);\n" +
                "CREATE VIEW grouped AS SELECT k, " + aggregates.formatted("") + "FROM t GROUP BY k;\n" +
                "CREATE VIEW windows AS SELECT k, " + aggregates.formatted("OVER (PARTITION BY k)") + "FROM t;")
                .withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO t VALUES (1, 'Infinity', '0'), (2, 'NaN', '0'), (3, 'Infinity', '0'), (3, 'Infinity', '0'),
                (4, 'Infinity', '0'), (4, '3', '2'), (5, 'Infinity', '0'), (5, '-Infinity', '0'), (6, '3', '1'),
                (6, '5', '1'), (7, '1', 'Infinity'), (8, 'NaN', '1'), (8, '2', '3');""", Map.of("grouped", """
                 k | vp  | dp  | cp  | vs  | cs  | xx  | yy  | weight
                -------------------------------------------------------
                 1 | NaN | NaN | NaN |NULL |NULL | 0.0 | NaN | 1
                 2 | NaN | NaN | NaN |NULL |NULL | 0.0 | NaN | 1
                 3 | NaN | NaN | NaN | NaN | NaN | 0.0 | NaN | 1
                 4 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | 1
                 5 | NaN | NaN | NaN | NaN | NaN | 0.0 | NaN | 1
                 6 | 1.0 | 1.0 | 0.0 | 2.0 | 0.0 | 0.0 | 2.0 | 1
                 7 | 0.0 | 0.0 | NaN |NULL |NULL | NaN | 0.0 | 1
                 8 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | 1""", "windows", """
                 k | vp  | dp  | cp  | vs  | cs  | xx  | yy  | weight
                -------------------------------------------------------
                 1 | NaN | NaN | NaN |NULL |NULL | 0.0 | NaN | 1
                 2 | NaN | NaN | NaN |NULL |NULL | 0.0 | NaN | 1
                 3 | NaN | NaN | NaN | NaN | NaN | 0.0 | NaN | 2
                 4 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | 2
                 5 | NaN | NaN | NaN | NaN | NaN | 0.0 | NaN | 2
                 6 | 1.0 | 1.0 | 0.0 | 2.0 | 0.0 | 0.0 | 2.0 | 2
                 7 | 0.0 | 0.0 | NaN |NULL |NULL | NaN | 0.0 | 1
                 8 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | 2"""));
        ccs.stepMultiView("REMOVE FROM t VALUES (4, 'Infinity', '0');", Map.of("grouped", """
                 k | vp  | dp  | cp  | vs  | cs  | xx  | yy  | weight
                -------------------------------------------------------
                 4 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | -1
                 4 | 0.0 | 0.0 | 0.0 |NULL |NULL | 0.0 | 0.0 | 1""", "windows", """
                 k | vp  | dp  | cp  | vs  | cs  | xx  | yy  | weight
                -------------------------------------------------------
                 4 | NaN | NaN | NaN | NaN | NaN | 2.0 | NaN | -2
                 4 | 0.0 | 0.0 | 0.0 |NULL |NULL | 0.0 | 0.0 | 1"""));
    }

    /** ARG_MIN and ARG_MAX are NULL when all the compared values are NULL */
    @Test
    public void issue8634() {
        // Validated on DuckDB
        String views = """
                CREATE LOCAL VIEW g AS SELECT item,
                   ARG_MIN(bidder, price) AS mi, ARG_MAX(bidder, price) AS ma,
                   ARG_MIN(b, price) AS bmi, ARG_MAX(b, price) AS bma, ARG_MIN(b, n) AS nmi,
                   ARG_MIN(b, price) FILTER (WHERE n > 1) AS fmi, ARG_MAX(b, price) FILTER (WHERE n > 1) AS fma,
                   ARG_MIN(b, r) AS rmi, ARG_MAX(r, price) AS rma
                   FROM bids GROUP BY item;
                CREATE LOCAL VIEW a AS SELECT ARG_MIN(b, price) AS ami, ARG_MAX(b, price) AS ama FROM bids WHERE item = 2;
                CREATE VIEW v AS SELECT * FROM g CROSS JOIN a;""";
        String table = """
                CREATE TABLE bids (item INT, bidder VARCHAR, price INT, b VARCHAR NOT NULL, n INT NOT NULL, r ROW(k INT))""";
        String insert = """
                INSERT INTO bids VALUES
                (1, 'Ann', NULL, 'a', 1, NULL), (1, 'Bob', 20, 'b', 2, ROW(20)), (1, 'Cid', 50, 'c', 3, ROW(50)),
                (2, 'Dan', NULL, 'd', 1, NULL), (2, 'Eve', NULL, 'e', 2, NULL);""";
        String expected = """
                 item | mi  | ma  | bmi | bma | nmi | fmi | fma | rmi | rma    | ami | ama | weight
                -----------------------------------------------------------------------------------
                 1    | Bob | Cid | b   | c   | a   | b   | c   | b   | { 50 } |NULL |NULL | 1
                 2    |NULL |NULL |NULL |NULL | d   |NULL |NULL |NULL |NULL    |NULL |NULL | 1""";
        this.getCCS(table + " WITH ('append_only' = 'true');\n" + views).withStringTrim()
                .step(insert, expected);

        var ccs = this.getCCS(table + ";\n" + views).withStringTrim();
        ccs.step(insert, expected);
        // Group 1 has only NULL prices, group 2 receives a price
        ccs.step("""
                REMOVE FROM bids VALUES (1, 'Bob', 20, 'b', 2, ROW(20)), (1, 'Cid', 50, 'c', 3, ROW(50));
                INSERT INTO bids VALUES (2, 'Hal', 9, 'h', 3, ROW(9));""", """
                 item | mi  | ma  | bmi | bma | nmi | fmi | fma | rmi | rma    | ami | ama | weight
                -----------------------------------------------------------------------------------
                 1    | Bob | Cid | b   | c   | a   | b   | c   | b   | { 50 } |NULL |NULL | -1
                 2    |NULL |NULL |NULL |NULL | d   |NULL |NULL |NULL |NULL    |NULL |NULL | -1
                 1    |NULL |NULL |NULL |NULL | a   |NULL |NULL |NULL |NULL    | h   | h   | 1
                 2    | Hal | Hal | h   | h   | d   | h   | h   | h   | { 9 }  | h   | h   | 1""");
    }

    /** ARG_MIN and ARG_MAX over a window are NULL when all the compared values in the frame are NULL */
    @Test
    public void issue8634window() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE bids (item INT, price INT, b VARCHAR NOT NULL, n INT NOT NULL);
                CREATE VIEW v AS SELECT item, n,
                   ARG_MIN(b, price) OVER (PARTITION BY item ORDER BY n) AS mi,
                   ARG_MAX(b, price) OVER (PARTITION BY item ORDER BY n) AS ma
                   FROM bids;""").withStringTrim();
        ccs.step("""
                INSERT INTO bids VALUES (1, NULL, 'a', 1), (1, 20, 'b', 2), (1, 50, 'c', 3),
                (2, NULL, 'd', 1), (2, NULL, 'e', 2);""", """
                 item | n | mi  | ma  | weight
                ------------------------------
                 1    | 1 |NULL |NULL | 1
                 1    | 2 | b   | b   | 1
                 1    | 3 | b   | c   | 1
                 2    | 1 |NULL |NULL | 1
                 2    | 2 |NULL |NULL | 1""");
    }

    /** AVG over a frame that changes when a row is deleted, and over a frame that has only NULLs */
    @Test
    public void issue8632() {
        // Validated on Postgres, with the averages of integers and DECIMALs truncated
        var ccs = this.getCCS("""
                CREATE TABLE t (g INT, o INT NOT NULL, i TINYINT, u BIGINT UNSIGNED, b BIGINT, d DECIMAL(4, 2), f DOUBLE, r REAL);
                CREATE VIEW v AS SELECT g, o, AVG(i) OVER w AS ai, AVG(u) OVER w AS au, AVG(b) OVER w AS ab,
                AVG(d) OVER w AS ad, AVG(f) OVER w AS af, AVG(r) OVER w AS ar, SUM(r) OVER w AS sr
                FROM t WINDOW w AS (PARTITION BY g ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW);""");
        ccs.step("""
                INSERT INTO t VALUES (1, 1, 100, 18446744073709551615, 9223372036854775807, 99.99, 1, 1),
                (1, 2, 101, 18446744073709551613, 9223372036854775805, 99.96, 2, 2),
                (1, 3, NULL, NULL, NULL, NULL, NULL, NULL), (1, 4, NULL, NULL, NULL, NULL, NULL, NULL);""", """
                 g | o | ai  | au                   | ab                  | ad    | af  | ar  | sr | weight
                -----------------------------------------------------------------------------------------
                 1 | 1 | 100 | 18446744073709551615 | 9223372036854775807 | 99.99 | 1   | 1   | 1  | 1
                 1 | 2 | 100 | 18446744073709551614 | 9223372036854775806 | 99.97 | 1.5 | 1.5 | 3  | 1
                 1 | 3 | 101 | 18446744073709551613 | 9223372036854775805 | 99.96 | 2   | 2   | 2  | 1
                 1 | 4 |     |                      |                     |       |     |     |    | 1""");
        ccs.step("REMOVE FROM t VALUES (1, 1, 100, 18446744073709551615, 9223372036854775807, 99.99, 1, 1);", """
                 g | o | ai  | au                   | ab                  | ad    | af  | ar  | sr | weight
                -----------------------------------------------------------------------------------------
                 1 | 1 | 100 | 18446744073709551615 | 9223372036854775807 | 99.99 | 1   | 1   | 1  | -1
                 1 | 2 | 100 | 18446744073709551614 | 9223372036854775806 | 99.97 | 1.5 | 1.5 | 3  | -1
                 1 | 2 | 101 | 18446744073709551613 | 9223372036854775805 | 99.96 | 2   | 2   | 2  | 1""");
    }
}
