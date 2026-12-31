package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.circuit.annotation.JoinStrategy;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperatorBase;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPFold;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPMinMax;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.statement.DBSPStaticItem;
import org.dbsp.util.HashString;
import org.dbsp.util.NullPrintStream;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class Regression2Tests extends SqlIoTest {
    @Test
    public void issue5479() {
        this.getCCS("""
                CREATE TABLE tbl(mapp MAP<VARCHAR, INT>);
                
                CREATE MATERIALIZED VIEW v AS
                SELECT mapp FROM tbl MINUS
                SELECT MAP['a', 2] FROM tbl;""");
    }

    @Test
    public void issue5425() {
        this.statementsFailingInCompilation("""
                CREATE TABLE  tbl(
                arr VARCHAR ARRAY);
                
                CREATE MATERIALIZED VIEW v AS SELECT * FROM TABLE(
                HOP(TABLE tbl, DESCRIPTOR(arr[1]), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE));""",
                "The argument of DESCRIPTOR must be a simple identifier");
    }

    @Test
    public void issue5484() {
        this.getCCS("""
                CREATE TYPE user_def AS(i1 INT, v1 VARCHAR NULL);
                CREATE TABLE tbl(udt user_def);
                
                CREATE MATERIALIZED VIEW v AS
                SELECT udt FROM tbl
                INTERSECT
                SELECT (5, NULL) FROM tbl;""");
    }

    @Test
    public void issue5493() {
        this.getCCS("""
                CREATE TABLE tbl(mapp MAP<VARCHAR, INT>);
                
                CREATE MATERIALIZED VIEW v AS SELECT
                SAFE_CAST(mapp AS MAP<VARCHAR, VARCHAR>) AS to_map
                FROM tbl;""");
    }

    @Test
    public void checkNowChainAggregateHash() {
        /* The circuit generated for a NOW operator is always the same:
           input -> map_index -> chain_aggregate.  This test ensures that the
           Merkle hash computation does not change for the chain_aggregate.
           This can happen, for example, when the Rust code generated for any
           of its sources changes.  This is problematic because this would require
           boostrapping such circuits from the NOW() source, which is never materialized --
           this would make the circuits impossible to restart after an upgrade of the compiler.
         */
        var ccs = this.getCCS("""
                CREATE TABLE T(x TIMESTAMP, y INT);
                CREATE VIEW V AS SELECT y FROM T WHERE x < NOW() - INTERVAL 10 MINUTES;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            boolean found = false;

            @Override
            public void postorder(DBSPChainAggregateOperator operator) {
                this.found = true;
                HashString hash = OperatorHash.getHash(operator, true);
                Utilities.enforce(hash != null);
                Utilities.enforce(hash.toString()
                        .equals("2fe2fc9849c1570862393e7c86f5d2e4df1842a08c7c074ee0b886854b0fece9"));
            }

            @Override
            public void endVisit() {
                Utilities.enforce(this.found);
            }
        });
    }

    @Test
    public void unusedFieldTest() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.ioOptions.quiet = false;  // show warnings
        String sql = """
                CREATE TABLE T (
                    item string,
                    user_id bigint,
                    id bigint not null PRIMARY KEY,
                    item_id bigint,
                    company_id bigint,
                    updated_at timestamp,
                    type string,
                    status int
                );
                
                CREATE TABLE S (
                    origin_id bigint,
                    item string,
                    id bigint not null PRIMARY KEY,
                    item_id bigint,
                    company_id bigint,
                    project_id bigint,
                    updated_at timestamp
                );
                
                CREATE VIEW V (
                  company_id,
                  item_id,
                  item,
                  latest_status,
                  updated_at,
                  user_id,
                  row_num)
                AS with ED as (
                        SELECT
                            id,
                            company_id,
                            item_id,
                            item,
                            origin_id,
                            updated_at
                            FROM S
                            WHERE item in ('A','B','C','D','E','F')
                                AND origin_id IS NOT NULL
                    )
                select
                    coalesce(T.company_id, ED.company_id) as company_id,
                    coalesce(T.item_id, ED.item_id) as item_id,
                    coalesce(T.item, ED.item)    as item,
                    case when ED.item_id is not null then '0' else
                        case
                            when T.status = 0 then 'a'
                            when T.status = 1 then 'b'
                            when T.status = 2 then 'c'
                            when T.status = 3 then 'd'
                            when T.status = 4 then 'e'
                            when T.status = 5 then 'f'
                        end
                    end,
                    coalesce(T.updated_at, ED.updated_at) as updated_at,
                    T.user_id,
                    row_number() over(
                        partition by
                            coalesce(T.company_id, ED.company_id),
                            coalesce(T.item_id, ED.item_id),
                            coalesce(T.item, ED.item)
                        ORDER BY
                            coalesce(T.updated_at, ED.updated_at) desc,
                            coalesce(T.id, ED.id) desc
                    ) as row_num
                from T
                full outer join ED
                    on T.item_id = ED.item_id
                    and T.item = ED.item
                    and T.company_id = ED.company_id
                where (
                    T.item in ('A','B','C','D','E','F')
                    OR ED.item in ('A','B','C','D','E','F')
                )
                qualify row_num = 1;
                """;
        compiler.submitStatementsForCompilation(sql);
        PrintStream save = System.err;
        System.setErr(NullPrintStream.INSTANCE);
        var ccs = this.getCCS(compiler);
        System.setErr(save);
        String messages = ccs.compiler.messages.toString();
        Assert.assertTrue(messages.contains("of table 's' is unused"));
        Assert.assertTrue(messages.contains("of table 't' is unused"));
    }

    @Test
    public void testTwoWindows() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, x TIMESTAMP);
                CREATE VIEW V AS
                SELECT * FROM T WHERE x < NOW() - INTERVAL 10 SECONDS
                                AND x > NOW() - INTERVAL 20 SECONDS;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int windows = 0;

            @Override
            public void postorder(DBSPWindowOperator window) {
                this.windows++;
            }

            @Override
            public void endVisit() {
                // Check that only one window was used to implement both conditions.
                Assert.assertEquals(1, this.windows);
            }
        });
    }

    @Test
    public void issue5520() {
        this.q("""
                SELECT EXP(10192);
                 e
                ---
                 Infinity""");
    }

    @Test
    public void issue5569() {
        this.getCCS("""
                CREATE TABLE tbl(
                id INT,
                intt INT);
                
                CREATE MATERIALIZED VIEW v AS
                SELECT id, intt FROM tbl
                QUALIFY
                ROW_NUMBER() OVER (ORDER BY intt DESC) <= 2 OR
                RANK() OVER (ORDER BY intt DESC) <= 2 OR
                DENSE_RANK() OVER (ORDER BY intt DESC) <= 2;""");
    }

    @Test
    public void issue5593() {
        this.statementsFailingInCompilation("""
                CREATE TABLE tbl(str VARCHAR);
                
                CREATE VIEW v AS SELECT
                str SIMILAR TO '(abc|def)%' AS str
                FROM tbl;""", "Function 'SIMILAR TO' not yet implemented");
    }

    @Test
    public void constantSimilarTo() {
        // Calcite can evaluate SIMILAR TO when both operands are constant
        this.statementsFailingInCompilation(
                "CREATE VIEW v AS SELECT 'abc' SIMILAR TO 'a%' AS b;",
                "Function 'SIMILAR TO' not yet implemented");
        this.statementsFailingInCompilation(
                "CREATE VIEW v AS SELECT 'abc' NOT SIMILAR TO '(b|c)%' AS b;",
                "Function 'NOT SIMILAR TO' not yet implemented");
    }

    @Test
    public void issue5637() {
        this.statementsFailingInCompilation("""
                CREATE MATERIALIZED VIEW v AS SELECT
                (DATE '2020-06-21', DATE '2020-06-21' + INTERVAL '1' YEAR) CONTAINS TIME '12:00:00' AS res;""",
                "Cannot apply 'CONTAINS' to arguments of type '<ROW(DATE EXPR$0, DATE EXPR$1)> CONTAINS <TIME(0)>'");
    }

    @Test
    public void issue5677() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                    "format":{
                        "name":"avro",
                        "config": {
                            "update_format":"raw",
                            "registry_urls": ["http://localhost:18081/"]
                        }
                    },
                }]');
                """, """
                Compilation error: 'connectors' is not legal JSON: Unexpected character ('}' (code 125)): was expecting double-quote to start field name
                    8|    },
                    9|}]');
                      ^""");
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                    <blah>
                }]');
                """, """
                Compilation error: 'connectors' is not legal JSON: Unexpected character ('<' (code 60)): was expecting double-quote to start field name
                    2|    <blah>
                          ^
                    3|}]');""");
    }

    @Test
    public void rejectedJsonTokenIsNotQuoted() {
        // The token can be an inline credential; only the source excerpt shows it
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT) WITH ('connectors' = '[{
                    "password": hunter2
                }]');
                """, "'connectors' is not legal JSON: Unrecognized token: was expecting");
    }

    @Test
    public void testSet() {
        // Check that SET does not affect normal identifier resolution
        var ccs = this.getCCS("""
                SET T = 1;
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT * FROM t;""");
        ccs.stepWeightOne("INSERT INTO T VALUES (1)", """
                 x
                ---
                 1""");
        Assert.assertEquals(1, ccs.compiler.messages.messages.size());
        Assert.assertTrue(ccs.compiler.messages.getMessage(0).toString().contains(
                "warning: Unknown setting: Variable 't' does not control any known settings"));
    }

    @Test
    public void issue5541() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT);
                CREATE LOCAL VIEW V AS SELECT MIN(x) AS min, MAX(x) AS max FROM T;
                CREATE VIEW W AS SELECT min FROM V;""");
        final int[] aggregatesFound = {0};
        InnerVisitor noMax = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPMinMax node) {
                Assert.assertNotEquals(DBSPMinMax.Aggregation.Max, node.aggregation);
                aggregatesFound[0]++;
            }
        };
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPStreamAggregateOperator aggregate) {
                noMax.apply(aggregate.getFunction());
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, aggregatesFound[0]);
            }
        });

        ccs.stepWeightOne("INSERT INTO T VALUES(1), (2);", """
                 min
                -----
                 1""");
    }

    @Test
    public void issue5541a() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT);
                CREATE LOCAL VIEW V AS SELECT ARRAY_AGG(x) AS a, MAX(x) AS max FROM T;
                CREATE VIEW W AS SELECT a FROM V;""");
        final int[] aggregatesFound = {0};
        InnerVisitor noMax = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPMinMax node) {
                Utilities.enforce (node.aggregation != DBSPMinMax.Aggregation.Max);
                aggregatesFound[0]++;
            }

            @Override
            public void postorder(DBSPFold fold) {
                aggregatesFound[0]++;
            }
        };
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPStreamAggregateOperator aggregate) {
                noMax.apply(aggregate.getFunction());
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, aggregatesFound[0]);
            }
        });

        ccs.stepWeightOne("INSERT INTO T VALUES(1), (2);", """
                     a
                ---------
                 { 1, 2 }""");
    }

    @Test
    public void issue5541b() {
        var ccs = this.getCCS("""
                CREATE TABLE T(r ROW(x INT, y INT));
                CREATE LOCAL VIEW V AS SELECT MIN(r) AS min, MAX(r) AS max FROM T;
                CREATE VIEW W AS SELECT min FROM V;""");
        final int[] aggregatesFound = {0};
        InnerVisitor noMax = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPMinMax node) {
                Utilities.enforce (node.aggregation != DBSPMinMax.Aggregation.Max);
                aggregatesFound[0]++;
            }

            @Override
            public void postorder(DBSPFold fold) {
                aggregatesFound[0]++;
            }
        };
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPStreamAggregateOperator aggregate) {
                noMax.apply(aggregate.getFunction());
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, aggregatesFound[0]);
            }
        });

        ccs.stepWeightOne("INSERT INTO T VALUES(ROW(ROW(1, 2))), (ROW(ROW(3, 4)));", """
                 min
                ----------
                 { 1, 2 }""");
    }

    @Test
    public void issue6658() {
        // now() used in SELECT
        String sql = """
                CREATE TABLE transactions (
                  id INT NOT NULL PRIMARY KEY,
                  ts TIMESTAMP
                );
                CREATE VIEW window_computation AS
                SELECT ts > NOW()
                FROM transactions;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.ioOptions.quiet = false;
        PrintStream saved = System.err;
        System.setErr(NullPrintStream.INSTANCE);
        compiler.submitStatementsForCompilation(sql);
        System.setErr(saved);
        TestUtil.assertMessagesContain(compiler, """
                warning: Inefficient pattern: NOW() expression is used in a pattern that could require expensive computations
                See https://docs.feldera.com/sql/datetime#now
                    6|SELECT ts > NOW()
                                  ^^^^^
                    7|FROM transactions;""");
    }

    @Test
    public void issue6658a() {
        // now() used in SELECT
        String sql = """
                CREATE TABLE transactions (
                  id INT NOT NULL PRIMARY KEY,
                  ts TIMESTAMP
                );
                CREATE VIEW window_computation AS
                SELECT id, ts
                FROM transactions
                WHERE LEAST(ts, NOW()) < ts - INTERVAL 1 DAY;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.ioOptions.quiet = false;
        PrintStream saved = System.err;
        System.setErr(NullPrintStream.INSTANCE);
        compiler.submitStatementsForCompilation(sql);
        System.setErr(saved);
        TestUtil.assertMessagesContain(compiler, """
                warning: Inefficient pattern: NOW() expression is used in a pattern that could require expensive computations
                See https://docs.feldera.com/sql/datetime#now
                    7|FROM transactions
                    8|WHERE LEAST(ts, NOW()) < ts - INTERVAL 1 DAY;
                            ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^""");
    }

    /** GREATEST of an expression over NOW() and of another expression can decrease when NOW()
     * grows, or can read the row: it is not a bound of a window. */
    @Test
    public void greatestOfNowIsNotWindowBound() {
        for (String bound : List.of(
                // Reads the row
                "GREATEST(NOW() - INTERVAL 1 HOUR, other)",
                // The second operand decreases when NOW() grows
                "GREATEST(NOW() - INTERVAL 1 DAY, " +
                        "TIMESTAMP '2040-01-01 00:00:00' - (NOW() - TIMESTAMP '2020-01-01 00:00:00') SECOND)")) {
            var cc = this.getCC("""
                    CREATE TABLE t(ts TIMESTAMP NOT NULL, other TIMESTAMP NOT NULL);
                    CREATE VIEW v AS SELECT * FROM t WHERE ts >=\s""" + bound + ";");
            cc.visit(new CircuitVisitor(cc.compiler) {
                @Override
                public void postorder(DBSPWindowOperator window) {
                    Assert.fail("Window with bound " + bound);
                }
            });
        }
    }

    @Test
    public void nowOverConstant() {
        // NOW() in a projection and in a filter of a constant: at each clock step the join
        // with NOW() reads only the rows of the constant
        DBSPCompiler compiler = this.getCC("""
                CREATE VIEW years AS
                SELECT YEAR(NOW()) AS y UNION ALL SELECT YEAR(NOW()) + 1 AS y;
                CREATE VIEW odd AS
                SELECT x FROM (VALUES (1), (2)) AS t(x) WHERE x <> SECOND(NOW());""").compiler;
        StringBuilder inefficient = new StringBuilder();
        for (CompilerMessages.Message message : compiler.messages.messages)
            if (message.errorType.equals("Inefficient pattern"))
                inefficient.append(message);
        Assert.assertEquals("", inefficient.toString());
    }

    @Test
    public void issue5541c() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.ioOptions.quiet = false;
        PrintStream saved = System.err;
        System.setErr(NullPrintStream.INSTANCE);
        compiler.submitStatementsForCompilation("""
                CREATE TABLE T(x INT, z INT, y INT);
                CREATE LOCAL VIEW V AS SELECT SUM(x) AS sum, AVG(z) AS max, y FROM T GROUP BY y;
                CREATE VIEW W AS SELECT sum, y FROM V;""");
        var ccs = this.getCCS(compiler);
        System.setErr(saved);
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int aggregates;

            @Override
            public void postorder(DBSPAggregateLinearPostprocessOperator aggregate) {
                aggregates++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, aggregates);
            }
        });

        ccs.stepWeightOne("INSERT INTO T VALUES(1, 2, 2), (2, 3, 2), (3, 0, 1);", """
                 sum | y
                ---------
                  3  | 2
                  3  | 1""");
        TestUtil.assertMessagesContain(compiler, "Column 'z' of table 't' is unused");
    }

    @Test
    public void issue2234() {
        var ccs = this.getCCS("""
                CREATE TABLE transaction_with_customer(id INT, amt INT64, cc_num VARCHAR, unix_time INT64 NOT NULL);
                CREATE VIEW FEATURE AS
                SELECT
                    id,
                    SUM(amt) OVER window_60_minute AS trans500_60min
                FROM transaction_with_customer as t
                WINDOW
                  window_60_minute AS (PARTITION BY cc_num ORDER BY t.unix_time RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW);""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int aggregates = 0;

            @Override
            public void postorder(DBSPSimpleOperator operator) {
                if (operator.is(DBSPAggregateOperatorBase.class)) {
                    Assert.assertTrue(operator.is(DBSPPartitionedRollingAggregateOperator.class));
                    this.aggregates++;
                }
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.aggregates);
                super.endVisit();
            }
        });
    }

    @Test
    public void issue2998() {
        var cc = this.getCCS("""
                CREATE TABLE T(x VARCHAR);
                CREATE VIEW V AS SELECT regexp_replace(x, '1', '2') FROM T;""");

        boolean[] found = new boolean[1];
        InnerVisitor hasRegexConstructor = new InnerVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPApplyExpression expression) {
                if (expression.function.toString().equalsIgnoreCase("make_regex_")) {
                    found[0] = true;
                }
            }
        };

        cc.visit(new CircuitVisitor(cc.compiler) {
            @Override
            public void postorder(DBSPDeclaration decl) {
                if (decl.item.is(DBSPStaticItem.class)) {
                    // Check whether there is a static declaration holding the regex constructor
                    hasRegexConstructor.apply(decl.item);
                }
            }
        });

        // When generating code for multi crates the statics are generated differently
        Assert.assertTrue(found[0] || cc.compiler.options.ioOptions.multiCrates());
    }

    @Test
    public void testEmptyAggregate() {
        // After optimization an aggregate is completely removed
        String sql = """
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
                        o_orderpriority;
                """;
        this.getCCS(sql);
    }

    @Test
    public void testBetween() {
        this.qst("""
                SELECT 1 BETWEEN 2 AND 0;
                 r
                ---
                false
                (1 row)
                
                SELECT 1 BETWEEN SYMMETRIC 2 AND 0;
                 r
                ---
                true
                (1 row)
                
                SELECT 1 BETWEEN ASYMMETRIC 2 AND 0;
                 r
                ---
                false
                (1 row)""");
    }

    @Test
    public void testStdDevPop() {
        this.qst("""
                WITH T(x) as (VALUES(CAST(NULL AS DECIMAL(5, 2)))) SELECT STDDEV_POP(x) FROM T;
                 r
                ---
                NULL
                (1 row)""");
    }

    @Test
    public void issue1956() {
        var ccs = this.getCCS("""
                CREATE TABLE auctions (
                  id INT NOT NULL PRIMARY KEY,
                  seller INT,
                  item TEXT
                );
                
                CREATE TABLE bids (
                  id INT NOT NULL PRIMARY KEY,
                  buyer INT,
                  auction_id INT,
                  amount INT
                );
                
                CREATE VIEW V AS SELECT id, (SELECT array_agg(buyer) FROM (
                  SELECT buyer FROM bids WHERE auction_id = auctions.id
                  ORDER BY buyer LIMIT 10
                )) FROM auctions;""");
        // Output validated using postgres
        ccs.stepWeightOne("""
                INSERT INTO auctions (id, seller, item) VALUES
                  (1, 101, 'Vintage Camera'),
                  (2, 102, 'Mountain Bike'),
                  (3, 103, 'Gaming Laptop'),
                  (4, 101, 'Antique Vase'),
                  (5, 104, 'Smartphone');
                INSERT INTO bids (id, buyer, auction_id, amount) VALUES
                  (1, 201, 1, 120),
                  (2, 202, 1, 150),
                  (3, 203, 1, 180),
                
                  (4, 204, 2, 300),
                  (5, 205, 2, 350),
                
                  (6, 206, 3, 700),
                  (7, 207, 3, 720),
                  (8, 208, 3, 750),
                  (9, 209, 3, 760),
                
                  (10, 210, 4, 90),
                  (11, 211, 4, 110),
                
                  -- Auction 5 intentionally has no bids
                  (12, 212, 2, 360);  -- extra competing bid on auction 2""", """
                 id | arr
                ----------------------------
                 1  | { 201, 202, 203 }
                 2  | { 204, 205, 212 }
                 3  | { 206, 207, 208, 209 }
                 4  | { 210, 211 }
                 5  | NULL""");
    }

    @Test @Ignore("https://github.com/feldera/feldera/issues/2555")
    public void issue2555() {
        this.getCC("""
                create table spreadsheet (
                    id int64 not null primary key,
                    cell text not null,
                    mentions int64 array\s
                ) with ('materialized' = 'true');
                
                create materialized view spreadsheet_view as
                select
                    s.id,
                    s.cell,
                    array(
                        select sp.cell
                            from unnest(s.mentions) as mention_id
                            join spreadsheet sp on sp.id = mention_id
                        ) as mentioned_cells
                from spreadsheet s;""");
    }

    @Test
    public void issue2555a() {
        this.getCCS("""
                create table a(
                    col1 text not null,
                    col2 text not null,
                    PRIMARY KEY (col1, col2)
                );
                
                create table b(
                    col1 text not null,
                    col2 text not null,
                    PRIMARY KEY (col1, col2)
                );
                
                DECLARE RECURSIVE VIEW foo(
                    out1 text not null,
                    out2 text not null
                );
                
                CREATE MATERIALIZED VIEW foo(out1, out2) as (
                    SELECT a.col1, a.col2
                    FROM a
                    WHERE NOT EXISTS (
                        SELECT true FROM b
                        WHERE a.col1 = b.col1
                        UNION
                        SELECT true FROM b
                        WHERE a.col2 = b.col2
                    )
                    UNION
                    SELECT foo.out2, a.col1
                    FROM a, foo
                    WHERE foo.out1 = a.col2
                );""");
    }

    @Test
    public void issue5821() {
        this.statementsFailingInCompilation("""
                CREATE TABLE shipments (
                  shipment_id BIGINT,
                  warehouse_id BIGINT,
                  shipped_at TIMESTAMP,
                  expected_at TIMESTAMP,
                  delivered_at TIMESTAMP,
                  shipping_mode VARCHAR
                );
                
                CREATE MATERIALIZED VIEW bm07_shipping_performance AS
                SELECT
                  warehouse_id,
                  MAX(DATEDIFF(delivered_at, shipped_at)) AS max_days_in_transit
                FROM shipments
                GROUP BY
                  warehouse_id,
                  TIMESTAMP_TRUNC(shipped_at, WEEK);
                """, "Invalid number of arguments to function 'DATEDIFF'.");
    }

    @Test
    public void issue5822() {
        this.getCCS("""
                CREATE TABLE payments (
                  payment_id BIGINT,
                  customer_id BIGINT,
                  payment_time TIMESTAMP,
                  amount DECIMAL(12, 2),
                  payment_method VARCHAR
                );
                
                CREATE VIEW bm06_customer_payment_windows AS
                SELECT
                  customer_id,
                  payment_time,
                  amount,
                  ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY payment_time) AS payment_number,
                  LAG(amount) OVER (PARTITION BY customer_id ORDER BY payment_time) AS previous_amount,
                  SUM(amount) OVER (
                    PARTITION BY customer_id
                    ORDER BY payment_time
                    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                  ) AS running_amount
                FROM payments""");
    }

    @Test
    public void rowsTest() {
        this.getCCS("""
                CREATE TABLE purchase (
                    ts TIMESTAMP NOT NULL,
                    amount BIGINT,
                    value BIGINT LATENESS 5
                );
                
                CREATE MATERIALIZED VIEW rolling_sum AS
                SELECT ts,
                    SUM(value) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS rolling_sum
                    FROM purchase;""");
    }

    @Test
    public void jsonTests() {
        this.getCCS("""
                CREATE TYPE c_t AS ("value" VARCHAR);
                CREATE TYPE b_t AS ("x" c_t, "y" c_t);
                CREATE TYPE a_t AS ("b" b_t);
                CREATE FUNCTION jsonstring_as_a_t(input VARCHAR) RETURNS a_t;
                
                CREATE TABLE src ("data" VARCHAR);
                
                CREATE VIEW v AS
                SELECT
                    jsonstring_as_a_t("data")."b"."x"."value" AS "x_val",
                    jsonstring_as_a_t("data")."b"."y"."value" AS "y_val"
                FROM src;""");
    }

    @Test
    public void issue5899a() {
        this.getCCS("""
                CREATE TABLE F(file_id INT, original_path VARCHAR, replacement VARCHAR);
                CREATE VIEW V AS SELECT file_id, original_path,
                OVERLAY(original_path PLACING replacement FROM 10 FOR 4) AS updated_path
                FROM F WHERE original_path IS NOT NULL AND replacement IS NOT NULL;""");
        boolean[] b = new boolean[] { false, true };
        for (var a1: b)
            for (var a2: b)
                for (var a3: b)
                    for (var a4: b) {
                        var e1 = a1 ? "x" : "y";
                        var e2 = a2 ? "x" : "y";
                        var e3 = a3 ? "1" : "NULL";
                        var e4 = a4 ? "1" : "NULL";
                        String query = "CREATE TABLE T(x VARCHAR NOT NULL, y VARCHAR, i INT NOT NULL);";
                        query += "CREATE VIEW V AS SELECT OVERLAY(" + e1 +
                                " PLACING " + e2 + " FROM " + e3 + " FOR " + e4 + ") FROM T;";
                        this.getCCS(query);
                    }
    }

    @Test
    public void issue5899b() {
        this.getCCS("""
                CREATE VIEW V AS
                SELECT COUNT(*)
                FROM (
                  VALUES
                    (CAST(ROW(ARRAY[MAP[1, 2, 2, 3], MAP[1, 3]]) AS ROW(b MAP<INT, INT> ARRAY))),
                    (CAST(ROW(ARRAY[MAP[2, 3], MAP[1, 3]]) AS ROW(b MAP<INT, INT> ARRAY))),
                    (CAST(ROW(ARRAY[MAP[2, 3, 1, 2], MAP[1, 3]]) AS ROW(b MAP<INT, INT> ARRAY)))
                ) AS t(a)
                GROUP BY a""");
    }

    @Test
    public void issue5899c() {
        var ccs = this.getCCS("""
                CREATE TABLE E(hire_date DATE);
                CREATE VIEW Q AS
                SELECT DATE_TRUNC(hire_date, QUARTER) FROM E;""");
        ccs.stepWeightOne("INSERT INTO E VALUES (DATE '2020-02-01') , (DATE '2020-05-01')", """
                 trunc
                -------
                 2020-01-01
                 2020-04-01""");
    }

    @Test
    public void issue5946() {
        var ccs = this.getCCS("""
                CREATE TABLE test ("tt" DECIMAL(38,10));
                create view  ff as select tt, tt / 100.0 as tt2 from test;""");
        ccs.stepWeightOne("INSERT INTO test VALUES (36)", """
                 ff | ff2
                ----------
                 36 | 0.36""");
    }

    @Test
    public void issue5989() {
        this.getCCS("""
                CREATE TABLE ee (
                    ab VARCHAR(110) NOT NULL PRIMARY KEY,
                    b VARCHAR(70) NOT NULL,
                    c SMALLINT NOT NULL,
                    d BIGINT NOT NULL PRIMARY KEY LATENESS 67::BIGINT,
                    e VARCHAR(60) NOT NULL ,
                    f VARCHAR(60) NOT NULL ,
                    g DECIMAL(38, 10),
                    h DECIMAL(38, 10),
                    i INT,
                    j INT,
                    k BOOLEAN,
                    l TIMESTAMP
                ) WITH ('materialized' = 'true');""");
    }

    @Test
    public void issue5981() {
        this.qst("""
                SELECT TO_HEX(x'48656c6c6f');
                 r
                ---
                 48656c6c6f
                (1 row)
                
                SELECT TO_HEX(x'0ABC');
                 r
                ---
                 0abc
                (1 row)""");
    }

    @Test
    public void issue5982() {
        this.q("""
                SELECT SPLIT_PART('11.12.13', '.', 2);
                 r
                ----
                 12""");
    }

    @Test
    public void issue5036() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x DECIMAL(10, 2));
                CREATE VIEW V AS SELECT CASE
                    WHEN x < 0 THEN ROUND(
                        CAST(1 AS DECIMAL) / CAST(ABS(x) AS DECIMAL (9, 5)),
                        5)
                    WHEN x > 0 THEN x
                END FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(0.0);", """
                 x
                ---
                NULL""");
    }

    CircuitVisitor findLinear(DBSPCompiler compiler) {
        return new CircuitVisitor(compiler) {
            int linear = 0;

            @Override
            public void postorder(DBSPAggregateLinearPostprocessOperator unused) {
                this.linear++;
            }

            @Override
            public void postorder(DBSPStreamAggregateOperator unused) {
                Assert.fail("Should have been eliminated");
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.linear);
            }
        };
    }

    @Test
    public void issue5927() {
        var ccs = this.getCCS("""
                CREATE TABLE T(g VARCHAR, x INT);
                CREATE VIEW V AS SELECT g, MAX(CASE WHEN x > 2 THEN 1 ELSE 0 END) FROM T GROUP BY g;""")
                .withStringTrim();
        // Validated on Postgres
        ccs.stepWeightOne("", """
                 g | max
                ---------""");
        ccs.stepWeightOne("INSERT INTO T VALUES ('a', 1), ('b', 3), ('c', 3), ('c', 5), ('d', 1), ('d', 5), ('e', NULL);", """
                 g | max
                ---------
                 a | 0
                 b | 1
                 c | 1
                 d | 1
                 e | 0""");
        ccs.visit(this.findLinear(ccs.compiler));
    }

    @Test
    public void testXxHash() {
        this.qst("""
                SELECT XXHASH('abc', 2);
                 r
                ---
                 6026019377950218999
                (1 row)
                
                SELECT XXHASH(x'010203', 2);
                 r
                ---
                 2397937360598948438
                (1 row)
                
                SELECT XXHASH(NULL, 2);
                 r
                ---
                NULL
                (1 row)""");
    }

    @Test
    public void issue5927a() {
        var ccs = this.getCCS("""
                CREATE TABLE T(g VARCHAR, x INT);
                CREATE VIEW V AS SELECT g, MAX(CASE WHEN x = 1 THEN 0 ELSE 1 END) FROM T GROUP BY g;""")
                .withStringTrim();
        // Validated on Postgres
        ccs.stepWeightOne("", """
                 g | max
                ---------""");
        ccs.stepWeightOne("""
                    INSERT INTO t VALUES
                        ('a', 1),   -- condition true
                        ('a', 2),   -- condition false
                        ('a', NULL),-- condition unknown
                        ('b', 1),   -- condition true only
                        ('b', 1),   -- condition true only
                        ('c', 2),   -- condition false only
                        ('c', 2),   -- condition false only
                        ('d', NULL),-- null only
                        ('d', NULL); -- null only
                """, """
                 g | max
                ---------
                 a | 1
                 b | 0
                 c | 1
                 d | 1""");
        ccs.visit(this.findLinear(ccs.compiler));
    }

    @Test
    public void issue6590() {
        // MAX(CASE WHEN cond THEN 1 ELSE NULL END) — ELSE NULL variant
        var ccs = this.getCCS("""
                CREATE TABLE T(g VARCHAR, x INT);
                CREATE VIEW V AS SELECT g, MAX(CASE WHEN x > 2 THEN 1 ELSE NULL END) FROM T GROUP BY g;""")
                .withStringTrim();
        // Validated on Postgres: NULL when no row satisfies cond, 1 otherwise.
        ccs.stepWeightOne("", """
                 g | max
                ---------""");
        ccs.stepWeightOne("""
                    INSERT INTO T VALUES
                        ('a', 1), ('b', 3), ('c', 3), ('c', 5), ('d', 1), ('d', 5), ('e', NULL);
                    """, """
                 g | max
                ---------
                 a | NULL
                 b | 1
                 c | 1
                 d | 1
                 e | NULL""");
        ccs.visit(this.findLinear(ccs.compiler));
    }

    @Test
    public void issue6590a() {
        // MAX(CASE WHEN cond THEN 1 END) — no ELSE clause (equivalent to ELSE NULL)
        var ccs = this.getCCS("""
                CREATE TABLE T(g VARCHAR, x INT);
                CREATE VIEW V AS SELECT g, MAX(CASE WHEN x > 2 THEN 1 END) FROM T GROUP BY g;""")
                .withStringTrim();
        // Validated on Postgres: NULL when no row satisfies cond, 1 otherwise.
        ccs.stepWeightOne("", """
                 g | max
                ---------""");
        ccs.stepWeightOne("""
                    INSERT INTO T VALUES
                        ('a', 1), ('b', 3), ('c', 3), ('c', 5), ('d', 1), ('d', 5),
                        ('e', NULL);
                    """, """
                 g | max
                ---------
                 a | NULL
                 b | 1
                 c | 1
                 d | 1
                 e | NULL""");
        ccs.visit(this.findLinear(ccs.compiler));
    }

    @Test
    public void issue6590b() {
        // MAX(CASE...) mixed with SUM in the same aggregate.
        // Exercises the post-project index path for untransformed aggregate calls.
        var ccs = this.getCCS("""
                CREATE TABLE T(g VARCHAR, x INT);
                CREATE VIEW V AS SELECT g, MAX(CASE WHEN x > 2 THEN 1 ELSE 0 END), SUM(x) FROM T GROUP BY g;""")
                .withStringTrim();
        // Validated on Postgres
        ccs.stepWeightOne("", """
                 g | max | sum
                --------------""");
        ccs.stepWeightOne("""
                    INSERT INTO T VALUES
                        ('a', 1), ('b', 3), ('c', 3), ('c', 5), ('d', 1), ('d', 5),
                        ('e', NULL);
                    """, """
                 g | max | sum
                ----------------
                 a | 0   | 1
                 b | 1   | 3
                 c | 1   | 8
                 d | 1   | 6
                 e | 0   | NULL""");
        ccs.visit(this.findLinear(ccs.compiler));
    }

    @Test
    public void calciteIssue7501() {
        this.getCC("""
                CREATE TABLE D(sk_cid INT, dt DATE, dm_sym VARCHAR, fhd DATE);
                CREATE TABLE F(sk_cid INT);
                CREATE TABLE S(sk_sid INT, sym VARCHAR);
                
                CREATE VIEW V AS
                SELECT
                   d.dt as dtn,
                   fhd as sk_fhd
                FROM D
                JOIN S
                   ON S.sym = D.dm_sym
                LEFT JOIN F USING (sk_cid);""");
    }

    @Test
    public void testFiniteOrNull() {
        this.qst("""
                SELECT FINITE_OR_NULL(1e0);
                 r
                ---
                 1
                (1 row)
                
                SELECT FINITE_OR_NULL(CAST(NULL AS REAL));
                 r
                ---
                NULL
                (1 row)
                
                SELECT FINITE_OR_NULL(1e0/0);
                 r
                ---
                NULL
                (1 row)
                
                SELECT FINITE_OR_NULL(0e0/0);
                 r
                ---
                NULL
                (1 row)""");
    }

    @Test
    public void issue6181() {
        var ccs = this.getCCS("""
               CREATE TABLE T(x INT);
               CREATE VIEW V AS SELECT DIV_NULL(INTERVAL '+1' HOURS, x) FROM T;""");
        // The quotient is an INTERVAL HOUR, truncated toward zero to whole hours
        ccs.stepWeightOne("INSERT INTO T VALUES (5);", """
                 r
                ---
                 0 secs""");
        ccs.stepWeightOne("INSERT INTO T VALUES (0);", """
                 r
                ---
                NULL""");
        this.qst("""
               SELECT INTERVAL '+1' HOURS / 5;
                r
               ---
                0 secs
               (1 row)
               
               SELECT DIV_NULL(1, 0);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(1, 0.0);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(1, 0e0);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(0, 0e0);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(0, NULL);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(CAST(0 AS REAL), NULL);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(INTERVAL '1' HOURS, 1.0);
                r
               ---
               1 hour
               (1 row)
               
               SELECT DIV_NULL(INTERVAL '1' YEAR, 2.0);
                r
               ---
               0 months
               (1 row)
               
               SELECT DIV_NULL(1e0, 0);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(CAST(1 AS BIGINT UNSIGNED), 0);
                r
               ---
               NULL
               (1 row)
               
               -- overflow
               SELECT DIV_NULL(-2147483648, -1);
                r
               ---
               NULL
               (1 row)
               
               SELECT DIV_NULL(INTERVAL '1' MINUTE, 1e0);
                r
               ---
                1 min
               (1 row)
               
               SELECT DIV_NULL(INTERVAL '1' MINUTE, 0e0);
                r
               ---
               NULL
               (1 row)""");
    }

    @Test
    public void missingHintArgument() {
            this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE TABLE S(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast */ *
                FROM T JOIN S on T.x = S.x;""", "Invalid hint: Hint 'broadcast' requires a list of arguments");
    }

    @Test
    public void testHints() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT);
                CREATE TABLE S(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast(T), shard(S) */ * FROM T JOIN S USING (x);""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            boolean joinFound = false;

            @Override
            public void postorder(DBSPStreamJoinOperator join) {
                this.joinFound = true;
                Assert.assertEquals("[Broadcast(t), Shard(s)]", join.annotations.get(JoinStrategy.class).toString());
            }

            @Override
            public void endVisit() {
                Assert.assertTrue(this.joinFound);
            }
        });
    }

    @Test
    public void testThreeWayJoinHints() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT);
                CREATE TABLE S(x INT);
                CREATE TABLE U(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast(T), shard(S), balance(U) */ * FROM T JOIN S USING (x) JOIN U USING (x);""");
        // Each join keeps its hints, whatever join operator implements it
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            final List<String> strategies = new ArrayList<>();

            @Override
            public void postorder(DBSPJoinBaseOperator join) {
                this.strategies.add(join.annotations.get(JoinStrategy.class).toString());
            }

            @Override
            public void endVisit() {
                Collections.sort(this.strategies);
                Assert.assertEquals("[[Balance(u)], [Broadcast(t), Shard(s)]]", this.strategies.toString());
            }
        });
    }

    @Test
    public void testNoMatchingTableHint() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast(X), shard(S) */ * FROM T JOIN T AS S USING (x);""",
                "Cannot apply hint: Hint 'broadcast(x)' specifies an input which cannot be identified among the join inputs");
    }

    @Test
    public void testConflictingHints() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT /*+ broadcast(T), shard(S) */ * FROM T JOIN T AS S USING (x);""",
                "Incompatible hints: Found two conflicting hints for the same collection: Shard(s)");
    }

    @Test
    public void testAmbiguousHint() {
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x INT);
                CREATE TABLE S(x INT);
                CREATE VIEW V AS WITH
                TMP AS (SELECT * FROM T JOIN S USING(x))
                SELECT /*+ broadcast(T) */ * FROM T JOIN TMP USING (X);
                """, "Ambiguous hint: Hint 'broadcast(t)' matches 2 different collections");
    }

    @Test
    public void issue5890() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq INT UNSIGNED
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // Validated on postgres, which is NULLS LAST, so this needs explicit NULLS FIRST
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing seq
                  (1, 1, 10, 1),
                  (2, 1, 20, 2),
                  (3, 1, -5, 3),
                  -- Customer 2: out‑of‑order seq, zero amount
                  (4, 2, 7,  5),
                  (5, 2, 0,  2),
                  (6, 2, 3,  4),
                  -- Customer 3: single row partition
                  (7, 3, 100, 10),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  1),
                  (9, 4, 2,  1),
                  (10,4, 3,  2),
                  -- Null seq
                  (11,1, 3, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1 	         | 3
                 1 	         | 13
                 1 	         | 33
                 1 	         | 28
                 2 	         | 0
                 2 	         | 3
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 3
                 4 	         | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        String expected2 = """
                 customer_id | previous
                ------------------------
                 1 	         | 10
                 1 	         | 30
                 1 	         | 25
                 1 	         | 28
                 2 	         | 0
                 2 	         | 3
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 3
                 4 	         | 6""";
        ccs.stepWeightOne(data, expected2);
    }

    @Test
    public void issue5890a() {
        // Validated on postgres
        // same as before, non-nullable unsigned type for seq
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq INT UNSIGNED NOT NULL
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // Same data as before, without the NULL value
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing seq
                  (1, 1, 10, 1),
                  (2, 1, 20, 2),
                  (3, 1, -5, 3),
                  -- Customer 2: out‑of‑order seq, zero amount
                  (4, 2, 7,  5),
                  (5, 2, 0,  2),
                  (6, 2, 3,  4),
                  -- Customer 3: single row partition
                  (7, 3, 100, 10),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  1),
                  (9, 4, 2,  1),
                  (10,4, 3,  2);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1 	         | 10
                 1 	         | 30
                 1 	         | 25
                 2 	         | 0
                 2 	         | 3
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 3
                 4 	         | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        // This should make no difference, since the sorted value is not nullable
        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        // This should make no difference
        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        ccs.stepWeightOne(data, expected);
    }

    @Test
    public void issue5890b() {
        // Same test as before, with descending sorting
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq INT UNSIGNED
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq DESC) AS previous
                FROM T;""";
        // Validated on postgres
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing seq
                  (1, 1, 10, 1),
                  (2, 1, 20, 2),
                  (3, 1, -5, 3),
                  -- Customer 2: out‑of‑order seq, zero amount
                  (4, 2, 7,  5),
                  (5, 2, 0,  2),
                  (6, 2, 3,  4),
                  -- Customer 3: single row partition
                  (7, 3, 100, 10),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  1),
                  (9, 4, 2,  1),
                  (10,4, 3,  2),
                  -- Null seq
                  (11,1, 3, NULL);
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1 	         | -5
                 1 	         | 15
                 1 	         | 25
                 1 	         | 28
                 2 	         | 7
                 2 	         | 10
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 6
                 4 	         | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        var program1 = program.replace("ORDER BY seq DESC", "ORDER BY seq DESC NULLS FIRST");
        ccs = this.getCCS(program1);
        String expected1 = """
                 customer_id | previous
                ------------------------
                 1 	         | 3
                 1 	         | -2
                 1 	         | 18
                 1 	         | 28
                 2 	         | 7
                 2 	         | 10
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 6
                 4 	         | 6""";
        ccs.stepWeightOne(data, expected1);

        var program2 = program.replace("ORDER BY seq DESC", "ORDER BY seq DESC NULLS LAST");
        ccs = this.getCCS(program2);
        ccs.stepWeightOne(data, expected);
    }

    @Test
    public void issue5890c() {
        // Sort over UUID
        // Validated on postgres
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq UUID NOT NULL
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq) AS previous
                FROM T;""";
        // The UUID values have been chosen so that they have the same order as the previous test
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing seq
                  (1, 1, 10, UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (2, 1, 20, UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55'),
                  (3, 1, -5, UUID '31c4b8f2-6d3e-4f8a-9c77-2e0b4d1f3a28'),
                  -- Customer 2: out‑of‑order seq, zero amount
                  (4, 2, 7,  UUID '50b7c2d1-9e3a-4c55-8d11-7a9c0e2b4f66'),
                  (5, 2, 0,  UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55'),
                  (6, 2, 3,  UUID '4e1a7c9d-3b22-4f0d-8e44-5c7a1b9f0d33'),
                  -- Customer 3: single row partition
                  (7, 3, 100, UUID 'a1c4b8f2-6d3e-4f8a-9c77-2e0b4d1f3a28'),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (9, 4, 2,  UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (10,4, 3,  UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55');
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1 	         | 10
                 1 	         | 30
                 1 	         | 25
                 2 	         | 0
                 2 	         | 3
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 3
                 4 	         | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        // This should make no difference, since the sorted value is not nullable
        var program1 = program.replace("ORDER BY seq", "ORDER BY seq NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        // This should make no difference
        var program2 = program.replace("ORDER BY seq", "ORDER BY seq NULLS LAST");
        ccs = this.getCCS(program2);
        ccs.stepWeightOne(data, expected);
    }

    @Test
    public void issue5890d() {
        // Sort over UUID descending
        // Validated on postgres
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq UUID NOT NULL
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq DESC) AS previous
                FROM T;""";
        // The UUID values have been chosen so that they have the same order as the previous test
        String data = """
                INSERT INTO T VALUES
                  -- Customer 1: clean increasing seq
                  (1, 1, 10, UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (2, 1, 20, UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55'),
                  (3, 1, -5, UUID '31c4b8f2-6d3e-4f8a-9c77-2e0b4d1f3a28'),
                  -- Customer 2: out‑of‑order seq, zero amount
                  (4, 2, 7,  UUID '50b7c2d1-9e3a-4c55-8d11-7a9c0e2b4f66'),
                  (5, 2, 0,  UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55'),
                  (6, 2, 3,  UUID '4e1a7c9d-3b22-4f0d-8e44-5c7a1b9f0d33'),
                  -- Customer 3: single row partition
                  (7, 3, 100, UUID 'a1c4b8f2-6d3e-4f8a-9c77-2e0b4d1f3a28'),
                  -- Customer 4: duplicate seq values (tests deterministic ordering)
                  (8, 4, 1,  UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (9, 4, 2,  UUID '1f6c1e4b-2b8d-4c3e-9f0a-1d6b2e4c7a91'),
                  (10,4, 3,  UUID '2d92f0c7-8a44-4e0e-bc3d-0f6b1a2c9e55');
                """;
        String expected = """
                 customer_id | previous
                ------------------------
                 1 	         | -5
                 1 	         | 15
                 1 	         | 25
                 2 	         | 7
                 2 	         | 10
                 2 	         | 10
                 3 	         | 100
                 4 	         | 3
                 4 	         | 6
                 4 	         | 6""";

        var ccs = this.getCCS(program);
        ccs.stepWeightOne(data, expected);

        // This should make no difference, since the sorted value is not nullable
        var program1 = program.replace("ORDER BY seq DESC", "ORDER BY seq DESC NULLS FIRST");
        ccs = this.getCCS(program1);
        ccs.stepWeightOne(data, expected);

        // This should make no difference
        var program2 = program.replace("ORDER BY seq DESC", "ORDER BY seq DESC NULLS LAST");
        ccs = this.getCCS(program2);
        ccs.stepWeightOne(data, expected);
    }

    @Test
    public void issue5890e() {
        String program = """
                CREATE TABLE T (
                  payment_id INT,
                  customer_id INT,
                  amount INT,
                  seq UUID
                );
                
                CREATE VIEW V AS SELECT
                  customer_id,
                  SUM(amount) OVER (PARTITION BY customer_id ORDER BY seq DESC) AS previous
                FROM T;""";
        this.statementsFailingInCompilation(program, """
                OVER currently cannot sort on columns with type UUID NULL""");
    }

    @Test
    public void issue6255() {
        this.getCCS("""
                CREATE TABLE collection_events (
                  row_id     BIGINT,
                  grp        VARCHAR,
                  nums       INT ARRAY,
                  nums2      INT ARRAY,
                  prices     DECIMAL(10,2) ARRAY,
                  taxes      DECIMAL(10,2) ARRAY,
                  tags       VARCHAR ARRAY,
                  tags2      VARCHAR ARRAY,
                  attrs      MAP<VARCHAR, VARCHAR>,
                  attrs2     MAP<VARCHAR, VARCHAR>,
                  raw_json   VARCHAR,
                  start_date DATE,
                  end_date   DATE
                );
                
                CREATE VIEW v AS
                SELECT j.row_id, e.sku, e.qty
                FROM (
                  SELECT row_id,
                         CAST(PARSE_JSON(raw_json) AS ROW(sku VARCHAR, qty INT) ARRAY) AS items
                  FROM collection_events
                ) j
                , UNNEST(j.items) AS e(sku, qty);""");
    }

    @Test @Ignore("https://issues.apache.org/jira/browse/CALCITE-7536")
    public void issue6256() {
        this.getCC("""
                CREATE VIEW V AS SELECT col1
                FROM (VALUES (1)) t1(col1)
                GROUP BY col1
                HAVING (
                    SELECT MAX(t2.col1) != 0
                    FROM (VALUES (1)) t2(col1)
                    WHERE t2.col1 = t1.col1
                    GROUP BY t2.col1
                    HAVING (
                        SELECT t3.col1 != 0
                        FROM (VALUES (1)) t3(col1)
                        WHERE t3.col1 = MAX(t2.col1)
                    )
                );""");
    }

    @Test
    public void issue4146() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP WITH TIME ZONE);
                CREATE VIEW V AS SELECT * FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York';", """
                 r
                ---
                 2020-01-01 15:10:10 GMT
                """);
    }

    @Test
    public void issue4146a() {
        // Validated on postgres
        this.qst("""
                SELECT COALESCE(NULL, TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York');
                 r
                ---
                 2020-01-01 15:10:10 UTC
                (1 row)
                
                SELECT CAST(TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York' AS VARCHAR);
                 r
                ---
                 2020-01-01 15:10:10 +00:00
                (1 row)
                
                SELECT EXTRACT(YEAR FROM TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York');
                 r
                ---
                 2020
                (1 row)
                
                SELECT MONTH(TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York');
                 r
                ---
                 1
                (1 row)
                
                SELECT TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/New_York' > TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 America/Los_Angeles';
                 r
                ---
                 false
                (1 row)
                
                SELECT TIMESTAMP WITH TIME ZONE '2020-01-01 08:10:10 America/New_York' = TIMESTAMP WITH TIME ZONE '2020-01-01 05:10:10 America/Los_Angeles';
                 r
                ---
                 true
                (1 row)
                
                SELECT (TIMESTAMP WITH TIME ZONE '2020-01-01 08:10:10 America/New_York' - TIMESTAMP WITH TIME ZONE '2020-01-01 05:10:10 America/Los_Angeles') SECONDS;
                 r
                ---
                 0
                (1 row)
                
                SELECT TIMESTAMP_TRUNC(TIMESTAMP WITH TIME ZONE '2020-01-01 08:10:10 America/New_York', HOUR);
                 r
                ---
                 2020-01-01 13:00:00 GMT
                (1 row)
                
                SELECT CAST(TIMESTAMP WITH TIME ZONE '2020-01-01 08:10:10 America/New_York' AS TIMESTAMP);
                 r
                ---
                 2020-01-01 13:10:10
                (1 row)
                
                SELECT TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 UTC' = '2020-01-01 10:10:10 UTC';
                 r
                ---
                 true
                (1 row)
                
                SELECT CAST(CAST(TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 UTC' AS VARCHAR) AS TIMESTAMP WITH TIME ZONE) = TIMESTAMP WITH TIME ZONE '2020-01-01 10:10:10 UTC';
                 r
                ---
                 true
                (1 row)""");
    }

    @Test
    public void testCaseTz() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, tmestmp_tz TIMESTAMP WITH TIME ZONE);
                CREATE VIEW V AS SELECT tmestmp_tz,
                CASE WHEN tmestmp_tz = TIMESTAMP WITH TIME ZONE '2020-06-21 14:23:44.123654 +00:00' THEN True ELSE NULL END
                FROM T
                WHERE id = 0;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(0, TIMESTAMP WITH TIME ZONE '2020-06-21 14:23:44.123654 +00:00')", """
                 t | r
                ------------
                 2020-06-21 14:23:44.123654 UTC | true""");
    }

    @Test
    public void testCompareTz() {
        this.statementsFailingInCompilation(
                "CREATE VIEW V AS SELECT TIMESTAMP '2020-01-01 10:00:00' - TIMESTAMP WITH TIME ZONE '2020-01-01 10:00:00 UTC'",
                "Cannot apply '-' to arguments of type '<TIMESTAMP(0)> - <TIMESTAMP WITH TIME ZONE(0)>'");
    }

    @Test
    public void issue8623() {
        String tables = """
                CREATE TABLE sales (amount INT, shop INT);
                CREATE TABLE shops (shop INT, city INT);
                """;
        for (String query : List.of(
                "SUM(amount) AS shop FROM sales GROUP BY ROLLUP (shop) HAVING shop > 10",
                "SUM(amount) AS shop FROM sales GROUP BY CUBE ((shop, amount)) HAVING amount = 1 OR shop > 10",
                "SUM(amount) AS shop FROM sales GROUP BY GROUPING SETS ((shop), ROLLUP (shop)) HAVING shop > 10",
                "SUM(amount) AS shop FROM sales JOIN shops USING (shop) GROUP BY shop HAVING shop > 10",
                "SUM(amount) AS shop FROM sales NATURAL FULL JOIN shops GROUP BY ROLLUP (shop) HAVING shop > 10"))
            this.statementsFailingInCompilation(tables + "CREATE VIEW v AS SELECT " + query + ";", """
                    In HAVING, 'shop' is the name of both a grouped column and another output column.
                    This is tracked by issue https://github.com/feldera/feldera/issues/8623
                    You can write the grouped column with the name of its table, for example t.shop.""");
        // Validated on Postgres, with HAVING SUM(amount) > 2 for the view alias
        var ccs = this.getCCS(tables + """
                CREATE VIEW qualified AS SELECT SUM(amount) AS shop FROM sales
                    GROUP BY ROLLUP (shop) HAVING sales.shop > 10;
                CREATE VIEW grouped AS SELECT SUM(amount) AS shop FROM sales
                    GROUP BY shop HAVING shop > 10;
                CREATE VIEW same AS SELECT shop, SUM(amount) AS total FROM sales
                    GROUP BY ROLLUP (shop) HAVING shop > 10;
                CREATE VIEW aggregate AS SELECT SUM(amount) AS shop FROM sales
                    GROUP BY ROLLUP (shop) HAVING SUM(shop) > 20;
                CREATE VIEW alias AS SELECT SUM(amount) AS total FROM sales
                    GROUP BY ROLLUP (shop) HAVING total > 2;""");
        ccs.stepMultiView("INSERT INTO sales VALUES (1, 10), (2, 20);", Map.of("qualified", """
                 shop | weight
                ---------------
                 2 | 1""", "grouped", """
                 shop | weight
                ---------------
                 2 | 1""", "same", """
                 shop | total | weight
                -----------------------
                 20 | 2 | 1""", "aggregate", """
                 shop | weight
                ---------------
                 3 | 1""", "alias", """
                 total | weight
                ----------------
                 3 | 1"""));
    }

    @Test
    public void issue8641() {
        String tables = """
                CREATE TABLE prices (id INT, whole DECIMAL, price DECIMAL(10, 2), listed DECIMAL(38, 2), paid DECIMAL(38, 3));
                """;
        String views = """
                CREATE VIEW compare AS SELECT id, whole = price AS eq, whole < price AS lt, listed <> paid AS neq,
                    listed IS NOT DISTINCT FROM paid AS same FROM prices;
                CREATE VIEW constants AS SELECT id, whole = 4.75 AS eq, whole < 4.75 AS lt, whole IN (4.75, 6.0) AS isin,
                    whole BETWEEN 4.75 AND 6.5 AS btw FROM prices;
                CREATE VIEW joined AS SELECT a.id, b.id AS other FROM prices a JOIN prices b ON a.whole = b.price;
                CREATE VIEW leftjoin AS SELECT a.id, b.id AS other FROM prices a LEFT JOIN prices b ON a.listed = b.paid;
                CREATE VIEW subquery AS SELECT id FROM prices WHERE listed IN (SELECT paid FROM prices);
                """;
        // Validated on Postgres
        var ccs = this.getCCS(tables + views);
        ccs.stepMultiView("INSERT INTO prices VALUES (1, 4, 4.75, 1.23, 1.234), (2, 6, 6, 2.5, 2.5);", Map.of("compare", """
                 id | eq    | lt    | neq   | same  | weight
                --------------------------------------------
                 1  | false | true  | true  | false | 1
                 2  | true  | false | false | true  | 1""", "constants", """
                 id | eq    | lt    | isin  | btw   | weight
                --------------------------------------------
                 1  | false | true  | false | false | 1
                 2  | false | false | true  | true  | 1""", "joined", """
                 id | other | weight
                ---------------------
                 2  | 2     | 1""", "leftjoin", """
                 id | other | weight
                ---------------------
                 1  |       | 1
                 2  | 2     | 1""", "subquery", """
                 id | weight
                -------------
                 2  | 1"""));

        // The operands are cast to DECIMAL(38, 2)
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(tables + "CREATE VIEW v AS SELECT id FROM prices WHERE whole = price;");
        this.runtimeFail(compiler, "INSERT INTO prices VALUES (1, 1000000000000000000000000000000000000, 1, 1, 1);",
                "line 2 column 46: Cannot represent 1000000000000000000000000000000000000 as DECIMAL(38, 2)");
    }

    /** The DECIMAL values inside ARRAY, MAP, and ROW values are not rounded when they are compared */
    @Test
    public void issue8641nested() {
        // Validated on Postgres, which has no MAP
        var ccs = this.getCCS("""
                CREATE TABLE T (id INT, w DECIMAL, d DECIMAL(10, 2), wa DECIMAL ARRAY, da DECIMAL(10, 2) ARRAY);
                CREATE VIEW arrays AS SELECT id, wa = da AS eq, wa < da AS lt,
                    ARRAY[wa] IS NOT DISTINCT FROM ARRAY[da] AS nested FROM T;
                CREATE VIEW maps AS SELECT id, MAP[1, w] = MAP[1, d] AS vals, MAP[w, 1] = MAP[d, 1] AS keys FROM T;
                CREATE VIEW rws AS SELECT id, ROW(w, 1) IS NOT DISTINCT FROM ROW(d, 1) AS same,
                    ARRAY[ROW(w, 1)] = ARRAY[ROW(d, 1)] AS nested FROM T;""");
        ccs.stepMultiView("""
                INSERT INTO T VALUES (1, 4, 4.75, ARRAY[4], ARRAY[4.75]), (2, 5, 5, ARRAY[5], ARRAY[5]),
                    (3, 4, 3.99, ARRAY[4], ARRAY[3.99]);""", Map.of("arrays", """
                 id | eq    | lt    | nested | weight
                --------------------------------------
                 1  | false | true  | false  | 1
                 2  | true  | false | true   | 1
                 3  | false | false | false  | 1""", "maps", """
                 id | vals  | keys  | weight
                -----------------------------
                 1  | false | false | 1
                 2  | true  | true  | 1
                 3  | false | false | 1""", "rws", """
                 id | same  | nested | weight
                ------------------------------
                 1  | false | false  | 1
                 2  | true  | true   | 1
                 3  | false | false  | 1"""));
    }

    @Test
    public void issue8697() {
        String table = "CREATE TABLE payments (day INT, amount INT);\n";
        for (String clauses : List.of(
                "ORDER BY RANK() OVER (ORDER BY SUM(amount))",
                "ORDER BY 1 + RANK() OVER (PARTITION BY MAX(day) ORDER BY 1) DESC",
                "ORDER BY SUM(SUM(amount)) OVER ()",
                "ORDER BY FIRST_VALUE(SUM(amount)) IGNORE NULLS OVER (ORDER BY 1)",
                "WINDOW w AS (ORDER BY SUM(amount)) ORDER BY RANK() OVER w"))
            this.statementsFailingInCompilation(table +
                    "CREATE VIEW v AS SELECT label FROM (SELECT 'paid' AS label FROM payments " + clauses + ") AS s;", """
                    Aggregate expression is illegal in the ORDER BY or WINDOW clause of a SELECT that is not an aggregate query.
                    This is tracked by issue https://github.com/feldera/feldera/issues/8697
                    You can add GROUP BY () to the SELECT.""");
        // Validated on Postgres
        var ccs = this.getCCS(table + """
                CREATE VIEW total AS SELECT label FROM (
                    SELECT 'paid' AS label FROM payments GROUP BY ()
                    ORDER BY RANK() OVER (ORDER BY SUM(amount))) AS s;
                CREATE VIEW days AS SELECT label FROM (
                    SELECT 'paid' AS label FROM payments GROUP BY day
                    ORDER BY RANK() OVER (ORDER BY SUM(amount))) AS s;
                CREATE VIEW having_count AS SELECT label FROM (
                    SELECT 'paid' AS label FROM payments HAVING COUNT(*) > 1
                    ORDER BY RANK() OVER (ORDER BY SUM(amount))) AS s;
                CREATE VIEW subquery AS SELECT label FROM (
                    SELECT 'paid' AS label FROM payments
                    ORDER BY RANK() OVER (ORDER BY (SELECT SUM(amount) FROM payments))) AS s;
                CREATE VIEW running AS SELECT label FROM (
                    SELECT 'paid' AS label FROM payments
                    ORDER BY SUM(amount) OVER (ORDER BY day)) AS s;""").withStringTrim();
        ccs.stepMultiView("INSERT INTO payments VALUES (1, 5), (1, 8), (2, 3);", Map.of("total", """
                 label | weight
                ----------------
                 paid | 1""", "days", """
                 label | weight
                ----------------
                 paid | 2""", "having_count", """
                 label | weight
                ----------------
                 paid | 1""", "subquery", """
                 label | weight
                ----------------
                 paid | 3""", "running", """
                 label | weight
                ----------------
                 paid | 3"""));
    }

    @Test
    public void issue8723() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE cafe (name VARCHAR);
                CREATE VIEW v AS SELECT INITCAP(name) AS of_column, INITCAP('crème élan') AS of_constant,
                    INITCAP('ÉCOLE 1ère') AS lower FROM cafe;""").withStringTrim();
        ccs.step("INSERT INTO cafe VALUES ('crème élan');", """
                 of_column | of_constant | lower | weight
                ------------------------------------------
                 Crème Élan | Crème Élan | École 1ère | 1""");
    }

    // An endless loop in the optimizer ends after about 40 seconds, when the stack of the test overflows
    @Test(timeout = 20_000)
    public void issue8724() {
        // Validated on Postgres, except the MAP
        var ccs = this.getCCS("""
                CREATE VIEW different AS SELECT x FROM (VALUES ARRAY[1, 2]) AS a (x) WHERE x = ARRAY[3, 4];
                CREATE VIEW equal AS SELECT x[1] AS f FROM (VALUES ARRAY[1, 2]) AS a (x) WHERE x = ARRAY[1, 2];
                CREATE VIEW joined AS SELECT COUNT(*) AS c
                    FROM (VALUES ARRAY[1, 2]) AS a (x) JOIN (VALUES ARRAY[3, 4]) AS b (x) ON a.x = b.x;
                CREATE VIEW maps AS SELECT COUNT(*) AS c
                    FROM (SELECT MAP[1, 2] AS x) AS a JOIN (SELECT MAP[3, 4] AS x) AS b ON a.x = b.x;""");
        ccs.stepMultiView("", Map.of("different", """
                 x | weight
                ------------""", "equal", """
                 f | weight
                ------------
                 1 | 1""", "joined", """
                 c | weight
                ------------
                 0 | 1""", "maps", """
                 c | weight
                ------------
                 0 | 1"""));
    }
}
