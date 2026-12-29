package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinBaseOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.SeparateIntegrators;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.util.NullPrintStream;
import org.junit.Assert;
import org.junit.Test;

import java.io.PrintStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.BiFunction;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;

/** Regression tests that executed in incremental mode */
public class IncrementalRegression2Tests extends SqlIoTest {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.throwOnError = false;
        options.languageOptions.incrementalize = true;
        options.languageOptions.optimizationLevel = 2;
        options.languageOptions.ignoreOrderBy = true;
        options.ioOptions.quiet = false;
        return options;
    }

    @Test
    public void issue5815() {
        var ccs = this.getCCS("""
                CREATE TABLE orders1 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE orders2 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE customers (
                    customer_id  INT NOT NULL PRIMARY KEY,
                    name         TEXT,
                    first        TEXT
                );
                
                CREATE LOCAL VIEW V1 AS SELECT
                    o.order_id,
                    o.amount,
                    c.name
                FROM orders1 AS o
                LEFT JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE LOCAL VIEW V2 AS SELECT
                    o.order_id,
                    o.amount,
                    c.first
                FROM orders2 AS o
                LEFT JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE VIEW V AS (SELECT * FROM V1) UNION ALL (SELECT * FROM V2);""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO customers (customer_id, name, first) VALUES
                  (1, 'Johnson', 'Alice'),
                  (2, 'Smith',   'Bob'),
                  (3, 'White',   'Carol');
                INSERT INTO orders1 (order_id, customer_id, amount) VALUES
                  (101, 1, 120.50),   -- matches Alice
                  (102, 2,  75.00),   -- matches Bob
                  (103, 9,  33.33);   -- no matching customer
                INSERT INTO orders2 (order_id, customer_id, amount) VALUES
                  (201, 2,  88.00),   -- matches Bob
                  (202, 3, 150.00),   -- matches Carol
                  (203, 8,  42.42);   -- no matching customer
                """, """
                 order_id | amount | name    | weight
                ---------------------------------------
                 101      | 120.50 | Johnson|  1
                 102      | 75.00  | Smith|    1
                 103      | 33.33  |NULL     | 1
                 201      | 88.00  | Bob|      1
                 202      | 150.00 | Carol|    1
                 203      | 42.42  |NULL     | 1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndexCount = 0;

            @Override
            public void postorder(DBSPMapIndexOperator unused) {
                this.mapIndexCount++;
            }

            @Override
            public void endVisit() {
                // If sharing of map-index operators works, there are 3,
                // otherwise there are 4
                Assert.assertEquals(3, this.mapIndexCount);
            }
        });
    }

    @Test
    public void issue5815a() {
        // Same as before, but simple inner joins
        var ccs = this.getCCS("""
                CREATE TABLE orders1 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE orders2 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE customers (
                    customer_id  INT NOT NULL PRIMARY KEY,
                    name         TEXT,
                    first        TEXT
                );
                
                CREATE LOCAL VIEW V1 AS SELECT
                    o.order_id,
                    o.amount,
                    c.name
                FROM orders1 AS o
                JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE LOCAL VIEW V2 AS SELECT
                    o.order_id,
                    o.amount,
                    c.first
                FROM orders2 AS o
                JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE VIEW V AS (SELECT * FROM V1) UNION ALL (SELECT * FROM V2);""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO customers (customer_id, name, first) VALUES
                  (1, 'Johnson', 'Alice'),
                  (2, 'Smith',   'Bob'),
                  (3, 'White',   'Carol');
                INSERT INTO orders1 (order_id, customer_id, amount) VALUES
                  (101, 1, 120.50),   -- matches Alice
                  (102, 2,  75.00),   -- matches Bob
                  (103, 9,  33.33);   -- no matching customer
                INSERT INTO orders2 (order_id, customer_id, amount) VALUES
                  (201, 2,  88.00),   -- matches Bob
                  (202, 3, 150.00),   -- matches Carol
                  (203, 8,  42.42);   -- no matching customer
                """, """
                 order_id | amount | name    | weight
                ---------------------------------------
                 101      | 120.50 | Johnson|  1
                 102      | 75.00  | Smith|    1
                 201      | 88.00  | Bob|      1
                 202      | 150.00 | Carol|    1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndexCount = 0;

            @Override
            public void postorder(DBSPMapIndexOperator index) {
                this.mapIndexCount++;
                // The shared index holds the two columns that the joins read, and not the
                // third column of 'customers'
                Assert.assertEquals(2, index.getOutputIndexedZSetType()
                        .elementType.to(DBSPTypeTuple.class).size());
            }

            @Override
            public void endVisit() {
                // The MapIndex over 'customers' is kept, since a join does not share the
                // index of a table.  Both joins read this index.
                Assert.assertEquals(1, this.mapIndexCount);
            }
        });
    }

    @Test
    public void issue5815b() {
        // Same as before, but one inner join and one left join,
        // where customers is on the left side of the left join
        var ccs = this.getCCS("""
                CREATE TABLE orders1 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE orders2 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE customers (
                    customer_id  INT NOT NULL PRIMARY KEY,
                    name         TEXT,
                    first        TEXT
                );
                
                CREATE LOCAL VIEW V1 AS SELECT
                    o.order_id,
                    o.amount,
                    c.name
                FROM customers AS c
                LEFT JOIN orders1 AS o
                    ON o.customer_id = c.customer_id;
                
                CREATE LOCAL VIEW V2 AS SELECT
                    o.order_id,
                    o.amount,
                    c.first
                FROM orders2 AS o
                JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE VIEW V AS (SELECT * FROM V1) UNION ALL (SELECT * FROM V2);""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO customers (customer_id, name, first) VALUES
                  (1, 'Johnson', 'Alice'),
                  (2, 'Smith',   'Bob'),
                  (3, 'White',   'Carol');
                INSERT INTO orders1 (order_id, customer_id, amount) VALUES
                  (101, 1, 120.50),   -- matches Alice
                  (102, 2,  75.00),   -- matches Bob
                  (103, 9,  33.33);   -- no matching customer
                INSERT INTO orders2 (order_id, customer_id, amount) VALUES
                  (201, 2,  88.00),   -- matches Bob
                  (202, 3, 150.00),   -- matches Carol
                  (203, 8,  42.42);   -- no matching customer
                """, """
                 order_id | amount | name    | weight
                ---------------------------------------
                 101      | 120.50 | Johnson|  1
                 102      | 75.00  | Smith|    1
                          |        | White|    1
                 201      | 88.00  | Bob|      1
                 202      | 150.00 | Carol|    1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndexCount = 0;

            @Override
            public void postorder(DBSPMapIndexOperator index) {
                this.mapIndexCount++;
                // The shared index holds the two columns that the joins read, and not the
                // third column of 'customers'
                Assert.assertEquals(2, index.getOutputIndexedZSetType()
                        .elementType.to(DBSPTypeTuple.class).size());
            }

            @Override
            public void endVisit() {
                // The MapIndex over 'customers' is kept, since a join does not share the
                // index of a table.  Both joins read this index.
                Assert.assertEquals(1, this.mapIndexCount);
            }
        });
    }

    @Test
    public void issue5815c() {
        // Self-join
        var ccs = this.getCCS("""
                CREATE TABLE customers (
                    customer_id  INT NOT NULL PRIMARY KEY,
                    name         TEXT,
                    first        TEXT
                );
                
                CREATE VIEW V AS SELECT
                    c1.first,
                    c2.name as name1,
                    c1.name
                FROM customers AS c1
                JOIN customers AS c2
                    ON c1.customer_id = c2.customer_id;""").withStringTrim();
        // Validated on Postgres
        ccs.step("""
                INSERT INTO customers (customer_id, name, first) VALUES
                  (1, 'Johnson', 'Alice'),
                  (2, 'Smith',   'Bob'),
                  (3, 'White',   'Carol');""", """
                 first | name1   | name    | weight
                ------------------------------------
                 Alice | Johnson | Johnson | 1
                 Bob   | Smith   | Smith   | 1
                 Carol | White   | White   | 1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndexCount = 0;

            @Override
            public void postorder(DBSPMapIndexOperator index) {
                this.mapIndexCount++;
                // The shared index holds the two columns that the joins read, and not the
                // third column of 'customers'
                Assert.assertEquals(2, index.getOutputIndexedZSetType()
                        .elementType.to(DBSPTypeTuple.class).size());
            }

            @Override
            public void endVisit() {
                // The MapIndex over 'customers' is kept, since a join does not share the
                // index of a table.  Both joins read this index.
                Assert.assertEquals(1, this.mapIndexCount);
            }
        });
    }

    @Test
    public void issue5815d() {
        // three pairwise joins, validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE A (
                    id INT,
                    value varchar,
                    a INT
                );
                
                CREATE TABLE B (
                    id INT,
                    value varchar,
                    b INT
                );
                
                CREATE TABLE C (
                    id INT,
                    value varchar,
                    C INT
                );
                
                CREATE VIEW V AS
                WITH
                    AB AS (
                        SELECT
                            A.id,
                            'A_B' AS type,
                            A.value AS l,
                            B.value AS r,
                            A.a
                        FROM A
                        JOIN B ON A.id = B.id
                    ),
                    BC AS (
                        SELECT
                            B.id,
                            'B_C' AS type,
                            B.value AS l,
                            C.value AS r,
                            B.b
                        FROM B
                        JOIN C ON B.id = C.id
                    ),
                    AC AS (
                        SELECT
                            A.id,
                            'A_C' AS type,
                            A.value AS l,
                            C.value AS r,
                            C.c
                        FROM A
                        JOIN C ON A.id = C.id
                    )
                SELECT * FROM AB
                UNION ALL
                SELECT * FROM BC
                UNION ALL
                SELECT * FROM AC;
                """);
        ccs.step("""
                INSERT INTO A VALUES
                  (1, 'A1', 0), (2, 'A2', 0), (3, 'A3', 0);
                
                INSERT INTO B VALUES
                  (1, 'B1', 1), (2, 'B2', 1), (4, 'B4', 1);
                
                INSERT INTO C VALUES
                  (1, 'C1', 2), (2, 'C2', 2), (5, 'C5', 2);""", """
                  id | type | l | r | a | weight
                 --------------------------------
                  1   | A_B| A1| B1| 0 | 1
                  2   | A_B| A2| B2| 0 | 1
                  1   | B_C| B1| C1| 1 | 1
                  2   | B_C| B2| C2| 1 | 1
                  1   | A_C| A1| C1| 2 | 1
                  2   | A_C| A2| C2| 2 | 1""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndex = 0;

            @Override
            public void postorder(DBSPFlatMapIndexOperator node) {
                this.mapIndex++;
            }

            @Override
            public void postorder(DBSPMapIndexOperator node) {
                this.mapIndex++;
            }

            @Override
            public void endVisit() {
                // Only one index for each input
                Assert.assertEquals(3, this.mapIndex);
            }
        });
    }

    @Test
    public void testSharedIndexGC() {
        // Example from issue5815 with LATENESS
        var ccs = this.getCCS("""
                CREATE TABLE orders1 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE orders2 (
                    order_id     INT NOT NULL PRIMARY KEY,
                    customer_id  INT LATENESS 2,
                    amount       DECIMAL(10,2)
                );
                
                CREATE TABLE customers (
                    customer_id  INT NOT NULL PRIMARY KEY LATENESS 2,
                    name         TEXT,
                    first        TEXT
                );
                
                CREATE LOCAL VIEW V1 AS SELECT
                    o.order_id,
                    o.amount,
                    c.name
                FROM orders1 AS o
                LEFT JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE LOCAL VIEW V2 AS SELECT
                    o.order_id,
                    o.amount,
                    c.first
                FROM orders2 AS o
                LEFT JOIN customers AS c
                    ON o.customer_id = c.customer_id;
                
                CREATE VIEW V AS (SELECT * FROM V1) UNION ALL (SELECT * FROM V2);""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int mapIndexCount = 0;

            @Override
            public void postorder(DBSPMapIndexOperator unused) {
                this.mapIndexCount++;
            }

            @Override
            public void postorder(DBSPFlatMapIndexOperator unused) {
                this.mapIndexCount++;
            }

            @Override
            public void endVisit() {
                // Both joins read one index of customers: the join with orders1 keeps every
                // customer, so the shared integral is not garbage collected
                Assert.assertEquals(3, this.mapIndexCount);
            }
        });
    }

    @Test
    public void issue5935() {
        PrintStream savedErr = System.err;
        System.setErr(NullPrintStream.INSTANCE);
        var ccs = this.getCCS("""
                CREATE TABLE orders (
                    order_id              INT NOT NULL PRIMARY KEY,
                    order_date            DATE NOT NULL,
                    billing_customer_id   INT,
                    shipping_customer_id  INT
                );
                
                CREATE TABLE customers (
                    customer_id   INT NOT NULL PRIMARY KEY,
                    customer_name VARCHAR(200) NOT NULL,
                    region        TINYINT NOT NULL
                );
                
                CREATE VIEW V AS SELECT
                    o.order_id,
                    o.order_date,
                    bc.customer_name AS billing_name,
                    bc.region        AS billing_region,
                    sc.customer_name AS shipping_name,
                    sc.region        AS shipping_region
                FROM orders AS o
                LEFT JOIN customers AS bc
                    ON o.billing_customer_id = bc.customer_id
                LEFT JOIN customers AS sc
                    ON o.shipping_customer_id = sc.customer_id
                ORDER BY o.order_id;""");
        System.setErr(savedErr);
        // Validated on Postgres
        ccs.stepWeightOne("""
                INSERT INTO CUSTOMERS VALUES
                  (1, 'Alice',   0),
                  (2, 'Bob',     1),
                  (3, 'Carol',   2),
                  (4, 'Dave',    3);
                INSERT INTO orders (order_id, order_date, billing_customer_id, shipping_customer_id) VALUES
                  -- both billing + shipping
                  (101, DATE '2024-01-10', 1, 2),
                  -- billing only
                  (102, DATE '2024-01-11', 3, NULL),
                  -- shipping only
                  (103, DATE '2024-01-12', NULL, 4),
                  -- neither
                  (104, DATE '2024-01-13', NULL, NULL),
                  -- same customer for both roles
                  (105, DATE '2024-01-14', 2, 2);""", """
                 order_id | order_date | billing_name | billing_region | shipping_name | shipping_region
                ------------------------------------------------------------------------------------------
                  101     | 2024-01-10 | Alice|         0              | Bob|            1
                  102     | 2024-01-11 | Carol|         2              |NULL           |
                  103     | 2024-01-12 |NULL          |                | Dave|           3
                  104     | 2024-01-13 |NULL          |                |NULL           |
                  105     | 2024-01-14 | Bob|           1              | Bob|            1""");
    }

    @Test
    public void failInLateness() {
        this.getCC("""
                CREATE TABLE ID_0 (
                   ID_1 VARCHAR(90) NOT NULL PRIMARY KEY,
                   ID_2 INTEGER NOT NULL,
                   ID_3 VARCHAR(60) NOT NULL,
                   ID_6 TIMESTAMP NOT NULL,
                   ID_7 VARCHAR(60) NOT NULL
                );
                CREATE TABLE ID_20 (
                   ID_1 VARCHAR(110) NOT NULL PRIMARY KEY,
                   ID_2 SMALLINT NOT NULL,
                   ID_21 VARCHAR(64),
                   ID_22 DECIMAL(38, 0),
                   ID_23 INTEGER,
                   ID_24 BIGINT NOT NULL PRIMARY KEY LATENESS 216000 :: BIGINT,
                   ID_25 TIMESTAMP NOT NULL
                );
                
                CREATE LOCAL VIEW ID_26 AS
                SELECT ID_2, ID_3 AS ID_21, CAST(ID_7 AS BIGINT UNSIGNED) AS ID_27, ID_6 AS ID_28
                FROM ID_0;
                
                CREATE LOCAL VIEW ID_36 AS
                SELECT
                  ID_30.ID_2,
                  ID_30.ID_21,
                  SUM(CASE WHEN ID_30.ID_23 = 1 THEN ID_30.ID_22 ELSE 0 END) AS ID_37,
                  SUM(CASE WHEN ID_30.ID_23 = 2 THEN ID_30.ID_22 ELSE 0 END) AS ID_38,
                  MAX(ID_30.ID_24) AS ID_33, MAX(ID_30.ID_25) AS ID_34
                FROM ID_20 AS ID_30
                    INNER JOIN ID_26 AS ID_35 ON ID_30.ID_2 = ID_35.ID_2 AND ID_30.ID_21 = ID_35.ID_21
                WHERE ID_30.ID_25 > ID_35.ID_28
                GROUP BY ID_30.ID_2, ID_30.ID_21;
                
                CREATE VIEW ID_39 AS
                SELECT
                  ID_35.ID_2,
                  ID_35.ID_21,
                  COALESCE(ID_41.ID_37, 0) AS ID_31,
                  COALESCE(ID_41.ID_38, 0) AS ID_32,
                  COALESCE(ID_41.ID_33, 0) AS ID_33,
                  ID_35.ID_27 + COALESCE(ID_41.ID_37, 0) - COALESCE(ID_41.ID_38, 0) AS ID_40
                FROM ID_26 AS ID_35
                    LEFT JOIN ID_36 AS ID_41 ON ID_35.ID_2 = ID_41.ID_2 AND ID_35.ID_21 = ID_41.ID_21;""");
    }

    @Test
    public void rankTests() throws SQLException {
        // Run a series of random incremental tests using RANK and DENSE_RANK and compare
        // the results with the embedded database.
        Random random = new Random();
        var seed = random.nextInt(10000);
        // This is like a proptest: print seed in case we need to reproduce a bug
        System.out.println(this.currentTestInformation + " random seed: " + seed);
        random.setSeed(seed);
        String program = """
                CREATE TABLE T(g INT, x INT);
                CREATE VIEW V AS SELECT g, x, RANK() OVER (PARTITION BY g ORDER BY x NULLS FIRST) FROM T;""";
        var ccs = this.getCCS(program);

        var i32 = DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT32, true);
        var i64 = DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT64, false);
        var elementType = new DBSPTypeTuple(i32, i32);
        // initially empty
        DBSPZSetExpression current = new DBSPZSetExpression(elementType);
        DBSPZSetExpression lastOutput = new DBSPZSetExpression(new DBSPTypeTuple(i32, i32, i64));
        ccs.step(new Change("T", current.deepCopy()), new Change("V", lastOutput));

        BiFunction<Random, Integer, Integer> gen = (r, b) -> r.nextInt(10) < 1 ? null : r.nextInt(b);

        for (var j = 0; j < 20; j++) {
            // Generate a delta
            boolean insert = random.nextInt(5) < 4;
            if (current.isEmpty())
                insert = true;
            final DBSPExpression deltaTuple;
            final long weight;
            if (!insert) {
                var entries = new ArrayList<>(current.data.entrySet());
                int indexToDelete = random.nextInt(entries.size());
                weight = -entries.get(indexToDelete).getValue();
                deltaTuple = entries.get(indexToDelete).getKey();
            } else {
                weight = random.nextInt(2) + 1;
                deltaTuple = new DBSPTupleExpression(
                        new DBSPI32Literal(gen.apply(random, 2), true),
                        new DBSPI32Literal(gen.apply(random, 20), true));
            }
            var delta = new DBSPZSetExpression(elementType);
            delta.append(deltaTuple, weight);
            current.append(delta);

            String statement = zsetToDBScript("T", current);
            Change expectedResult = ccs.computeOutputResultWithDB(program, statement);
            // The expected result is not incremental
            DBSPZSetExpression output = expectedResult.getSet(0).data();
            DBSPZSetExpression outputDelta = output.deepCopy();
            outputDelta.append(lastOutput.negate());
            lastOutput = output.deepCopy();
            ccs.step(new Change("T", delta), new Change("V", outputDelta));
        }
    }

    @Test
    public void testSumCase() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, bid INT, ts TIMESTAMP, ts0 TIMESTAMP, s INT);
                CREATE VIEW V AS
                SELECT id, bid,
                    SUM(
                        CASE
                            WHEN ts >= (ts0 - INTERVAL '180' DAY)
                            AND NOT s IS NULL THEN 1
                            ELSE 0
                        END
                    )
                FROM T GROUP BY id, bid;
                """);
        ccs.stepWeightOne("", """
                 id | bid | sum
                ----------------""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1, 1, 0, 0, 0);", """
                 id | bid | sum
                ----------------
                 1  | 1   | 1""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, NULL, NULL, NULL, NULL);", """
                 id | bid | sum
                ----------------
                    |     | 0""");
        ccs.stepWeightOne("INSERT INTO T VALUES(0, 0, NULL, NULL, NULL);", """
                 id | bid | sum
                ----------------
                 0  | 0   | 0""");
        ccs.step("REMOVE FROM T VALUES(0, 0, NULL, NULL, NULL);", """
                 id | bid | sum | weight
                -------------------------
                 0  | 0   | 0 | -1""");
    }

    @Test
    public void issue2808() {
        // Check the API for blocking until compaction is completed
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT, bid INT, ts TIMESTAMP, ts0 TIMESTAMP, s INT);
                CREATE VIEW V AS
                SELECT id, bid,
                    SUM(
                        CASE
                            WHEN ts >= (ts0 - INTERVAL '180' DAY)
                            AND NOT s IS NULL THEN 1
                            ELSE 0
                        END
                    )
                FROM T GROUP BY id, bid;
                """).compactAfterEachStep();
        ccs.stepWeightOne("", """
                 id | bid | sum
                ----------------""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1, 1, 0, 0, 0);", """
                 id | bid | sum
                ----------------
                 1  | 1   | 1""");
    }

    @Test
    public void issue6350a() {
        var ccs = this.getCCS("""
                CREATE TABLE T (
                   id UUID,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 3 DAYS,
                   ea VARCHAR
                );
                
                CREATE VIEW V AS
                SELECT
                  me.id,
                  me.ts,
                  ARRAY_TO_STRING(ARRAY_AGG(prev.ea), ' '),
                  COUNT(prev.ea),
                  MAX(prev.ts)
                FROM T AS me
                JOIN T AS prev
                  ON prev.id = me.id
                 AND prev.ts BETWEEN me.ts - INTERVAL '3' HOURS AND me.ts
                GROUP BY me.id, me.ts;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int retains = 0;

            @Override
            public void postorder(DBSPIntegrateTraceRetainValuesOperator node) {
                this.retains++;
            }

            @Override
            public void endVisit() {
                // The two sides of the self-join share one trace, with one merged retain_values operator
                Assert.assertEquals(1, this.retains);
            }
        });
    }

    @Test
    public void issue6350b() {
        // swap two fields in the table compared with issue6350a; this used to cause a crash in the compiler
        var ccs = this.getCCS("""
                CREATE TABLE T (
                   id UUID,
                   ea VARCHAR,
                   ts TIMESTAMP NOT NULL LATENESS INTERVAL 3 DAYS
                );
                
                CREATE VIEW V AS
                SELECT
                  me.id,
                  me.ts,
                  ARRAY_TO_STRING(ARRAY_AGG(prev.ea), ' '),
                  COUNT(prev.ea),
                  MAX(prev.ts)
                FROM T AS me
                JOIN T AS prev
                  ON prev.id = me.id
                 AND prev.ts BETWEEN me.ts - INTERVAL '3' HOURS AND me.ts
                GROUP BY me.id, me.ts;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int retains = 0;

            @Override
            public void postorder(DBSPIntegrateTraceRetainValuesOperator node) {
                this.retains++;
            }

            @Override
            public void endVisit() {
                // The two sides of the self-join share one trace, with one merged retain_values operator
                Assert.assertEquals(1, this.retains);
            }
        });
    }

    @Test
    public void issue6279() {
        // Results were validated using Postgres
        String prefix = """
                CREATE TABLE T(x INT, y INT);
                CREATE TABLE S(x INT, z INT);
                CREATE LOCAL VIEW V AS SELECT * FROM T JOIN S ON T.x = S.x;
                """;

        String insert = """
                INSERT INTO T(x, y) VALUES
                  (1, 5),
                  (1, 12),
                  (2, 3),
                  (3, 20),
                  (4, 7);
                INSERT INTO S(x, z) VALUES
                  (1, 100),
                  (2, 200),
                  (5, 300);""";

        // Pull filter above left input of join
        var ccs = this.getCCS(prefix + "CREATE VIEW W AS SELECT * FROM V WHERE y < 10;");
        ccs.stepWeightOne(insert, """
                 T.x | y | S.x | z
                -----------------------
                 1   | 5 | 1   | 100
                 2   | 3 | 2   | 200""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPFilterOperator node) {
                Assert.fail("Should have been eliminated");
            }

            @Override
            public void postorder(DBSPJoinFilterMapOperator node) {
                Assert.fail("Should not be present");
            }
        });

        // Pull filter above right input of join
        ccs = this.getCCS(prefix + "CREATE VIEW W AS SELECT * FROM V WHERE z > 10;");
        ccs.stepWeightOne(insert, """
                 T.x |  y | S.x | z
                -----------------------
                 1   |  5 | 1   | 100
                 2   |  3 | 2   | 200
                 1   | 12 | 1   | 100""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPFilterOperator node) {
                Assert.fail("Should have been eliminated");
            }

            @Override
            public void postorder(DBSPJoinFilterMapOperator node) {
                Assert.fail("Should not be present");
            }
        });

        // Pull filter above both input of join
        ccs = this.getCCS(prefix + "CREATE VIEW W AS SELECT * FROM V WHERE x < 10;");
        ccs.stepWeightOne(insert, """
                 T.x |  y | S.x | z
                -----------------------
                 1   |  5 | 1   | 100
                 2   |  3 | 2   | 200
                 1   | 12 | 1   | 100""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPFilterOperator node) {
                Assert.fail("Should have been eliminated");
            }

            @Override
            public void postorder(DBSPJoinFilterMapOperator node) {
                Assert.fail("Should not be present");
            }
        });

        // Pull key filter only above left input of left join
        ccs = this.getCCS(""" 
                CREATE TABLE T(x INT, y INT);
                CREATE TABLE S(x INT, z INT);
                CREATE LOCAL VIEW V AS SELECT * FROM T LEFT JOIN S ON T.x = S.x;
                CREATE VIEW W AS SELECT * FROM V WHERE x < 10;""");
        ccs.stepWeightOne(insert, """
                 T.x |  y | S.x | z
                -----------------------
                 1   |  5 | 1   | 100
                 1   | 12 | 1   | 100
                 2   |  3 | 2   | 200
                 3   | 20 |NULL |NULL
                 4   |  7 |NULL |NULL""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPFilterOperator node) {
                Assert.fail("Should have been eliminated");
            }

            @Override
            public void postorder(DBSPLeftJoinFilterMapOperator node) {
                Assert.fail("Should not be present");
            }
        });

        // Do not pull filter above right input of left join
        ccs = this.getCCS(""" 
                CREATE TABLE T(x INT, y INT);
                CREATE TABLE S(x INT, z INT);
                CREATE LOCAL VIEW V AS SELECT * FROM T LEFT JOIN S ON T.x = S.x;
                CREATE VIEW W AS SELECT * FROM V WHERE z > 10;""");
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            int filters = 0;

            @Override
            public void postorder(DBSPLeftJoinFilterMapOperator node) {
                this.filters++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.filters);
            }
        });
    }

    /** ENFORCE_POSITIVE_INPUTS catches a delete of an absent row in an incremental circuit. */
    @Test
    public void testEnforcePositiveInputs() {
        String sql = """
                SET ENFORCE_POSITIVE_INPUTS = TRUE;
                CREATE TABLE T(x INT NOT NULL);
                CREATE VIEW V AS SELECT x FROM T;""";
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        this.runtimeFail(compiler, "REMOVE FROM T VALUES (1);",
                "Table t: negative weight found");
    }

    @Test
    public void issue2555b() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT NOT NULL PRIMARY KEY, grp INT, v VARCHAR);
                CREATE VIEW V AS SELECT t.id,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id) AS children,
                  ARRAY(SELECT u.id, u.v FROM T u WHERE u.grp = t.id) AS pairs
                FROM T t;""").withStringTrim();
        // Validated on Postgres, with ROW(u.id, u.v) for pairs and ORDER BY u.v NULLS FIRST, u.id.
        // The rows with grp 1 sort the same by id and by v, so the arrays do not depend on the order
        // of the fields in the aggregated values.
        ccs.stepWeightOne("""
                INSERT INTO T VALUES (1, NULL, 'a'), (2, 1, NULL), (3, 1, 'b'), (4, 1, 'c'), (5, 2, 'd'), (6, 3, 'e');""", """
                 id | children      | pairs
                -------------------------------------------------
                 1  | {NULL, b, c}  | { {2,NULL}, {3, b}, {4, c} }
                 2  | { d}          | { {5, d} }
                 3  | { e}          | { {6, e} }
                 4  | {}            | {}
                 5  | {}            | {}
                 6  | {}            | {}""");
        ccs.step("REMOVE FROM T VALUES (5, 2, 'd');", """
                 id | children      | pairs      | weight
                ---------------------------------------------
                 2  | { d}          | { {5, d} } | -1
                 2  | {}            | {}         | 1
                 5  | {}            | {}         | -1""");
    }

    @Test
    public void issue2555OrderBy() {
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT NOT NULL PRIMARY KEY, grp INT, v INT);
                CREATE VIEW V AS SELECT t.id,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id ORDER BY u.v) AS a,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id ORDER BY u.id DESC) AS b,
                  ARRAY(SELECT u.v + 1 FROM T u WHERE u.grp = t.id ORDER BY u.v % 3 DESC, u.id) AS c,
                  ARRAY(SELECT u.id, u.v FROM T u WHERE u.grp = t.id ORDER BY u.v DESC) AS d,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id ORDER BY u.v LIMIT 2) AS e
                FROM T t;""");
        // Validated on Postgres, with ROW(u.id, u.v) for d, NULLS FIRST for the ascending keys
        // and NULLS LAST for the descending keys
        ccs.stepWeightOne("INSERT INTO T VALUES (1, NULL, 5), (2, 1, 7), (3, 1, NULL), (4, 1, 4), (5, 1, 8), (6, 2, 9);", """
                 id | a            | b            | c            | d                                 | e
                ------------------------------------------------------------------------------------------------
                 1  | {NULL,4,7,8} | {8,4,NULL,7} | {9,8,5,NULL} | { {5,8}, {2,7}, {4,4}, {3,NULL} } | {NULL,4}
                 2  | {9}          | {9}          | {10}         | { {6,9} }                         | {9}
                 3  | {}           | {}           | {}           | {}                                | {}
                 4  | {}           | {}           | {}           | {}                                | {}
                 5  | {}           | {}           | {}           | {}                                | {}
                 6  | {}           | {}           | {}           | {}                                | {}""");
        ccs.step("REMOVE FROM T VALUES (2, 1, 7); INSERT INTO T VALUES (7, 1, 3);", """
                 id | a            | b            | c            | d                                 | e        | weight
                ---------------------------------------------------------------------------------------------------------
                 1  | {NULL,4,7,8} | {8,4,NULL,7} | {9,8,5,NULL} | { {5,8}, {2,7}, {4,4}, {3,NULL} } | {NULL,4} | -1
                 1  | {NULL,3,4,8} | {3,8,4,NULL} | {9,5,4,NULL} | { {5,8}, {4,4}, {7,3}, {3,NULL} } | {NULL,3} | 1
                 2  | {9}          | {9}          | {10}         | { {6,9} }                         | {9}      | -1
                 7  | {}           | {}           | {}           | {}                                | {}       | 1""");
    }

    @Test
    public void subQueryOrderBy() {
        // ARRAY sub-queries without correlation
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT NOT NULL PRIMARY KEY, v INT);
                CREATE VIEW V AS SELECT
                  ARRAY(SELECT v FROM T ORDER BY v DESC) AS a,
                  ARRAY(SELECT v FROM T ORDER BY id DESC) AS b,
                  ARRAY(SELECT id, v FROM T ORDER BY v, id DESC) AS c,
                  ARRAY(SELECT v FROM T ORDER BY v DESC LIMIT 2) AS d;""");
        // Validated on Postgres, with ROW(id, v) for c, NULLS FIRST for the ascending keys
        // and NULLS LAST for the descending keys
        ccs.stepWeightOne("INSERT INTO T VALUES (1, 5), (2, 7), (3, NULL), (4, 4), (5, 7);", """
                 a              | b              | c                                        | d
                ----------------------------------------------------------------------------------
                 {7,7,5,4,NULL} | {7,4,NULL,7,5} | { {3,NULL}, {4,4}, {1,5}, {5,7}, {2,7} } | {7,7}""");
        ccs.step("REMOVE FROM T VALUES (2, 7); INSERT INTO T VALUES (6, 9);", """
                 a              | b              | c                                        | d     | weight
                -------------------------------------------------------------------------------------------
                 {7,7,5,4,NULL} | {7,4,NULL,7,5} | { {3,NULL}, {4,4}, {1,5}, {5,7}, {2,7} } | {7,7} | -1
                 {9,7,5,4,NULL} | {9,7,4,NULL,5} | { {3,NULL}, {4,4}, {1,5}, {5,7}, {6,9} } | {9,7} | 1""");
    }

    @Test
    public void subQueryEmptyInput() {
        // An empty ARRAY or MAP sub-query must not remove the rows of T
        var ccs = this.getCCS("""
                CREATE TABLE T(id INT NOT NULL);
                CREATE TABLE U(v INT NOT NULL);
                CREATE VIEW V AS SELECT id, ARRAY(SELECT v FROM U) AS a, CARDINALITY(MAP(SELECT v, v + 1 FROM U)) AS m FROM T;""");
        // The ARRAY column is validated on Postgres, which has no MAP
        ccs.stepWeightOne("INSERT INTO T VALUES (1), (2);", """
                 id | a  | m
                -------------
                 1  | {} | 0
                 2  | {} | 0""");
        ccs.step("INSERT INTO U VALUES (3);", """
                 id | a   | m | weight
                -----------------------
                 1  | {}  | 0 | -1
                 2  | {}  | 0 | -1
                 1  | {3} | 1 | 1
                 2  | {3} | 1 | 1""");
        ccs.step("REMOVE FROM U VALUES (3);", """
                 id | a   | m | weight
                -----------------------
                 1  | {}  | 0 | 1
                 2  | {}  | 0 | 1
                 1  | {3} | 1 | -1
                 2  | {3} | 1 | -1""");
    }

    /** Counts the binary joins and collects the star joins of a circuit */
    static class CountJoins extends CircuitVisitor {
        int binaryJoins = 0;
        final List<DBSPStarJoinBaseOperator> starJoins = new ArrayList<>();

        CountJoins(DBSPCompiler compiler) {
            super(compiler);
        }

        @Override
        public void postorder(DBSPJoinBaseOperator join) {
            this.binaryJoins++;
        }

        @Override
        public void postorder(DBSPStarJoinBaseOperator join) {
            this.starJoins.add(join);
        }
    }

    @Test
    public void latestVersionStarJoin() {
        // The latest version of each uid, joined on uid with aggregates of the same table
        var ccs = this.getCCS("""
                CREATE TABLE t(uid BIGINT, version BIGINT, add_version BIGINT, moment BIGINT, deleted BIGINT, x INT);
                CREATE VIEW latest AS
                SELECT s.uid, s.version, s.x, c.created
                FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY uid ORDER BY moment DESC, version DESC) AS rn
                      FROM t WHERE version IS NOT NULL) AS s
                JOIN (SELECT uid, MIN(CASE WHEN version = add_version THEN moment END) AS created
                      FROM t WHERE version IS NOT NULL
                      GROUP BY uid HAVING NOT BOOL_OR(deleted IS NOT NULL AND version = deleted)) AS c
                ON s.uid = c.uid
                WHERE s.rn = 1;""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO t VALUES (1, 1, 1, 10, NULL, 100), (1, 2, 1, 20, NULL, 101), (2, 1, 1, 5, NULL, 200),
                  (2, 2, 1, 5, NULL, 201), (3, 1, 1, 1, NULL, 300), (3, 2, 1, 2, 2, 301), (NULL, 1, 1, 1, NULL, 400),
                  (4, NULL, 1, 9, NULL, 500), (4, 1, NULL, 3, NULL, 501);""", """
                 uid | version | x   | created | weight
                -----------------------------------------
                 1   | 2       | 101 | 10      | 1
                 2   | 2       | 201 | 5       | 1
                 4   | 1       | 501 |NULL     | 1""");
        ccs.step("INSERT INTO t VALUES (1, 3, 1, 30, NULL, 102);", """
                 uid | version | x   | created | weight
                -----------------------------------------
                 1   | 2       | 101 | 10      | -1
                 1   | 3       | 102 | 10      | 1""");
        ccs.step("REMOVE FROM t VALUES (3, 2, 1, 2, 2, 301);", """
                 uid | version | x   | created | weight
                -----------------------------------------
                 3   | 1       | 300 | 1       | 1""");
        ccs.step("INSERT INTO t VALUES (2, 3, 1, 6, 3, 202);", """
                 uid | version | x   | created | weight
                -----------------------------------------
                 2   | 2       | 201 | 5       | -1""");
        // One star join reads the output integrals of the TopK and of the aggregates
        CountJoins joins = new CountJoins(ccs.compiler);
        ccs.visit(joins);
        Assert.assertEquals(0, joins.binaryJoins);
        Assert.assertEquals(1, joins.starJoins.size());
        for (OutputPort input: joins.starJoins.get(0).inputs)
            Assert.assertTrue(SeparateIntegrators.hasPostIntegrator(input.simpleNode()));
    }

    @Test
    public void filterBetweenJoins() {
        // Table a has two rows with key 1, so the filter, which reads both inputs of the inner join,
        // stays between the joins
        var ccs = this.getCCS("""
                CREATE TABLE a(k INT, x INT, ua INT);
                CREATE TABLE b(k INT, y INT, ub INT);
                CREATE TABLE c(k INT, z INT, uc INT);
                CREATE VIEW v AS
                SELECT ab.k, ab.x, ab.y, c.z
                FROM (SELECT a.k, a.x, b.y FROM a JOIN b ON a.k = b.k WHERE a.x + b.y > 10) AS ab
                JOIN c ON ab.k = c.k;""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO a VALUES (1, 5, 0), (1, 9, 0), (2, 3, 0), (NULL, 20, 0), (3, 10, 0);
                INSERT INTO b VALUES (1, 6, 0), (2, 4, 0), (NULL, 1, 0), (3, 1, 0);
                INSERT INTO c VALUES (1, 100, 0), (2, 200, 0), (NULL, 300, 0), (3, 300, 0);""", """
                 k | x  | y | z   | weight
                ----------------------------
                 1 | 5  | 6 | 100 | 1
                 1 | 9  | 6 | 100 | 1
                 3 | 10 | 1 | 300 | 1""");
        ccs.step("INSERT INTO b VALUES (2, 8, 0);", """
                 k | x | y | z   | weight
                --------------------------
                 2 | 3 | 8 | 200 | 1""");
        ccs.step("REMOVE FROM c VALUES (1, 100, 0);", """
                 k | x | y | z   | weight
                --------------------------
                 1 | 5 | 6 | 100 | -1
                 1 | 9 | 6 | 100 | -1""");
        CountJoins joins = new CountJoins(ccs.compiler);
        ccs.visit(joins);
        Assert.assertEquals(2, joins.binaryJoins);
        Assert.assertEquals(0, joins.starJoins.size());
    }

    @Test
    public void filtersBeforeAndAfterRootJoin() {
        // The join key is the primary key of the tables, so the filter of ab moves after the star join.  The
        // filter of v reads two inputs of the root join; one filter-map star join checks both
        var ccs = this.getCCS("""
                CREATE TABLE a(k INT NOT NULL PRIMARY KEY, x INT, ua INT);
                CREATE TABLE b(k INT NOT NULL PRIMARY KEY, y INT, ub INT);
                CREATE TABLE c(k INT NOT NULL PRIMARY KEY, z INT, uc INT);
                CREATE VIEW v AS
                SELECT ab.k, ab.x, ab.y, c.z
                FROM (SELECT a.k, a.x, b.y FROM a JOIN b ON a.k = b.k WHERE a.x + b.y > 10) AS ab
                JOIN c ON ab.k = c.k
                WHERE ab.y = c.z OR c.z = 0;""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO a VALUES (1, 5, 0), (2, 3, 0), (3, 10, 0);
                INSERT INTO b VALUES (1, 6, 0), (2, 4, 0), (3, 1, 0);
                INSERT INTO c VALUES (1, 6, 0), (2, 0, 0), (3, 300, 0);""", """
                 k | x | y | z | weight
                ------------------------
                 1 | 5 | 6 | 6 | 1""");
        ccs.step("""
                INSERT INTO a VALUES (4, 20, 0);
                INSERT INTO b VALUES (4, 1, 0);
                INSERT INTO c VALUES (4, 0, 0);""", """
                 k | x  | y | z | weight
                -------------------------
                 4 | 20 | 1 | 0 | 1""");
        CountJoins joins = new CountJoins(ccs.compiler);
        ccs.visit(joins);
        Assert.assertEquals(0, joins.binaryJoins);
        Assert.assertEquals(1, joins.starJoins.size());
        // Each input keeps only the column that v reads
        for (OutputPort input: joins.starJoins.get(0).inputs)
            Assert.assertEquals(1, input.getOutputIndexedZSetType().elementType.to(DBSPTypeTuple.class).size());
        // The operations that read the output of the star join
        List<String> readers = new ArrayList<>();
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPSimpleOperator operator) {
                for (OutputPort input: operator.inputs)
                    if (input.node().is(DBSPStarJoinBaseOperator.class))
                        readers.add(operator.operation);
            }
        });
        Assert.assertFalse(readers.toString(), readers.contains("filter") || readers.contains("flat_map"));
    }

    @Test
    public void filterBetweenJoinsSharedIndex() {
        // CreateStarJoins runs after the view operator of ab is removed and the indexes are narrowed.
        // View w reads another column of a with the same key, so the star join of v reads a shared index.
        // The join key is the primary key of the tables, so the filter of ab moves after the star join.
        var ccs = this.getCCS("""
                CREATE TABLE a(k INT NOT NULL PRIMARY KEY, x INT, y INT);
                CREATE TABLE b(k INT NOT NULL PRIMARY KEY, y INT);
                CREATE TABLE c(k INT NOT NULL PRIMARY KEY, z INT);
                CREATE TABLE d(k INT, q INT);
                CREATE LOCAL VIEW ab AS SELECT a.k, a.x, b.y FROM a JOIN b ON a.k = b.k WHERE a.x + b.y > 10;
                CREATE VIEW v AS SELECT ab.k, ab.x, ab.y, c.z FROM ab JOIN c ON ab.k = c.k;
                CREATE VIEW w AS SELECT a.y, d.q FROM a JOIN d ON a.k = d.k;""");
        CountJoins joins = new CountJoins(ccs.compiler);
        ccs.visit(joins);
        Assert.assertEquals(1, joins.starJoins.size());
        Assert.assertEquals(3, joins.starJoins.get(0).inputs.size());
    }

    @Test
    public void joinOnAggregateValue() {
        // The join key of the aggregate side is a value of the aggregate
        var ccs = this.getCCS("""
                CREATE TABLE t(k INT, v INT);
                CREATE TABLE u(s INT, w INT);
                CREATE VIEW sums AS
                SELECT a.k, a.s, u.w FROM (SELECT k, SUM(v) AS s FROM t GROUP BY k) AS a JOIN u ON a.s = u.s;""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO t VALUES (1, 2), (1, 3), (2, 10), (NULL, 5);
                INSERT INTO u VALUES (5, 50), (10, 100), (NULL, 0);""", """
                 k   | s  | w   | weight
                --------------------------
                 1   | 5  | 50  | 1
                 2   | 10 | 100 | 1
                NULL | 5  | 50  | 1""");
        ccs.step("INSERT INTO t VALUES (2, -5);", """
                 k | s  | w   | weight
                ------------------------
                 2 | 10 | 100 | -1
                 2 | 5  | 50  | 1""");
    }

    @Test
    public void issue8437() {
        // The first join is indexed by a nullable key, the second join by a key that is not nullable
        var ccs = this.getCCS("""
                CREATE TABLE a (k BIGINT);
                CREATE TABLE b (k BIGINT);
                CREATE TABLE c (k BIGINT);
                CREATE VIEW v AS
                SELECT a.k, g.n
                FROM a
                INNER JOIN b ON a.k IS NOT DISTINCT FROM b.k
                INNER JOIN (SELECT k, COUNT(*) AS n FROM c GROUP BY k) AS g ON b.k = g.k;""");
        // Validated on Postgres
        ccs.step("""
                INSERT INTO a VALUES (1), (NULL), (2), (3);
                INSERT INTO b VALUES (1), (NULL), (2);
                INSERT INTO c VALUES (1), (1), (NULL), (NULL), (2), (4);""", """
                 k | n | weight
                ----------------
                 1 | 2 | 1
                 2 | 1 | 1""");
        ccs.step("INSERT INTO c VALUES (2);", """
                 k | n | weight
                ----------------
                 2 | 1 | -1
                 2 | 2 | 1""");
        ccs.step("INSERT INTO b VALUES (1);", """
                 k | n | weight
                ----------------
                 1 | 2 | 1""");
    }

    @Test
    public void issue8490() {
        // The rows 3 and 4 have negative weights in the difference between a and b, until b loses them
        var ccs = this.getCCS("""
                CREATE TABLE a(i INT);
                CREATE TABLE b(i INT);
                CREATE VIEW v AS SELECT DISTINCT i FROM (SELECT i FROM a EXCEPT ALL SELECT i FROM b);""");
        SetOpTests.assertNoPositive(ccs);
        // The contents of v after each step validated on Postgres
        ccs.step("""
                INSERT INTO a VALUES (1), (1), (1), (2), (3);
                INSERT INTO b VALUES (1), (3), (3), (4);""", """
                 i | weight
                ------------
                 1 | 1
                 2 | 1""");
        ccs.step("""
                INSERT INTO b VALUES (1), (1);
                REMOVE FROM b VALUES (3), (3);""", """
                 i | weight
                ------------
                 1 | -1
                 3 | 1""");
        ccs.step("""
                INSERT INTO a VALUES (2), (4);
                REMOVE FROM b VALUES (4);""", """
                 i | weight
                ------------
                 4 | 1""");
    }

    /** Outer joins with an OR over the columns of both tables */
    @Test
    public void issue8532() {
        // Validated on DuckDB, and on Postgres except the FULL join, which Postgres rejects
        var ccs = this.getCCS("""
                CREATE TABLE l (x INT, y INT);
                CREATE TABLE r (x INT, y INT);
                CREATE VIEW v AS
                SELECT 'left' AS j, l.x AS lx, l.y AS ly, r.x AS rx, r.y AS ry FROM l LEFT JOIN r ON l.x = r.x OR l.y = r.y
                UNION ALL
                SELECT 'full', l.x, l.y, r.x, r.y FROM l FULL JOIN r ON l.x = r.x OR l.y = r.y
                UNION ALL
                SELECT 'const', l.x, l.y, r.x, r.y FROM l LEFT JOIN r ON l.x = 1 OR r.x = 1;""")
                .withStringTrim();
        ccs.step("""
                INSERT INTO l VALUES (1, 10), (2, 20), (3, 30), (NULL, 40);
                INSERT INTO r VALUES (1, 10), (5, 20), (6, 60), (NULL, NULL);""", """
                 j     | lx | ly | rx | ry | weight
                ---------------------------------------
                 left  |NULL| 40 |NULL|NULL| 1
                 left  | 1  | 10 | 1  | 10 | 1
                 left  | 2  | 20 | 5  | 20 | 1
                 left  | 3  | 30 |NULL|NULL| 1
                 full  |NULL|NULL|NULL|NULL| 1
                 full  |NULL|NULL| 6  | 60 | 1
                 full  |NULL| 40 |NULL|NULL| 1
                 full  | 1  | 10 | 1  | 10 | 1
                 full  | 2  | 20 | 5  | 20 | 1
                 full  | 3  | 30 |NULL|NULL| 1
                 const |NULL| 40 | 1  | 10 | 1
                 const | 1  | 10 |NULL|NULL| 1
                 const | 1  | 10 | 1  | 10 | 1
                 const | 1  | 10 | 5  | 20 | 1
                 const | 1  | 10 | 6  | 60 | 1
                 const | 2  | 20 | 1  | 10 | 1
                 const | 3  | 30 | 1  | 10 | 1""");
        ccs.step("""
                INSERT INTO r VALUES (3, 40);
                REMOVE FROM r VALUES (1, 10);""", """
                 j     | lx | ly | rx | ry | weight
                ---------------------------------------
                 left  |NULL| 40 |NULL|NULL| -1
                 left  |NULL| 40 | 3  | 40 | 1
                 left  | 1  | 10 |NULL|NULL| 1
                 left  | 1  | 10 | 1  | 10 | -1
                 left  | 3  | 30 |NULL|NULL| -1
                 left  | 3  | 30 | 3  | 40 | 1
                 full  |NULL| 40 |NULL|NULL| -1
                 full  |NULL| 40 | 3  | 40 | 1
                 full  | 1  | 10 |NULL|NULL| 1
                 full  | 1  | 10 | 1  | 10 | -1
                 full  | 3  | 30 |NULL|NULL| -1
                 full  | 3  | 30 | 3  | 40 | 1
                 const |NULL| 40 |NULL|NULL| 1
                 const |NULL| 40 | 1  | 10 | -1
                 const | 1  | 10 | 1  | 10 | -1
                 const | 1  | 10 | 3  | 40 | 1
                 const | 2  | 20 |NULL|NULL| 1
                 const | 2  | 20 | 1  | 10 | -1
                 const | 3  | 30 |NULL|NULL| 1
                 const | 3  | 30 | 1  | 10 | -1""");
    }

    /** The operators of two views have the same Rust code but not the same IR: the types of the literals are
     * CHAR(1) and VARCHAR, BINARY(1) and VARBINARY.  The compiler merges the operators, which otherwise have
     * the same persistent id. */
    @Test
    public void issue8566() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (n INT, c VARCHAR);
                CREATE LOCAL VIEW v1 AS SELECT n, MAX(c || 'x') AS m FROM t GROUP BY n;
                CREATE LOCAL VIEW v2 AS SELECT n, MAX(c || CAST('x' AS VARCHAR)) AS m FROM t GROUP BY n;
                CREATE VIEW v AS SELECT 1 AS k, * FROM v1 UNION ALL SELECT 2, * FROM v2;""")
                .withStringTrim();
        ccs.step("INSERT INTO t VALUES (1, 'a'), (1, 'b'), (2, NULL);", """
                 k | n | m  | weight
                ---------------------
                 1 | 1 | bx | 1
                 1 | 2 |NULL| 1
                 2 | 1 | bx | 1
                 2 | 2 |NULL| 1""");
        ccs.step("REMOVE FROM t VALUES (1, 'b');", """
                 k | n | m  | weight
                ---------------------
                 1 | 1 | bx | -1
                 1 | 1 | ax | 1
                 2 | 1 | bx | -1
                 2 | 1 | ax | 1""");
        // Literals inside other expressions
        this.getCC("""
                CREATE TABLE t (n INT, c VARCHAR, b VARBINARY);
                CREATE VIEW v1 AS SELECT c || 'x' AS c FROM t UNION ALL SELECT c || CAST('x' AS VARCHAR(5)) FROM t;
                CREATE VIEW v2 AS SELECT b || x'01' AS b FROM t UNION ALL SELECT b || CAST(x'01' AS VARBINARY) FROM t;
                CREATE VIEW v3 AS SELECT MAP['x', n]['x'] AS m FROM t
                    UNION ALL SELECT MAP[CAST('x' AS VARCHAR), n]['x'] FROM t;
                CREATE VIEW v4 AS SELECT n FROM t WHERE c || 'x' > 'b'
                    UNION ALL SELECT n FROM t WHERE c || CAST('x' AS VARCHAR) > 'b';""");
        // An aggregate with a second function that contains constants
        this.getCC("""
                CREATE TABLE t (n INT, c VARCHAR, d DECIMAL(10, 2));
                CREATE VIEW v1 AS SELECT n, SUM(CASE WHEN c || 'x' = 'yx' THEN d ELSE 0 END) AS s
                    FROM t GROUP BY n;
                CREATE VIEW v2 AS SELECT n, SUM(CASE WHEN c || CAST('x' AS VARCHAR) = 'yx' THEN d ELSE 0 END) AS s
                    FROM t GROUP BY n;""");
    }
}
