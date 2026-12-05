package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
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
        // Postgres accepts these queries
        this.statementsFailingInCompilation("""
                CREATE TABLE T(id INT NOT NULL PRIMARY KEY, grp INT, v VARCHAR);
                CREATE VIEW V AS SELECT t.id,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id ORDER BY u.v) AS c
                FROM T t;""",
                "Not yet implemented: It looks like the compiler could not decorrelate this query.");
        // The ORDER BY column is not selected
        this.statementsFailingInCompilation("""
                CREATE TABLE T(id INT NOT NULL PRIMARY KEY, grp INT, v VARCHAR);
                CREATE VIEW V AS SELECT t.id,
                  ARRAY(SELECT u.v FROM T u WHERE u.grp = t.id ORDER BY u.id) AS c
                FROM T t;""",
                "Not yet implemented: It looks like the compiler could not decorrelate this query.");
    }
}
