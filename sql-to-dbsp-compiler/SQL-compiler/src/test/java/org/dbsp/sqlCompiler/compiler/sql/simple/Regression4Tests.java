package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.sql.tools.Change;
import org.dbsp.sqlCompiler.compiler.sql.tools.InputOutputChange;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.util.Linq;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class Regression4Tests extends SqlIoTest {
    /** ROLLUP and CUBE with duplicate grouping sets are rejected */
    @Test
    public void issue8537() {
        for (String group : List.of("ROLLUP (a, a)", "ROLLUP (a, t.A)", "ROLLUP (a, b, a)",
                "ROLLUP ((a, b), b)", "ROLLUP (a + 1, a + 1)", "GROUPING SETS (b, ROLLUP (a, a))"))
            this.statementsFailingInCompilation("CREATE TABLE t (a INT, b INT);\n" +
                    "CREATE VIEW v AS SELECT MAX(a), COUNT(*) FROM t GROUP BY " + group, """
                    ROLLUP with a repeated column
                    This is tracked by issue https://github.com/feldera/feldera/issues/8537
                    Use GROUPING SETS instead""");
        for (String group : List.of("CUBE (a, a)", "CUBE (b, (a, b))"))
            this.statementsFailingInCompilation("CREATE TABLE t (a INT, b INT);\n" +
                    "CREATE VIEW v AS SELECT COUNT(*) FROM t GROUP BY " + group,
                    "CUBE with a repeated column");

        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a INT, b INT, c INT);
                CREATE VIEW g AS SELECT a, COUNT(*) AS n FROM t GROUP BY GROUPING SETS ((a, a), (a), ());
                CREATE VIEW d AS SELECT a, COUNT(*) AS n FROM t GROUP BY DISTINCT ROLLUP (a, a);
                CREATE VIEW r AS SELECT a, b, c, COUNT(*) AS n FROM t GROUP BY ROLLUP ((a, b), (b, c));
                CREATE VIEW s AS SELECT a, b, COUNT(*) AS n FROM t GROUP BY ROLLUP (a, (a, b));
                CREATE VIEW q AS SELECT a, b, c, COUNT(*) AS n FROM t GROUP BY CUBE ((a, b), (b, c));""");
        ccs.stepMultiView("INSERT INTO t VALUES (1, 2, 3);", Map.of("g", """
                 a | n | weight
                ----------------
                 1 | 1 | 1
                 1 | 1 | 1
                   | 1 | 1""", "d", """
                 a | n | weight
                ----------------
                 1 | 1 | 1
                   | 1 | 1""", "r", """
                 a | b | c | n | weight
                ------------------------
                 1 | 2 | 3 | 1 | 1
                 1 | 2 |   | 1 | 1
                   |   |   | 1 | 1""", "s", """
                 a | b | n | weight
                --------------------
                 1 | 2 | 1 | 1
                 1 |   | 1 | 1
                   |   | 1 | 1""", "q", """
                 a | b | c | n | weight
                ------------------------
                 1 | 2 | 3 | 1 | 1
                 1 | 2 |   | 1 | 1
                   | 2 | 3 | 1 | 1
                   |   |   | 1 | 1"""));
    }

    /** A HAVING condition that reads no columns removes the row of an empty grouping set */
    @Test
    public void issue8456() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (s VARCHAR);
                CREATE VIEW r AS SELECT COUNT(*) AS c FROM t GROUP BY ROLLUP (s)
                HAVING PARSE_JSON('1') = PARSE_JSON('2');
                CREATE VIEW g AS SELECT * FROM (SELECT COUNT(*) AS c FROM t GROUP BY GROUPING SETS ((s), ())) AS d
                WHERE PARSE_JSON('1') = PARSE_JSON('2');
                CREATE VIEW k AS SELECT COUNT(*) AS c FROM t GROUP BY ROLLUP (s)
                HAVING PARSE_JSON('1') = PARSE_JSON('1');
                CREATE VIEW n AS SELECT COUNT(*) AS c, s FROM t GROUP BY ROLLUP (s) HAVING s IS NULL;""");
        ccs.withStringTrim().stepMultiView("INSERT INTO t VALUES ('a'), ('a'), ('b');", Map.of("r", """
                 c | weight
                ------------""", "g", """
                 c | weight
                ------------""", "k", """
                 c | weight
                ------------
                 1 | 1
                 2 | 1
                 3 | 1""", "n", """
                 c | s | weight
                ----------------
                 3 |NULL | 1"""));
    }

    /** A subquery in an ON condition cannot contain a subquery that uses the right input of the join */
    @Test
    public void issue8694() {
        String tables = """
                CREATE TABLE a (x INT);
                CREATE TABLE b (k INT, m INT);
                CREATE TABLE c (k INT, v INT);
                CREATE TABLE d (k INT, b INT);
                """;
        String subquery = "(SELECT MAX(c.v) FROM c WHERE c.k IN (SELECT d.k FROM d WHERE d.b = b.k))";
        for (String join : List.of("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"))
            this.statementsFailingInCompilation(tables +
                    "CREATE VIEW v AS SELECT a.x, b.k FROM a " + join + " b ON a.x = " + subquery,
                    """
                    Subquery in the ON condition of a JOIN that contains another subquery that uses columns of the right input of the JOIN
                    This is tracked by issue https://github.com/feldera/feldera/issues/8694
                    Compute the subquery in the right input instead""");

        // Validated on Postgres
        var ccs = this.getCCS(tables +
                // Computes the subquery in the right input
                "CREATE VIEW p AS SELECT a.x, s.k FROM a LEFT JOIN (SELECT b.k, " + subquery +
                " AS v FROM b) s ON a.x = s.v;\n" +
                // The subquery uses the left input
                "CREATE VIEW l AS SELECT a.x, b.k FROM b LEFT JOIN a ON a.x = " + subquery + ";\n" +
                // The nested subquery does not use the join
                """
                CREATE VIEW n AS SELECT a.x, b.k FROM a LEFT JOIN b
                ON EXISTS (SELECT 1 FROM c WHERE c.k = b.k + 6 AND c.k IN (SELECT d.k FROM d WHERE d.b = 1));
                -- The subquery uses both inputs
                CREATE VIEW t AS SELECT a.x, b.k FROM a JOIN b
                ON EXISTS (SELECT 1 FROM c WHERE c.v = a.x AND c.k IN (SELECT d.k FROM d WHERE d.b = b.k));""");
        ccs.stepMultiView("""
                INSERT INTO a VALUES (100), (200);
                INSERT INTO b VALUES (1, 2), (3, 4);
                INSERT INTO c VALUES (7, 100), (8, 200), (9, 300);
                INSERT INTO d VALUES (7, 1), (8, 2), (9, 3);""", Map.of("p", """
                 x | k | weight
                ----------------
                 100 | 1 | 1
                 200 |   | 1""", "l", """
                 x | k | weight
                ----------------
                 100 | 1 | 1
                     | 3 | 1""", "n", """
                 x | k | weight
                ----------------
                 100 | 1 | 1
                 200 | 1 | 1""", "t", """
                 x | k | weight
                ----------------
                 100 | 1 | 1"""));
    }

    /** A window function over a single row is not moved to the other input of a join */
    @Test
    public void issue8536() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (k INT);
                CREATE VIEW v AS SELECT k, (SELECT ROW_NUMBER() OVER ()) AS r FROM t;
                CREATE VIEW l AS SELECT k, c FROM (SELECT COUNT(*) OVER () AS c) AS o, t;
                CREATE VIEW r AS SELECT k, c FROM t, (SELECT SUM(a) OVER () + 1 AS c FROM (VALUES (5)) AS u(a)) AS o;""");
        ccs.stepMultiView("INSERT INTO t VALUES (1), (7);", Map.of("v", """
                 k | r | weight
                ----------------
                 1 | 1 | 1
                 7 | 1 | 1""", "l", """
                 k | c | weight
                ----------------
                 1 | 1 | 1
                 7 | 1 | 1""", "r", """
                 k | c | weight
                ----------------
                 1 | 6 | 1
                 7 | 6 | 1"""));
    }

    /** A LEFT JOIN uses a subquery over its left input in the ON condition */
    @Test
    public void issue8620() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE orders (id INT);
                CREATE TABLE payments (id INT);
                CREATE TABLE approved (id INT);
                CREATE VIEW a AS SELECT o.id AS o, p.id AS p FROM orders o LEFT JOIN payments p
                   ON o.id = p.id AND o.id IN (SELECT id FROM approved);
                CREATE VIEW n AS SELECT o.id AS o, p.id AS p FROM orders o LEFT JOIN payments p
                   ON o.id = p.id AND o.id NOT IN (SELECT id FROM approved);
                CREATE VIEW e AS SELECT o.id AS o, p.id AS p FROM orders o LEFT JOIN payments p
                   ON o.id = p.id AND EXISTS (SELECT 1 FROM approved a WHERE a.id = o.id);""");
        ccs.stepMultiView("""
                INSERT INTO orders VALUES (1), (3);
                INSERT INTO payments VALUES (1), (3);
                INSERT INTO approved VALUES (3), (7);""", Map.of("a", """
                 o | p | weight
                ----------------
                 1 |   | 1
                 3 | 3 | 1""", "n", """
                 o | p | weight
                ----------------
                 1 | 1 | 1
                 3 |   | 1""", "e", """
                 o | p | weight
                ----------------
                 1 |   | 1
                 3 | 3 | 1"""));
    }

    /** A constant BIGINT UNSIGNED converted to DECIMAL keeps all its digits */
    @Test
    public void issue8626() {
        // Validated on Postgres, with BIGINT UNSIGNED as NUMERIC(20, 0)
        this.getCCS("""
                CREATE VIEW v AS SELECT CAST(m AS DECIMAL(20, 0)) AS c,
                CAST(CAST('18446744073709551615' AS BIGINT UNSIGNED) AS DECIMAL(20, 0)) AS u,
                m + 0.5 AS a, m * 1.5 AS p, COALESCE(m, 1.5) AS o, m = 9007199254740992.0 AS e
                FROM (SELECT CAST('9007199254740993' AS BIGINT UNSIGNED) AS m);""").step("", """
                 c                | u                    | a                  | p                  | o                | e     | weight
                ----------------------------------------------------------------------------------------------------------------
                 9007199254740993 | 18446744073709551615 | 9007199254740993.5 | 13510798882111489.5 | 9007199254740993 | false | 1""");
    }

    /** CONCAT_WS of constants ignores a NULL argument in any position */
    @Test
    public void issue8624() {
        // Validated on MySQL
        this.getCCS("""
                CREATE VIEW v AS SELECT CONCAT_WS('-', 'a', NULL) AS a, CONCAT_WS('-', NULL, 'a', NULL, 'b', NULL) AS b,
                CONCAT_WS('-', NULL, NULL) AS c, CONCAT_WS('-', 'a', '', NULL) AS d, CONCAT_WS(NULL, 'a', 'b') AS e;""")
                .withStringTrim().step("", """
                 a | b   | c | d  | e    | weight
                ----------------------------------
                 a | a-b |   | a- |NULL  | 1""");
    }

    /** A string literal keeps the line ends of the program, also in the body of a function */
    @Test
    public void issue8652() throws IOException {
        // Validated on Postgres
        String program = """
                CREATE TABLE messages (id INT, body VARCHAR);
                CREATE FUNCTION f(x INT) RETURNS INT AS CHAR_LENGTH('a%1$sb') + x;
                CREATE VIEW v AS SELECT CHAR_LENGTH('a%1$sb') AS len, body = 'a%1$sb' AS same, f(id) AS f FROM messages;
                """;
        for (String lineEnd : List.of("\n", "\r", "\r\n")) {
            DBSPCompiler compiler = this.testCompiler();
            String sql = String.format(program.replace("\n", lineEnd), lineEnd);
            compiler.setEntireInput("program.sql", new ByteArrayInputStream(sql.getBytes(StandardCharsets.UTF_8)));
            compiler.compileInput();
            String text = "a" + lineEnd + "b";
            var input = new DBSPZSetExpression(new DBSPTupleExpression(
                    new DBSPI32Literal(0, true), new DBSPStringLiteral(text, true)));
            var output = new DBSPZSetExpression(new DBSPTupleExpression(
                    new DBSPI32Literal(text.length()), new DBSPBoolLiteral(true, true),
                    new DBSPI32Literal(text.length(), true)));
            this.getCCS(compiler, new InputOutputChange(
                    new Change("messages", input), new Change("v", output)).toStream());
        }
    }

    /** A cast to a ROW type that changes only the names of the fields keeps the new names */
    @Test
    public void issue8645() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE places (x INT, y INT);
                CREATE LOCAL VIEW renamed AS SELECT
                   CAST(ROW(x, y) AS ROW(px INT NULL, py INT NULL)) AS r,
                   CAST(ARRAY(ROW(x, y)) AS ROW(px INT NULL, py INT NULL) ARRAY) AS a,
                   CAST(ROW(ROW(x, y), x) AS ROW(q ROW(px INT NULL, py INT NULL), z INT NULL)) AS n
                FROM places;
                CREATE VIEW v AS SELECT CAST(CAST(r AS VARIANT)['px'] AS INT) AS px FROM renamed;
                CREATE VIEW j AS SELECT TO_JSON(CAST(r AS VARIANT)) AS r, TO_JSON(CAST(a AS VARIANT)) AS a,
                   TO_JSON(CAST(n AS VARIANT)) AS n FROM renamed;
                -- Two casts of the same value to different names
                CREATE VIEW two AS SELECT
                   TO_JSON(CAST(CAST(ROW(x, y) AS ROW(a INT NULL, b INT NULL)) AS VARIANT)) AS p,
                   TO_JSON(CAST(CAST(ROW(x, y) AS ROW(c INT NULL, d INT NULL)) AS VARIANT)) AS q
                FROM places;""").withStringTrim();
        ccs.stepMultiView("INSERT INTO places VALUES (1, 2);", Map.of("v", """
                 px | weight
                -------------
                  1 | 1""", "j", """
                 r               | a                 | n                           | weight
                ---------------------------------------------------------------------------
                 {"px":1,"py":2} | [{"px":1,"py":2}] | {"q":{"px":1,"py":2},"z":1} | 1""", "two", """
                 p             | q             | weight
                ----------------------------------------
                 {"a":1,"b":2} | {"c":1,"d":2} | 1"""));
    }

    /** A constant in GROUP BY or ORDER BY must be an integer */
    @Test
    public void issue8718() {
        // Validated on Postgres, which also rejects these programs
        String table = "CREATE TABLE orders (city VARCHAR, amount INT);\n";
        this.statementsFailingInCompilation(table +
                "CREATE VIEW v AS SELECT city, COUNT(*) FROM orders GROUP BY 1.5;",
                "Constant 1.5 indicating a column number in GROUP BY is not an integer");
        this.statementsFailingInCompilation(table +
                "CREATE VIEW v AS SELECT city, amount, COUNT(*) FROM orders GROUP BY 1, 2.0;",
                "Constant 2.0 indicating a column number in GROUP BY is not an integer");
        this.statementsFailingInCompilation(table +
                "CREATE VIEW v AS SELECT city, COUNT(*) FROM orders GROUP BY ROLLUP(1e0);",
                "Constant 1E0 indicating a column number in GROUP BY is not an integer");
        this.statementsFailingInCompilation(table +
                "CREATE VIEW v AS SELECT * FROM (SELECT city, amount FROM orders ORDER BY 2.7 DESC LIMIT 1) AS x;",
                "Constant 2.7 indicating a column number in ORDER BY is not an integer");
    }

    /** LEFT JOIN UNNEST accepts an array that a function with a lambda computes */
    @Test
    public void issue8708() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE box (id INT, k INT, parts INT ARRAY);
                CREATE VIEW v AS SELECT box.id, u.w
                FROM box LEFT JOIN UNNEST(TRANSFORM(box.parts, x -> x + 1)) AS u (w) ON TRUE;
                CREATE VIEW f AS SELECT box.id, u.w
                FROM box LEFT JOIN UNNEST(ARRAY_FILTER(box.parts, x -> x > 10)) AS u (w) ON TRUE;
                CREATE VIEW a AS SELECT box.id, u.w
                FROM box OUTER APPLY UNNEST(TRANSFORM(box.parts, x -> x + box.k)) AS u (w);
                CREATE VIEW o AS SELECT box.id, u.w, u.o
                FROM box LEFT JOIN UNNEST(TRANSFORM(box.parts, x -> x + 1)) WITH ORDINALITY AS u (w, o) ON TRUE;
                CREATE VIEW n AS SELECT box.id
                FROM box LEFT JOIN UNNEST(TRANSFORM(box.parts, x -> x + 1)) AS u (w) ON TRUE WHERE u.w IS NULL;
                CREATE VIEW t AS SELECT box.id, u.w, t.z
                FROM box LEFT JOIN UNNEST(TRANSFORM(box.parts, x -> x + 1)) AS u (w) ON TRUE
                LEFT JOIN UNNEST(ARRAY_FILTER(box.parts, x -> x > 10)) AS t (z) ON TRUE;""");
        ccs.stepMultiView("""
                INSERT INTO box VALUES (1, 100, ARRAY[10, 20]), (2, 200, NULL),
                                       (3, 300, ARRAY()), (4, 400, ARRAY[NULL, 5]);""", Map.of("v", """
                 id | w  | weight
                ------------------
                  1 | 11 | 1
                  1 | 21 | 1
                  2 |    | 1
                  3 |    | 1
                  4 |  6 | 1
                  4 |    | 1""", "f", """
                 id | w  | weight
                ------------------
                  1 | 20 | 1
                  2 |    | 1
                  3 |    | 1
                  4 |    | 1""", "a", """
                 id | w   | weight
                -------------------
                  1 | 110 | 1
                  1 | 120 | 1
                  2 |     | 1
                  3 |     | 1
                  4 | 405 | 1
                  4 |     | 1""", "o", """
                 id | w  | o | weight
                ----------------------
                  1 | 11 | 1 | 1
                  1 | 21 | 2 | 1
                  2 |    |   | 1
                  3 |    |   | 1
                  4 |    | 1 | 1
                  4 |  6 | 2 | 1""", "n", """
                 id | weight
                -------------
                  2 | 1
                  3 | 1
                  4 | 1""", "t", """
                 id | w  | z  | weight
                -----------------------
                  1 | 11 | 20 | 1
                  1 | 21 | 20 | 1
                  2 |    |    | 1
                  3 |    |    | 1
                  4 |  6 |    | 1
                  4 |    |    | 1"""));
    }

    /** A query with a CTE that the compiler cannot decorrelate reports that error */
    @Test
    public void issue8719() {
        String tables = """
                CREATE TABLE box (id INT, n INT, parts INT ARRAY);
                CREATE TABLE label (part INT, name VARCHAR);
                """;
        String error = "Not yet implemented: It looks like the compiler could not decorrelate this query.";
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v AS
                WITH c AS (SELECT id, parts FROM box)
                SELECT c.id, (SELECT MAX(label.name) FROM label JOIN UNNEST(c.parts) AS u (part)
                              ON label.part = u.part) AS name
                FROM c ORDER BY c.id;""", error);
        this.statementsFailingInCompilation(tables + """
                CREATE VIEW v AS
                WITH c AS (SELECT id, n, parts FROM box)
                SELECT c.n, 1 AS n, COUNT(t.w) AS k
                FROM c LEFT JOIN LATERAL (SELECT DISTINCT w FROM UNNEST(c.parts) AS u (w)) AS t ON TRUE
                GROUP BY c.id, c.n ORDER BY c.id;""", error);
    }

    /** A scalar subquery can select NULL */
    @Test
    public void issue8675() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE orders (id INT);
                CREATE TABLE settings (id INT, name VARCHAR);
                CREATE VIEW v AS SELECT id, (SELECT NULL FROM settings) AS note FROM orders;
                CREATE VIEW w AS SELECT id FROM orders WHERE (SELECT NULL FROM settings) IS NULL;
                CREATE VIEW x AS SELECT id, (SELECT NULL FROM settings s WHERE s.id = o.id) AS note FROM orders o;
                CREATE VIEW y AS SELECT id, COALESCE((SELECT NULL FROM settings), id + 1) AS note FROM orders;""");
        ccs.stepMultiView("INSERT INTO orders VALUES (1), (7);", Map.of("v", """
                 id | note | weight
                --------------------
                  1 |      | 1
                  7 |      | 1""", "w", """
                 id | weight
                -------------
                  1 | 1
                  7 | 1""", "x", """
                 id | note | weight
                --------------------
                  1 |      | 1
                  7 |      | 1""", "y", """
                 id | note | weight
                --------------------
                  1 |    2 | 1
                  7 |    8 | 1"""));
        String empty = """
                 id | note | weight
                --------------------""";
        ccs.stepMultiView("INSERT INTO settings VALUES (1, 'a');", Map.of(
                "v", empty, "w", """
                 id | weight
                -------------""", "x", empty, "y", empty));
    }

    /** A correlated subquery with a join reads the columns that the query names */
    @Test
    public void issue8692() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE orders (id INT, city INT, tier INT);
                CREATE TABLE stores (city INT);
                CREATE TABLE discounts (tier INT, percent INT);
                CREATE VIEW scalar AS SELECT city,
                (SELECT MAX(d.percent) FROM stores AS s JOIN discounts AS d ON d.tier = o.tier
                 WHERE s.city = o.city) AS percent FROM orders AS o;
                CREATE VIEW found AS SELECT city FROM orders AS o
                WHERE EXISTS (SELECT 1 FROM stores AS s WHERE s.city = o.city
                              AND o.tier IN (SELECT tier FROM discounts WHERE percent < 50));
                CREATE VIEW lat AS SELECT o.city, q.percent FROM orders AS o LEFT JOIN LATERAL
                (SELECT d.percent FROM stores AS s JOIN discounts AS d ON d.tier = o.tier
                 WHERE s.city = o.city) AS q ON TRUE;""");
        ccs.stepMultiView("""
                INSERT INTO orders VALUES (1, 7, 3), (2, 3, 7), (3, 8, 3);
                INSERT INTO stores VALUES (7), (3);
                INSERT INTO discounts VALUES (3, 10), (7, 90);""", Map.of("scalar", """
                 city | percent | weight
                -------------------------
                    7 |      10 | 1
                    3 |      90 | 1
                    8 |         | 1""", "found", """
                 city | weight
                ---------------
                    7 | 1""", "lat", """
                 city | percent | weight
                -------------------------
                    7 |      10 | 1
                    3 |      90 | 1
                    8 |         | 1"""));
    }

    /** A window function in QUALIFY reads the rows that a LATERAL join produces */
    @Test
    public void issue8695() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE teams (id INT, city VARCHAR);
                CREATE TABLE players (team INT, name VARCHAR);
                CREATE VIEW first_name AS SELECT t.city, m.name FROM teams AS t
                CROSS JOIN LATERAL (SELECT name FROM players AS p WHERE p.team = t.id) AS m
                QUALIFY ROW_NUMBER() OVER (ORDER BY m.name) = 1;
                CREATE VIEW first_team AS SELECT t.city FROM teams AS t
                CROSS JOIN LATERAL (SELECT name FROM players AS p WHERE p.team = t.id) AS m
                QUALIFY ROW_NUMBER() OVER (ORDER BY t.id) = 1;
                CREATE VIEW two AS SELECT t.city FROM teams AS t
                LEFT JOIN LATERAL (SELECT name FROM players AS p WHERE p.team = t.id) AS m ON TRUE
                QUALIFY COUNT(*) OVER (PARTITION BY t.id) = 2;
                CREATE VIEW many AS SELECT t.city, COUNT(*) OVER (PARTITION BY t.id) > 1 AS many FROM teams AS t
                CROSS JOIN LATERAL (SELECT name FROM players AS p WHERE p.team = t.id) AS m;""").withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO teams VALUES (1, 'Oslo'), (2, 'Rome');
                INSERT INTO players VALUES (1, 'Ann'), (1, 'Joe'), (2, 'Kim');""", Map.of("first_name", """
                 city | name | weight
                ----------------------
                 Oslo | Ann  | 1""", "first_team", """
                 city | weight
                ---------------
                 Oslo | 1""", "two", """
                 city | weight
                ---------------
                 Oslo | 2""", "many", """
                 city | many  | weight
                -----------------------
                 Oslo | true  | 2
                 Rome | false | 1"""));
    }

    /** The EXISTS and the outer query read the same table */
    @Test
    public void issue8738() {
        // Validated on Postgres
        String known = "(SELECT * FROM guest WHERE EXISTS (SELECT 1 FROM member WHERE member.points > guest.points))";
        var ccs = this.getCCS("""
                CREATE TABLE member (id INT, name VARCHAR, points INT);
                CREATE TABLE guest (id INT, points INT, room INT);
                CREATE VIEW joined AS SELECT member.name, g.room FROM member JOIN $known AS g ON g.id = member.id;
                CREATE VIEW leftjoined AS SELECT member.name, g.room FROM member LEFT JOIN $known AS g ON g.id = member.id;
                CREATE VIEW isin AS SELECT name FROM member WHERE id IN (SELECT id FROM $known AS g);
                CREATE VIEW cte AS WITH known AS $known SELECT member.name, k.room, l.points FROM member
                    JOIN known k ON k.id = member.id JOIN known l ON l.id = k.id;
                """.replace("$known", known)).withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO member VALUES (1, 'Ann', 9), (2, 'Bo', 1), (3, 'Cy', 2);
                INSERT INTO guest VALUES (1, 3, 100), (2, 1, 200), (3, 9, 300);""", Map.of("joined", """
                 name | room | weight
                ----------------------
                 Ann  | 100  | 1
                 Bo   | 200  | 1""", "leftjoined", """
                 name | room | weight
                ----------------------
                 Ann  | 100  | 1
                 Bo   | 200  | 1
                 Cy   |      | 1""", "isin", """
                 name | weight
                ---------------
                 Ann  | 1
                 Bo   | 1""", "cte", """
                 name | room | points | weight
                -------------------------------
                 Ann  | 100  | 3      | 1
                 Bo   | 200  | 1      | 1"""));
    }

    /** The pattern '_' matches a line feed in a constant string */
    @Test
    public void issue8698() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT);
                CREATE VIEW v AS SELECT U&'a\\000Ab' LIKE 'a_b' AS a, U&'a\\000Ab' LIKE 'a%b' AS b,
                U&'a\\000Ab' NOT LIKE 'a_b' AS c, 'abc' LIKE 'a!_c' ESCAPE '!' AS d,
                U&'a\\000D\\000Ab' LIKE 'a_b' AS e;
                CREATE VIEW w AS SELECT id FROM t WHERE U&'a\\000Ab' LIKE 'a_b';""");
        ccs.stepMultiView("INSERT INTO t VALUES (1), (2);", Map.of("v", """
                 a    | b    | c     | d     | e     | weight
                ---------------------------------------------
                 true | true | false | false | false | 1""", "w", """
                 id | weight
                -------------
                  1 | 1
                  2 | 1"""));
    }

    /** The common type of a BIGINT UNSIGNED and a DECIMAL holds all the values of BIGINT UNSIGNED */
    @Test
    public void issue8700() {
        // Validated on Postgres, with u as NUMERIC(20, 0)
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, u BIGINT UNSIGNED, d DECIMAL(5, 1), e DECIMAL(38, 30));
                CREATE VIEW compare AS SELECT id, u > 0.5 AS gt, u = d AS eq, u IN (0.5, 7) AS isin FROM t;
                CREATE VIEW scale AS SELECT id, u = e AS eq, u < e AS lt FROM t WHERE id <> 1;
                CREATE VIEW common AS SELECT id, COALESCE(u, 0.5) AS ud, COALESCE(d, u) AS du,
                CASE WHEN id = 1 THEN u ELSE d END AS c FROM t;
                CREATE VIEW all_rows AS SELECT u FROM t UNION ALL SELECT 0.5 FROM t WHERE id = 1;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (1, 18446744073709551615, 1.5, NULL),
                (2, 7, NULL, 7.000000000000000000000000000001), (3, NULL, 2.5, NULL);""", Map.of("compare", """
                 id | gt | eq | isin | weight
                -------------------------------
                  1 | true | false | false | 1
                  2 | true |       | true  | 1
                  3 |      |       |       | 1""", "scale", """
                 id | eq    | lt   | weight
                ----------------------------
                  2 | false | true | 1
                  3 |       |      | 1""", "common", """
                 id | ud                     | du  | c                      | weight
                ---------------------------------------------------------------------
                  1 | 18446744073709551615.0 | 1.5 | 18446744073709551615.0 | 1
                  2 | 7.0                    | 7.0 |                        | 1
                  3 | 0.5                    | 2.5 | 2.5                    | 1""", "all_rows", """
                 u                      | weight
                ---------------------------------
                 18446744073709551615.0 | 1
                 7.0                    | 1
                                        | 1
                 0.5                    | 1"""));
    }

    /** The type coercion of a set operation casts a NULL literal to a ROW or MAP type */
    @Test
    public void issue8458SetOpNullRow() {
        // Validated on Postgres; "m" validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT, i1 INT);
                CREATE VIEW i AS SELECT ROW(i0, i1) AS r FROM t0 INTERSECT SELECT NULL FROM t0;
                CREATE VIEW e AS SELECT ROW(i0, i1) AS r FROM t0 EXCEPT SELECT NULL FROM t0;
                CREATE VIEW n AS SELECT NULL AS r FROM t0 EXCEPT SELECT ROW(i0, i1) FROM t0;
                CREATE VIEW c AS SELECT CASE WHEN i0 IS NOT NULL THEN ROW(i0, i1) END AS r FROM t0
                INTERSECT SELECT NULL FROM t0;
                CREATE VIEW m AS SELECT CASE WHEN i0 IS NOT NULL THEN MAP[i0, i1] END AS r FROM t0
                INTERSECT SELECT NULL FROM t0;
                CREATE VIEW u AS SELECT ROW(i0, i1) AS r FROM t0 UNION SELECT NULL FROM t0;""").withStringTrim();
        ccs.stepMultiView("INSERT INTO t0 VALUES (1, 2), (NULL, NULL), (1, 2);", Map.of(
                "i", """
                 r | weight
                ------------""",
                "e", """
                 r              | weight
                -------------------------
                 { 1, 2 }       | 1
                 { NULL, NULL } | 1""",
                "n", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "c", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "m", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "u", """
                 r              | weight
                -------------------------
                 { 1, 2 }       | 1
                 { NULL, NULL } | 1
                 NULL           | 1"""));
    }

    /** The remainder of DECIMAL values is exact, also when the quotient has many digits */
    @Test
    public void issue8574() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a DECIMAL(38, 0), b DECIMAL(10, 2), c DECIMAL(3, 0), d DECIMAL(5, 2), e DECIMAL(5, 3));
                CREATE VIEW v AS SELECT MOD(a, b) AS ab, c % 2.5 AS c0, c % 0.7 AS c1, d % e AS de, MOD(d, 0.03) AS d0
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1, 0.33, 3, 0.15, 0.125), (-1, 0.33, 765, 100, 0.125), (1, -0.33, -3, -0.15, 0.125);", """
                 ab    | c0   | c1   | de     | d0    | weight
                -----------------------------------------------
                  0.01 |  0.5 |  0.2 |  0.025 |  0.00 | 1
                 -0.01 |  0.0 |  0.6 |  0.000 |  0.01 | 1
                  0.01 | -0.5 | -0.2 | -0.025 |  0.00 | 1""");
    }

    /** MOD and % of floating point values do not convert the operands to DECIMAL */
    @Test
    public void issue8574FloatingPoint() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t (d DOUBLE, e DOUBLE, r REAL, s REAL, i INT);
                CREATE VIEW v AS SELECT
                CAST(d % e AS VARCHAR) AS de, CAST(MOD(d, e) AS VARCHAR) AS mde, CAST(r % s AS VARCHAR) AS rs,
                CAST(d % i AS VARCHAR) AS di, CAST(i % d AS VARCHAR) AS id, CAST(d % 2.5 AS VARCHAR) AS dc,
                CAST(1e0 % 1e-1 AS VARCHAR) AS c, 1.0 % 0.1 AS x
                FROM t;""").withStringTrim();
        ccs.step("""
                INSERT INTO t VALUES
                (5.5, 2, 7.5, 2, 4), (-5.5, 2, -7.5, 2, -4), (1e20, 3, 0.5, 0, 7), (1, 1e-20, NULL, 2, 3),
                (1, 0, 6, 0.25, NULL);""", """
                 de                    | mde                   | rs   | di   | id   | dc   | c                   | x | weight
                -------------------------------------------------------------------------------------------------------------
                 1.5                   | 1.5                   | 1.5  | 1.5  | 4.0  | 0.5  | 0.09999999999999995 | 0 | 1
                 -1.5                  | -1.5                  | -1.5 | -1.5 | -4.0 | -0.5 | 0.09999999999999995 | 0 | 1
                 1.0                   | 1.0                   | NaN  | 2.0  | 7.0  | 0.0  | 0.09999999999999995 | 0 | 1
                 6.728545790431356e-21 | 6.728545790431356e-21 |NULL  | 1.0  | 0.0  | 1.0  | 0.09999999999999995 | 0 | 1
                 NaN                   | NaN                   | 0.0  |NULL  |NULL  | 1.0  | 0.09999999999999995 | 0 | 1""");
    }

    /** A floating point modulus by zero is NaN, so there is no warning about a division by zero */
    @Test
    public void issue8574NoWarning() {
        var ccs = this.getCCS("""
                CREATE TABLE t (d DOUBLE);
                CREATE VIEW v AS SELECT d % 0e0 AS r FROM t;""");
        Assert.assertEquals(0, ccs.compiler.messages.warningCount());
    }

    /** A zero with a large exponent is a valid DECIMAL */
    @Test
    public void issue8577() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a VARCHAR);
                CREATE VIEW v AS SELECT a, CAST(a AS DECIMAL(10, 2)) AS c, SAFE_CAST(a AS DECIMAL(12, 2)) AS s,
                CAST(a AS DECIMAL(38, 38)) AS w
                FROM t;""").withStringTrim();
        ccs.step("INSERT INTO t VALUES ('0e1'), ('0e36'), ('0e37'), ('-0e39'), ('0.0e100'), ('0e-39');", """
                 a       | c | s | w | weight
                ------------------------------
                 0e1     | 0 | 0 | 0 | 1
                 0e36    | 0 | 0 | 0 | 1
                 0e37    | 0 | 0 | 0 | 1
                 -0e39   | 0 | 0 | 0 | 1
                 0.0e100 | 0 | 0 | 0 | 1
                 0e-39   | 0 | 0 | 0 | 1""");
    }

    /** OVERLAY replaces the rest of the value when FROM + FOR is larger than an INT */
    @Test
    public void issue8579() {
        // Validated on HSQLDB; Postgres reports an overflow for the last two rows
        var ccs = this.getCCS("""
                CREATE TABLE t (s VARCHAR, b VARBINARY, n INT);
                CREATE VIEW v AS SELECT n, OVERLAY(s PLACING 'XX' FROM 2 FOR n) AS s, OVERLAY(b PLACING x'FFEE' FROM 2 FOR n) AS b
                FROM t;""").withStringTrim();
        ccs.step("""
                INSERT INTO t VALUES
                ('hello', x'0102030405', 3), ('hello', x'0102030405', 2147483645),
                ('hello', x'0102030405', 2147483646), ('hello', x'0102030405', 2147483647);""", """
                 n          | s    | b        | weight
                ---------------------------------------
                 3          | hXXo | 01ffee05 | 1
                 2147483645 | hXX  | 01ffee   | 1
                 2147483646 | hXX  | 01ffee   | 1
                 2147483647 | hXX  | 01ffee   | 1""");
    }

    /** A LIKE pattern with many '%' does not overflow the stack */
    @Test
    public void issue8555() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t (n INT);
                CREATE VIEW v AS SELECT n,
                REPEAT('a', n) LIKE REPEAT('%a', n) AS l, REPEAT('a', n) LIKE REPEAT('%a', n) || 'a' AS f,
                REPEAT('A', n) ILIKE REPEAT('%a', n) AS i, REPEAT('%', n) LIKE REPEAT('%#%', n) ESCAPE '#' AS e
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (3), (100000);", """
                 n      | l    | f     | i    | e    | weight
                ----------------------------------------------
                 3      | true | false | true | true | 1
                 100000 | true | false | true | true | 1""");
    }

    /** Bugs of the regex crates: negated Unicode properties, and wrong positions of a match */
    @Test
    public void issue8576() {
        // Validated on DuckDB, which writes \P{L} for \p{gc!=Letter}
        var ccs = this.getCCS("""
                CREATE TABLE t (a VARCHAR);
                CREATE VIEW v AS SELECT a, a RLIKE '\\p{gc!=Letter}' AS l, a RLIKE '\\p{sc!=Greek}' AS g,
                REGEXP_REPLACE(a, '\\p{gc!=Letter}', '.') AS r,
                REGEXP_REPLACE(a, '.abb|b', 'X') AS x, REGEXP_REPLACE(a, 'ab*b|ab*c', 'X') AS y
                FROM t;""").withStringTrim();
        ccs.step("INSERT INTO t VALUES ('!!'), ('αβγ'), ('a1β'), ('zabb'), ('abbc');", """
                 a    | l     | g     | r    | x    | y   | weight
                ---------------------------------------------------
                 !!   | true  | true  | ..   | !!   | !!  | 1
                 αβγ  | false | false | αβγ  | αβγ  | αβγ | 1
                 a1β  | true  | true  | a.β  | a1β  | a1β | 1
                 zabb | false | true  | zabb | X    | zX  | 1
                 abbc | false | true  | abbc | aXXc | Xc  | 1""");
    }

    /** TIMESTAMP_TRUNC to QUARTER of a nullable value */
    @Test
    public void issue8581Quarter() {
        // Validated on Postgres, using DATE_TRUNC in time zone UTC
        var ccs = this.getCCS("""
                CREATE TABLE t (a TIMESTAMP, z TIMESTAMP WITH TIME ZONE);
                CREATE VIEW v AS SELECT TIMESTAMP_TRUNC(a, QUARTER) AS a, TIMESTAMP_TRUNC(z, QUARTER) AS z FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                ('2024-05-17 10:20:30.5', TIMESTAMP WITH TIME ZONE '2024-05-17 10:20:30.5 UTC'),
                ('2024-12-31 12:00:00', TIMESTAMP WITH TIME ZONE '2024-06-30 23:00:00 America/New_York'),
                (NULL, NULL);""", """
                 a                   | z                       | weight
                -------------------------------------------------------
                 2024-04-01 00:00:00 | 2024-04-01 00:00:00 UTC | 1
                 2024-10-01 00:00:00 | 2024-07-01 00:00:00 UTC | 1
                NULL                 |NULL                     | 1""");
    }

    /** MIN, EVERY, and ARG_MIN over a window ignore the NULL values in the frame */
    @Test
    public void issue8575() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t (g INT, n INT NOT NULL, x INT, y INT, b BOOLEAN);
                CREATE VIEW v AS SELECT g, mi, ma, ev, am, mf, mr FROM (
                   SELECT g, n,
                   MIN(x) OVER (PARTITION BY g ORDER BY n) AS mi,
                   MAX(x) OVER (PARTITION BY g ORDER BY n) AS ma,
                   EVERY(b) OVER (PARTITION BY g ORDER BY n) AS ev,
                   ARG_MIN(x, y) OVER (PARTITION BY g ORDER BY n) AS am,
                   MIN(x) FILTER (WHERE n > 1) OVER (PARTITION BY g ORDER BY n) AS mf,
                   MIN(x) OVER (PARTITION BY g ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mr
                   FROM t
                ) WHERE n = 3;""");
        ccs.step("""
                INSERT INTO t VALUES
                (1, 1, NULL, NULL, NULL), (1, 2, 4, 5, TRUE), (1, 3, 5, 4, TRUE),
                (2, 1, 1, NULL, TRUE), (2, 2, 2, 5, NULL), (2, 3, 3, 4, FALSE),
                (3, 1, 7, 3, TRUE), (3, 2, NULL, NULL, NULL), (3, 3, 8, 4, TRUE),
                (4, 1, NULL, NULL, NULL), (4, 2, NULL, NULL, NULL), (4, 3, NULL, NULL, NULL);""", """
                 g | mi | ma | ev    | am | mf | mr | weight
                ---------------------------------------------
                 1 | 4  | 5  | true  | 5  | 4  | 4  | 1
                 2 | 1  | 3  | false | 3  | 2  | 2  | 1
                 3 | 7  | 8  | true  | 7  | 8  | 8  | 1
                 4 |    |    |       |    |    |    | 1""");
    }

    /** CONCAT_WS ignores a NULL argument in any position */
    @Test
    public void issue8558() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (n INT, s VARCHAR, a VARCHAR, b VARCHAR, c VARCHAR);
                CREATE VIEW v AS SELECT n, CONCAT_WS(',', a, b, c) AS abc, CONCAT_WS(s, a, b, c) AS sabc,
                CONCAT_WS(',', a, 'x') AS ax, CONCAT_WS(',', a) AS a, CONCAT_WS(',', 5, a) AS i FROM t;""").withStringTrim();
        ccs.step("""
                INSERT INTO t VALUES
                (1, ',', 'a', 'b', 'c'), (2, ',', NULL, 'b', 'c'), (3, ',', NULL, NULL, 'c'), (4, ',', 'a', NULL, 'c'),
                (5, ',', NULL, NULL, NULL), (6, NULL, 'a', 'b', 'c'), (7, '', NULL, '', 'c');""", """
                 n | abc   | sabc  | ax  | a | i   | weight
                --------------------------------------------
                 1 | a,b,c | a,b,c | a,x | a | 5,a | 1
                 2 | b,c   | b,c   | x   |   | 5   | 1
                 3 | c     | c     | x   |   | 5   | 1
                 4 | a,c   | a,c   | a,x | a | 5,a | 1
                 5 |       |       | x   |   | 5   | 1
                 6 | a,b,c |NULL   | a,x | a | 5,a | 1
                 7 | ,c    | c     | x   |   | 5   | 1""");
    }

    /** DIV_NULL of DECIMAL values that cannot be NULL */
    @Test
    public void issue8581DivNull() {
        // Validated on Postgres, using a / NULLIF(b, 0)
        var ccs = this.getCCS("""
                CREATE TABLE t (a DECIMAL(5, 2) NOT NULL, b DECIMAL(5, 2) NOT NULL, i INT NOT NULL, n DECIMAL(5, 2));
                CREATE VIEW v AS SELECT a, b, DIV_NULL(a, b) AS ab, DIV_NULL(a, i) AS ai, DIV_NULL(i, b) AS ib,
                DIV_NULL(n, b) AS nb, DIV_NULL(1.5, 0.0) AS c FROM t;""");
        ccs.step("INSERT INTO t VALUES (1.5, 0.5, 2, 3), (1, 0, 0, 1), (-7.5, 2.5, 5, NULL), (1, 8, -4, 0);", """
                 a    | b   | ab    | ai    | ib   | nb | c | weight
                -----------------------------------------------------
                  1.5 | 0.5 | 3     | 0.75  | 4    | 6  |   | 1
                  1   | 0   |       |       |      |    |   | 1
                 -7.5 | 2.5 | -3    | -1.5  | 2    |    |   | 1
                  1   | 8   | 0.125 | -0.25 | -0.5 | 0  |   | 1""");
    }

    /** FORMAT_TIMESTAMP of a TIMESTAMP WITH TIME ZONE */
    @Test
    public void issue8581FormatTimestamp() {
        // Validated on DuckDB in time zone UTC; DuckDB writes %z as +00
        var ccs = this.getCCS("""
                CREATE TABLE t (z TIMESTAMP WITH TIME ZONE, n TIMESTAMP WITH TIME ZONE NOT NULL, f VARCHAR);
                CREATE VIEW v AS SELECT FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S %z', z) AS z,
                FORMAT_TIMESTAMP('%Y-%m-%d %Z', n) AS n, FORMAT_TIMESTAMP(f, n) AS f FROM t;""").withStringTrim();
        ccs.step("""
                INSERT INTO t VALUES
                (TIMESTAMP WITH TIME ZONE '2024-06-30 23:00:00 America/New_York',
                 TIMESTAMP WITH TIME ZONE '2024-06-30 23:00:00 America/New_York', '%d.%m.%Y'),
                (NULL, TIMESTAMP WITH TIME ZONE '2024-05-17 10:20:30 UTC', NULL);""", """
                 z                         | n              | f          | weight
                ------------------------------------------------------------------
                 2024-07-01 03:00:00 +0000 | 2024-07-01 UTC | 01.07.2024 | 1
                NULL                       | 2024-05-17 UTC |NULL        | 1""");
    }

    /** SAFE_CAST and CAST of the same text */
    @Test
    public void issue8581Guard() {
        // Validated on DuckDB, using TRY_CAST
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, a VARCHAR);
                CREATE VIEW v AS SELECT id,
                CASE WHEN SAFE_CAST(a AS INT) IS NULL THEN -1 ELSE CAST(a AS INT) END AS i,
                CASE WHEN SAFE_CAST(a AS DATE) IS NULL THEN DATE '2000-01-01' ELSE CAST(a AS DATE) END AS d,
                CASE WHEN SAFE_CAST(a AS TIME) IS NULL THEN TIME '00:00:00' ELSE CAST(a AS TIME) END AS t,
                CASE WHEN SAFE_CAST(a AS TIMESTAMP) IS NULL THEN TIMESTAMP '2000-01-01 00:00:00'
                ELSE CAST(a AS TIMESTAMP) END AS s FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES (1, '12'), (2, 'x'), (3, NULL), (4, '2024-05-06'), (5, '10:20:30');""", """
                 id | i  | d          | t        | s                   | weight
                ---------------------------------------------------------------
                  1 | 12 | 2000-01-01 | 00:00:00 | 2000-01-01 00:00:00 | 1
                  2 | -1 | 2000-01-01 | 00:00:00 | 2000-01-01 00:00:00 | 1
                  3 | -1 | 2000-01-01 | 00:00:00 | 2000-01-01 00:00:00 | 1
                  4 | -1 | 2024-05-06 | 00:00:00 | 2024-05-06 00:00:00 | 1
                  5 | -1 | 2000-01-01 | 10:20:30 | 2000-01-01 00:00:00 | 1""");
    }

    /** SAFE_CAST of a CAST or of a DECIMAL expression */
    @Test
    public void issue8588() {
        // Validated on DuckDB, using TRY_CAST
        var ccs = this.getCCS("""
                CREATE TABLE t (x INT, d DECIMAL(12, 0));
                CREATE VIEW v AS SELECT x, SAFE_CAST(CAST(x AS BIGINT) AS TINYINT) AS b,
                SAFE_CAST(CAST(x AS VARCHAR) AS TINYINT) AS c, SAFE_CAST(d + 1 AS INT) AS p, SAFE_CAST(ABS(d) AS INT) AS a,
                SAFE_CAST(IF(FALSE, 'a', 'ab') AS INT) AS i,
                CASE WHEN SAFE_CAST(CAST(x AS BIGINT) AS TINYINT) IS NULL THEN 'large' ELSE 'small' END AS s,
                CAST(CAST(x AS BIGINT) AS VARCHAR) AS u
                FROM t WHERE SAFE_CAST(CAST(x AS BIGINT) AS SMALLINT) IS NOT NULL;""").withStringTrim();
        ccs.step("INSERT INTO t VALUES (3, 5), (300, 3000000000), (-129, -7), (40000, 1), (NULL, 2), (-128, NULL);", """
                 x    | b    | c    | p  | a | i | s     | u    | weight
                ---------------------------------------------------------
                    3 |    3 |    3 |  6 | 5 |   | small | 3    | 1
                  300 |      |      |    |   |   | large | 300  | 1
                 -129 |      |      | -6 | 7 |   | large | -129 | 1
                 -128 | -128 | -128 |    |   |   | small | -128 | 1""");
    }

    /** An expression with a NULL literal that is used twice; NULLIF uses its first argument twice */
    @Test
    public void issue8562() {
        // p validated on Postgres; c follows our documentation, because DuckDB returns NULL
        var ccs = this.getCCS("""
                CREATE VIEW v AS SELECT
                    NULLIF(ARRAY_POSITION(ARRAY[1], NULL), 0) AS p,
                    NULLIF(ARRAY_CONTAINS(ARRAY[1], NULL), TRUE) AS c;""");
        ccs.step("", """
                 p | c     | weight
                --------------------
                   | false | 1""");
    }

    /** UNNEST of an array or a map that names a column but is constant */
    @Test
    public void issue8606() {
        // Validated on Postgres, except the MAP, which Postgres does not have
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, arr INT ARRAY, m MAP<VARCHAR, INT>);
                CREATE VIEW v AS
                SELECT 'coalesce' AS k, id, e, 0 AS o FROM t, UNNEST(COALESCE(ARRAY[1, 2], t.arr)) AS u(e)
                UNION ALL
                SELECT 'ordinality', id, e, o FROM t, UNNEST(COALESCE(ARRAY[1, 2], t.arr)) WITH ORDINALITY AS u(e, o)
                UNION ALL
                SELECT 'case', id, e, 0 FROM t, UNNEST(CASE WHEN TRUE THEN ARRAY[3, 4] ELSE t.arr END) AS u(e)
                UNION ALL
                SELECT 'map', id, e, 0 FROM t, UNNEST(COALESCE(MAP['a', 5], t.m)) AS u(name, e);""")
                .withStringTrim();
        ccs.step("INSERT INTO t VALUES (1, ARRAY[9], NULL), (2, NULL, NULL);", """
                 k          | id | e | o | weight
                ----------------------------------
                 coalesce   |  1 | 1 | 0 | 1
                 coalesce   |  1 | 2 | 0 | 1
                 coalesce   |  2 | 1 | 0 | 1
                 coalesce   |  2 | 2 | 0 | 1
                 ordinality |  1 | 1 | 1 | 1
                 ordinality |  1 | 2 | 2 | 1
                 ordinality |  2 | 1 | 1 | 1
                 ordinality |  2 | 2 | 2 | 1
                 case       |  1 | 3 | 0 | 1
                 case       |  1 | 4 | 0 | 1
                 case       |  2 | 3 | 0 | 1
                 case       |  2 | 4 | 0 | 1
                 map        |  1 | 5 | 0 | 1
                 map        |  2 | 5 | 0 | 1""");
    }

    /** SIGN of a DECIMAL type that cannot hold 1 */
    @Test
    public void issue8578() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a DECIMAL(4, 4), b DECIMAL(38, 38) NOT NULL, c DECIMAL(10, 2), i INT, d DOUBLE);
                CREATE VIEW v AS SELECT SIGN(a) AS a, SIGN(b) AS b, SIGN(c) AS c, SIGN(i) AS i, SIGN(d) AS d, SIGN(-0.5) AS e
                FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES (0.5, -0.1, 99999999.99, -3, -1.5), (0, 0, 0, 0, 0), (-0.0001, 0.1, -12.34, 7, 2.5),
                (NULL, 0.1, NULL, NULL, NULL);""", """
                 a  | b  | c  | i  | d  | e  | weight
                --------------------------------------
                  1 | -1 |  1 | -1 | -1 | -1 | 1
                  0 |  0 |  0 |  0 |  0 | -1 | 1
                 -1 |  1 | -1 |  1 |  1 | -1 | 1
                    |  1 |    |    |    | -1 | 1""");
    }

    /** The result of ROUND and BROUND can have one more digit than the argument */
    @Test
    public void issue8556() {
        // Validated on Postgres; BROUND validated on DuckDB, using ROUND_EVEN
        var ccs = this.getCCS("""
                CREATE TABLE t (d DECIMAL(4, 1), n INT, f DECIMAL(4, 4), w DECIMAL(38, 1));
                CREATE VIEW v AS SELECT ROUND(d) AS r, ROUND(d, 0) AS r0, ROUND(d, -1) AS r1, ROUND(d, -3) AS r3,
                ROUND(d, -4) AS r4, ROUND(d, n) AS rn, BROUND(d, 0) AS b, ROUND(f) AS f, ROUND(f, 2) AS f2, ROUND(w) AS w
                FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                (999.9, 0, 0.9999, 9999999999999999999999999999999999999.9),
                (-999.9, -2, -0.9999, -9999999999999999999999999999999999999.5),
                (2.5, 1, 0.5, 2.5), (-2.4, 5, -0.4999, 0.4), (NULL, 0, NULL, NULL);""", """
                 r     | r0    | r1    | r3    | r4 | rn    | b     | f  | f2   | w | weight
                -----------------------------------------------------------------------------
                  1000 |  1000 |  1000 |  1000 | 0  |  1000 |  1000 |  1 |  1   |  10000000000000000000000000000000000000 | 1
                 -1000 | -1000 | -1000 | -1000 | 0  | -1000 | -1000 | -1 | -1   | -10000000000000000000000000000000000000 | 1
                     3 |     3 |     0 |     0 | 0  |   2.5 |     2 |  1 |  0.5 | 3 | 1
                    -2 |    -2 |     0 |     0 | 0  |  -2.4 |    -2 |  0 | -0.5 | 0 | 1
                       |       |       |       |    |       |       |    |      |   | 1""");
    }

    /** ROUND and TRUNC of an integer with a negative number of digits */
    @Test
    public void issue8559() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (i INT, n INT, u BIGINT UNSIGNED);
                CREATE VIEW v AS SELECT ROUND(i, -1) AS r1, ROUND(i, n) AS rn, ROUND(i, 2) AS r2, ROUND(i, NULL) AS rnull,
                TRUNC(i, -2) AS t2, TRUNCATE(i, n) AS tn, TRUNC(u, -1) AS u1
                FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES (125, -1, 18446744073709551615), (-125, -2, 9), (1250, -3, 10), (99, -2, 0),
                (-7, 0, 4), (7, 3, 4), (2147483644, -10, 4), (5, NULL, 4), (NULL, -1, NULL);""", """
                 r1         | rn   | r2         | rnull | t2         | tn   | u1                   | weight
                -------------------------------------------------------------------------------------------
                        130 |  130 |        125 |       |        100 |  120 | 18446744073709551610 | 1
                       -130 | -100 |       -125 |       |       -100 | -100 |                    0 | 1
                       1250 | 1000 |       1250 |       |       1200 | 1000 |                   10 | 1
                        100 |  100 |         99 |       |          0 |    0 |                    0 | 1
                        -10 |   -7 |         -7 |       |          0 |   -7 |                    0 | 1
                         10 |    7 |          7 |       |          0 |    7 |                    0 | 1
                 2147483640 |    0 | 2147483644 |       | 2147483600 |    0 |                    0 | 1
                         10 |      |          5 |       |          0 |      |                    0 | 1
                            |      |            |       |            |      |                      | 1""");
        // The rounded value 2147483650 is not an INTEGER; DuckDB fails too
        this.runtimeConstantFail("SELECT ROUND(2147483647, -1)",
                "Error converting DECIMAL(38,0) 2147483650 to INTEGER");
    }

    /** TRUNC of an integer has the type of its argument, like TRUNCATE; the type was DOUBLE */
    @Test
    public void truncInteger() {
        // Validated on DuckDB, where // divides integers
        var ccs = this.getCCS("""
                CREATE TABLE t (i INT, b BIGINT);
                CREATE VIEW v AS SELECT CAST(TRUNC(i, 1) / 2 AS VARCHAR) AS h, CAST(TRUNC(b) AS VARCHAR) AS b,
                CAST(TRUNC(b, -1) AS VARCHAR) AS b1
                FROM t;""").withStringTrim();
        ccs.step("INSERT INTO t VALUES (125, 9007199254740993), (NULL, NULL);", """
                 h  | b                | b1               | weight
                ------------------------------------------------
                 62 | 9007199254740993 | 9007199254740990 | 1
                NULL|NULL              |NULL              | 1""");
    }

    /** DATEDIFF ignores the time of a TIMESTAMP, so it cannot compute the HOUR difference */
    @Test
    public void issue8557() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t (a TIMESTAMP, b TIMESTAMP, c DATE, d DATE);
                CREATE VIEW v AS SELECT DATEDIFF(HOUR, CAST(a AS DATE), CAST(b AS DATE)) AS h,
                DATEDIFF(HOUR, c, d) AS hd, DATEDIFF(DAY, a, b) AS d FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                ('2024-01-31 23:00:00', '2024-02-01 01:00:00', '2024-01-31', '2024-02-02');""", """
                 h  | hd | d | weight
                ----------------------
                 24 | 48 | 1 | 1""");
        String table = "CREATE TABLE t (a TIMESTAMP, d DATE, z TIMESTAMP WITH TIME ZONE);\n";
        for (String arguments: Linq.list("a, a", "a, d", "d, a", "z, d",
                "TIMESTAMP '2024-01-31 10:00:00', TIMESTAMP '2024-01-31 15:00:00'"))
            this.statementsFailingInCompilation(
                    table + "CREATE VIEW v AS SELECT DATEDIFF(HOUR, " + arguments + ") FROM t;",
                    "Supported form(s): DATEDIFF(<unit>, <DATE>, <DATE>)\n" +
                    "TIMESTAMPDIFF(<unit>, <TIMESTAMP>, <TIMESTAMP>)");
    }

    /** BROUND needs exact values: REAL and DOUBLE cannot represent most ties */
    @Test
    public void issue8560() {
        // Validated on DuckDB, using ROUND_EVEN
        var ccs = this.getCCS("""
                CREATE TABLE t (d DOUBLE, r REAL, i INT, u INT UNSIGNED);
                CREATE VIEW v AS SELECT BROUND(CAST(d AS DECIMAL(10, 4)), 1) AS d, BROUND(CAST(r AS DECIMAL(10, 4)), 1) AS r,
                BROUND(i, -1) AS i, BROUND(u, -1) AS u, BROUND(NULL, 1) AS n FROM t;""");
        ccs.step("INSERT INTO t VALUES (45.55, 11.25, 25, 35), (0.5, -11.25, -35, 45);", """
                 d    | r     | i   | u  | n | weight
                -------------------------------------
                 45.6 |  11.2 |  20 | 40 |   | 1
                  0.5 | -11.2 | -40 | 40 |   | 1""");
        for (String argument: Linq.list("d", "r", "45.55e0", "i + d"))
            this.statementsFailingInCompilation(
                    "CREATE TABLE t (d DOUBLE, r REAL, i INT);\n" +
                    "CREATE VIEW v AS SELECT BROUND(" + argument + ", 1) FROM t;",
                    "Supported form(s): DECIMAL, INTEGER");
    }

    /** Operations of an integer with many digits and a DECIMAL with a fraction */
    @Test
    public void issue8587() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (s SMALLINT, n INT, b BIGINT, u BIGINT UNSIGNED, d DECIMAL(6, 5), e DECIMAL(38, 20),
                g DECIMAL(38, 35));
                CREATE VIEW v AS SELECT s / 1.0825 AS sd, n / 3.00000 AS nd, DIV_NULL(n, 3.00000) AS nn, n % 2.5 AS nm,
                d / n AS dn, d % n AS dm, b % 2.5 AS bm, u % 2.5 AS um, b / e AS be, n / g AS ng, NULLIF(n, 1.5) AS nf,
                NULLIF(u, 1.5) AS uf, ARRAY_CONTAINS(ARRAY[n], 2147483647.0) AS c
                FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                (10, 1000000, 3000000000000000000, 18446744073709551615, 1.5, 0.5, 0.5),
                (32767, 2147483647, 9223372036854775807, 15000000000000000000, 9.99999, 2, 0.7),
                (-32768, -2147483648, -9223372036854775808, 0, -9.99999, 2.5, -99.7);""", """
                 sd            | nd                 | nn                 | nm   | dn                 | dm       | bm   | um | be                          | ng                | nf          | uf                   | c     | weight
                ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
                 9.237875      | 333333.3333333     | 333333.3333333     | 0.0  | 0.0000015000000000 | 1.50000  | 0.0  | 0  | 6000000000000000000.000000  | 2000000.000000    | 1000000     | 18446744073709551615 | false | 1
                 30269.745958  | 715827882.3333333  | 715827882.3333333  | 2.0  | 0.0000000046566082 | 9.99999  | 2.0  | 0  | 4611686018427387903.500000  | 3067833781.428571 | 2147483647  | 15000000000000000000 | true  | 1
                 -30270.669745 | -715827882.6666666 | -715827882.6666666 | -0.5 | 0.0000000046566082 | -9.99999 | -0.5 | 0  | -3689348814741910323.200000 | 21539454.844533   | -2147483648 | 0                    | false | 1""");
    }

    /** The compiler and the runtime compute the same quotient of two DECIMAL values.
     * {@link #issue8587} divides the values of columns. */
    @Test
    public void constantDecimalDivision() {
        // Validated on Postgres
        this.qst("""
                SELECT CAST(-2147483648 AS INT) / 3.00000, CAST(-9223372036854775808 AS BIGINT) / CAST(2.5 AS DECIMAL(38, 20)),
                9.99999 / 2147483647, (1.0 / 3 + 1) / 7, 1.5 / CAST(NULL AS DECIMAL(3, 1));
                 a                  | b                           | c                  | d        | e
                -------------------------------------------------------------------------------------
                 -715827882.6666666 | -3689348814741910323.200000 | 0.0000000046566082 | 0.190476 |
                (1 row)""");
    }

    /** DIV_NULL of a signed and an unsigned integer with the same width */
    @Test
    public void issue8590() {
        // Validated on DuckDB, using //
        var ccs = this.getCCS("""
                CREATE TABLE t (a TINYINT, ua TINYINT UNSIGNED, b SMALLINT, ub SMALLINT UNSIGNED,
                c INT, uc INT UNSIGNED NOT NULL, d BIGINT NOT NULL, ud BIGINT UNSIGNED NOT NULL);
                CREATE VIEW v AS SELECT DIV_NULL(a, ua) AS a, DIV_NULL(b, ub) AS b, DIV_NULL(c, uc) AS c,
                DIV_NULL(d, ud) AS d, DIV_NULL(uc, c) AS cr, DIV_NULL(d, uc) AS w FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                (127, 2, 32767, 1, 2147483647, 2, 9223372036854775807, 1),
                (100, 255, 100, 65535, 100, 4294967295, 100, 18446744073709551615),
                (1, 0, 1, 0, 1, 0, 1, 0),
                (NULL, 1, 1, NULL, NULL, 1, 0, 1);""", """
                 a  | b     | c          | d                   | cr       | w                   | weight
                ----------------------------------------------------------------------------------------
                 63 | 32767 | 1073741823 | 9223372036854775807 | 0        | 4611686018427387903 | 1
                 0  | 0     | 0          | 0                   | 42949672 | 0                   | 1
                    |       |            |                     | 0        |                     | 1
                    |       |            | 0                   |          | 0                   | 1""");
    }

    /** The cast of a DECIMAL to DOUBLE gives the closest DOUBLE, for columns and for constants */
    @Test
    public void decimalToDouble() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (d DECIMAL(38, 18));
                CREATE VIEW v AS SELECT CAST(CAST(d AS DOUBLE) AS VARCHAR) AS d,
                CAST(d AS DOUBLE) = CAST(CAST(123456789.12 AS DECIMAL(38, 18)) AS DOUBLE) AS same FROM t;""")
                .withStringTrim();
        ccs.step("INSERT INTO t VALUES (123456789.12), (-0.545), (12345678901.234567891), (NULL);", """
                 d                  | same  | weight
                -------------------------------------
                 123456789.12       | true  | 1
                 -0.545             | false | 1
                 12345678901.234568 | false | 1
                NULL                |       | 1""");
    }

    /** DATE_ADD and DATE_SUB accept any interval expression */
    @Test
    public void issue8592() {
        // Validated on Postgres, using CAST(d + interval AS DATE)
        var ccs = this.getCCS("""
                CREATE TABLE t (d DATE, n INT);
                CREATE VIEW v AS SELECT d, DATE_ADD(d, INTERVAL '5' DAY) AS quoted,
                DATE_SUB(d, INTERVAL '5' DAY) AS sub, DATE_ADD(d, INTERVAL 5 DAY) AS five,
                DATE_ADD(d, INTERVAL n DAY) AS col, DATE_SUB(d, INTERVAL n MONTH) AS month,
                DATE_ADD(d, INTERVAL '1-2' YEAR TO MONTH) AS ym, DATE_ADD(d, -INTERVAL '2' WEEK) AS neg,
                DATE_ADD(d, INTERVAL '1' DAY * n) AS mul, DATE_ADD(d, INTERVAL 50 HOUR) AS hour FROM t;""");
        ccs.step("INSERT INTO t VALUES ('2024-02-27', 3), ('2023-12-31', -1), ('2024-01-31', NULL), (NULL, 1);", """
                 d          | quoted     | sub        | five       | col        | month      | ym         | neg        | mul        | hour       | weight
                -----------------------------------------------------------------------------------------------------------------------------------
                 2024-02-27 | 2024-03-03 | 2024-02-22 | 2024-03-03 | 2024-03-01 | 2023-11-27 | 2025-04-27 | 2024-02-13 | 2024-03-01 | 2024-02-29 | 1
                 2023-12-31 | 2024-01-05 | 2023-12-26 | 2024-01-05 | 2023-12-30 | 2024-01-31 | 2025-02-28 | 2023-12-17 | 2023-12-30 | 2024-01-02 | 1
                 2024-01-31 | 2024-02-05 | 2024-01-26 | 2024-02-05 |            |            | 2025-03-31 | 2024-01-17 |            | 2024-02-02 | 1
                            |            |            |            |            |            |            |            |            |            | 1""");
    }

    /** CONCAT with one argument */
    @Test
    public void issue8594() {
        // Validated on Postgres, except the CHAR column: Feldera keeps the trailing spaces
        var ccs = this.getCCS("""
                CREATE TABLE t (a VARCHAR, b VARCHAR(3) NOT NULL, c CHAR(3));
                CREATE VIEW v AS SELECT CONCAT(a) AS a, CONCAT(b) AS b, CONCAT(c) || '.' AS c,
                CONCAT(c, '') || '.' AS c2, CONCAT('x') AS x FROM t;""");
        ccs.step("INSERT INTO t VALUES ('hello', 'abc', 'a'), (NULL, '', NULL);", """
                 a     | b   | c    | c2   | x | weight
                ----------------------------------------
                 hello| abc| a  .| a  .| x| 1
                NULL   | |NULL  |NULL  | x| 1""");
    }

    /** Operations that need the date of a TIME value */
    @Test
    public void issue8595Time() {
        for (String function : List.of("YEAR", "QUARTER", "MONTH", "WEEK", "DAYOFYEAR", "DAYOFMONTH", "DAYOFWEEK"))
            this.statementsFailingInCompilation("""
                    CREATE TABLE t (a TIME);
                    CREATE VIEW v AS SELECT %s(a) FROM t;""".formatted(function),
                    "'%s' cannot be applied to a TIME value".formatted(function));
        for (String unit : List.of("MONTH", "QUARTER", "YEAR"))
            this.statementsFailingInCompilation("""
                    CREATE TABLE t (a TIME, b TIME NOT NULL);
                    CREATE VIEW v AS SELECT TIMESTAMPDIFF(%s, a, b) FROM t;""".formatted(unit),
                    "The difference between two TIME values cannot be expressed in " + unit);
        this.statementsFailingInCompilation("""
                CREATE TABLE t (a TIME, b TIME);
                CREATE VIEW v AS SELECT CAST((b - a) MONTH AS VARCHAR) FROM t;""",
                "The difference between two TIME values cannot be expressed in MONTH");
    }

    /** The slide and the size of a HOP window must be positive */
    @Test
    public void issue8595Hop() {
        String minute = "INTERVAL '1' MINUTE";
        for (String interval : List.of("INTERVAL '0' MINUTE", "INTERVAL '-2' MINUTE", "CAST(NULL AS INTERVAL MINUTE)"))
            for (String arguments : List.of(interval + ", " + minute, minute + ", " + interval))
                this.statementsFailingInCompilation("""
                        CREATE TABLE t (ts TIMESTAMP);
                        CREATE VIEW v AS SELECT window_start FROM TABLE(
                          HOP(TABLE t, DESCRIPTOR(ts), %s));""".formatted(arguments),
                        "Hopping window interval must be positive");
    }

    /** Date and time functions of a NULL literal */
    @Test
    public void datePartOfNull() {
        // A strict function of NULL is NULL
        this.getCCS("""
                CREATE VIEW v AS SELECT YEAR(NULL) AS y, QUARTER(NULL) AS q, MONTH(NULL) AS m,
                DAYOFMONTH(NULL) AS dm, DAYOFWEEK(NULL) AS dw, HOUR(NULL) AS h, MINUTE(NULL) AS mi,
                SECOND(NULL) AS s, TIME_TRUNC(NULL, HOUR) AS t;""")
                .step("", """
                 y | q | m | dm | dw | h | mi | s | t | weight
                -----------------------------------------------
                   |   |   |    |    |   |    |   |   | 1""");
    }

    /** CONVERT_TIMEZONE of a TIMESTAMP WITH TIME ZONE and of a DATE */
    @Test
    public void issue8596ConvertTimezone() {
        // Validated on Postgres, using z AT TIME ZONE 'Europe/Berlin'
        var ccs = this.getCCS("""
                CREATE TABLE t (z TIMESTAMP WITH TIME ZONE, n TIMESTAMP WITH TIME ZONE NOT NULL, d DATE);
                CREATE VIEW v AS SELECT CONVERT_TIMEZONE('UTC', 'Europe/Berlin', z) AS z,
                CONVERT_TIMEZONE('UTC', 'Europe/Berlin', n) AS n,
                CONVERT_TIMEZONE('UTC', 'Europe/Berlin', d) AS d FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                (TIMESTAMP WITH TIME ZONE '2024-06-30 23:00:00 America/New_York',
                 TIMESTAMP WITH TIME ZONE '2024-01-15 10:20:30 UTC', DATE '2024-07-01'),
                (NULL, TIMESTAMP WITH TIME ZONE '2024-05-17 10:20:30 UTC', NULL);""", """
                 z                   | n                   | d                   | weight
                --------------------------------------------------------------------------
                 2024-07-01 05:00:00 | 2024-01-15 11:20:30 | 2024-07-01 02:00:00 | 1
                                     | 2024-05-17 12:20:30 |                     | 1""");
        this.statementsFailingInCompilation("""
                CREATE TABLE t (a TIME);
                CREATE VIEW v AS SELECT CONVERT_TIMEZONE('UTC', 'Europe/Berlin', a) FROM t;""",
                "Cannot apply 'convert_timezone'");
    }

    /** TUMBLE and HOP over a TIMESTAMP WITH TIME ZONE column */
    @Test
    public void issue8596Windows() {
        for (String nullable : List.of("", " NOT NULL")) {
            // Validated in time zone UTC: TUMBLE on DuckDB using time_bucket, HOP on Postgres
            // using generate_series
            var ccs = this.getCCS("""
                    CREATE TABLE t ("Z" TIMESTAMP, z TIMESTAMP WITH TIME ZONE %s);
                    CREATE VIEW v AS
                    SELECT 'tumble' AS w, CAST(window_start AS VARCHAR) AS s, CAST(window_end AS VARCHAR) AS e
                    FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(z), INTERVAL '1' HOUR))
                    UNION ALL SELECT 'offset', CAST(window_start AS VARCHAR), CAST(window_end AS VARCHAR)
                    FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(z), INTERVAL '1' HOUR, INTERVAL '25' MINUTE))
                    UNION ALL SELECT 'hop', CAST(window_start AS VARCHAR), CAST(window_end AS VARCHAR)
                    FROM TABLE(HOP(data => TABLE t, timecol => DESCRIPTOR(z), slide => INTERVAL '1' HOUR,
                                   size => INTERVAL '2' HOUR));""".formatted(nullable)).withStringTrim();
            ccs.step("""
                    INSERT INTO t VALUES (NULL, TIMESTAMP WITH TIME ZONE '2024-06-30 23:10:00 America/New_York');""", """
                     w      | s                          | e                          | weight
                    ---------------------------------------------------------------------------
                     tumble | 2024-07-01 03:00:00 +00:00 | 2024-07-01 04:00:00 +00:00 | 1
                     offset | 2024-07-01 02:25:00 +00:00 | 2024-07-01 03:25:00 +00:00 | 1
                     hop    | 2024-07-01 02:00:00 +00:00 | 2024-07-01 04:00:00 +00:00 | 1
                     hop    | 2024-07-01 03:00:00 +00:00 | 2024-07-01 05:00:00 +00:00 | 1""");
        }
    }

    /** The DESCRIPTOR of the time column of a window function must have one column */
    @Test
    public void timeDescriptorColumns() {
        for (String columns : List.of("", "z, z", "z, y")) {
            for (String window : List.of(
                    "TUMBLE(TABLE t, DESCRIPTOR(%s), INTERVAL '1' HOUR)",
                    "TUMBLE(data => TABLE t, size => INTERVAL '1' HOUR, timecol => DESCRIPTOR(%s))",
                    "HOP(TABLE t, DESCRIPTOR(%s), INTERVAL '1' HOUR, INTERVAL '2' HOUR)",
                    "SESSION(TABLE t, DESCRIPTOR(%s), DESCRIPTOR(k), INTERVAL '1' HOUR)")) {
                String function = window.substring(0, window.indexOf('('));
                this.statementsFailingInCompilation("""
                        CREATE TABLE t (k INT, z TIMESTAMP, y TIMESTAMP);
                        CREATE VIEW v AS SELECT * FROM TABLE(""" + window.formatted(columns) + ");",
                        "The time DESCRIPTOR of '" + function + "' must have exactly one column");
            }
        }
        // The key of a session can have several columns
        this.getCC("""
                CREATE TABLE t (k INT, j INT, z TIMESTAMP);
                CREATE VIEW v AS SELECT * FROM TABLE(
                SESSION(TABLE t, DESCRIPTOR(z), DESCRIPTOR(k, j), INTERVAL '1' HOUR));""");
    }

    /** The modulus of a DECIMAL without a fraction and an integer is an integer */
    @Test
    public void issue8603() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (d DECIMAL(10, 0), w DECIMAL(38, 0) NOT NULL, e DECIMAL(10, 2), y TINYINT, n INT,
                b BIGINT, u INT UNSIGNED);
                CREATE VIEW v AS SELECT d % 5 AS c, d % n AS n, MOD(d, 5) AS m, d % y AS y, d % b AS b, d % u AS u,
                w % 1000000007 AS w, MOD(FLOOR(e), 5) AS f, n % d AS nd FROM t;""");
        ccs.step("""
                INSERT INTO t VALUES
                (17, 12345678901234567890123456789012345678, 17.89, 5, -5, 5, 5),
                (-17, 3, -17.89, 5, 5, -5, NULL),
                (9999999999, 0, 99999999.99, 127, 2147483647, 9223372036854775807, 4294967295),
                (NULL, 1, NULL, 1, 1, 1, 1), (3, 1, 1, NULL, NULL, NULL, NULL);""", """
                  c |          n |  m |  y |          b |          u |        w |  f |         nd | weight
                -------------------------------------------------------------------------------------------
                  2 |          2 |  2 |  2 |          2 |          2 | 74141290 |  2 |         -5 | 1
                 -2 |         -2 | -2 | -2 |         -2 |            |        3 | -3 |          5 | 1
                  4 | 1410065411 |  4 | 60 | 9999999999 | 1410065409 |        0 |  4 | 2147483647 | 1
                    |            |    |    |            |            |        1 |    |            | 1
                  3 |            |  3 |    |            |            |        1 |  1 |            | 1""");
    }

    /** SAFE_CAST inside the argument of a SAFE_CAST */
    @Test
    public void issue8549() {
        // Validated on DuckDB, using TRY_CAST
        var ccs = this.getCCS("""
                CREATE TABLE t (x INT, s VARCHAR);
                CREATE VIEW v AS SELECT x, s, SAFE_CAST(SAFE_CAST(x AS BIGINT) AS TINYINT) AS b,
                SAFE_CAST(SAFE_CAST(x AS VARCHAR) AS TINYINT) AS c,
                SAFE_CAST(SAFE_CAST(SAFE_CAST(s AS BIGINT) AS INT) AS TINYINT) AS d,
                SAFE_CAST(ABS(SAFE_CAST(s AS INT)) AS TINYINT) AS e,
                SAFE_CAST((SELECT MAX(SAFE_CAST(s AS INT)) FROM t) AS SMALLINT) AS m FROM t;""").withStringTrim();
        ccs.step("INSERT INTO t VALUES (5, '-7'), (300, '300'), (-128, 'abc'), (NULL, '3000000000'), (1, NULL);", """
                 x    | s          | b    | c    | d  | e | m   | weight
                ---------------------------------------------------------
                 5    | -7         | 5    | 5    | -7 | 7 | 300 | 1
                 300  | 300        |      |      |    |   | 300 | 1
                 -128 | abc        | -128 | -128 |    |   | 300 | 1
                      | 3000000000 |      |      |    |   | 300 | 1
                 1    |NULL        | 1    | 1    |    |   | 300 | 1""");
    }

    /** SAFE_CAST of a NOT NULL MAP; n and m have the same values, and only m can be NULL */
    @Test
    public void issue8591() {
        // Validated on DuckDB, using TRY_CAST, except that a value which does not convert
        // makes only that value NULL in DuckDB, and the whole MAP in Feldera
        var ccs = this.getCCS("""
                CREATE TABLE t (id INT, n MAP<VARCHAR, VARCHAR> NOT NULL, m MAP<VARCHAR, VARCHAR>);
                CREATE VIEW v AS SELECT id,
                SAFE_CAST(n AS MAP<VARCHAR, INT>) AS nv,
                SAFE_CAST(m AS MAP<VARCHAR, INT>) AS mv,
                SAFE_CAST(n AS MAP<INT, VARCHAR>) AS nk,
                SAFE_CAST(m AS MAP<INT, VARCHAR>) AS mk,
                SAFE_CAST(ARRAY[n] AS MAP<VARCHAR, INT> ARRAY)[1] AS a,
                SAFE_CAST(MAP['q', n] AS MAP<VARCHAR, MAP<VARCHAR, INT>>)['q'] AS q,
                SAFE_CAST(MAP['x', '1'] AS MAP<VARCHAR, INT>) AS l,
                SAFE_CAST(MAP['x', 'y'] AS MAP<VARCHAR, INT>) AS e
                FROM t;""").withStringTrim();
        ccs.step("""
                INSERT INTO t VALUES
                (1, MAP['1', '5', '2', '-7'], MAP['1', '5', '2', '-7']),
                (2, MAP['x', '5'], MAP['x', '5']),
                (3, MAP['1', 'z', '2', '6'], MAP['1', 'z', '2', '6']),
                (4, MAP['1', CAST(NULL AS VARCHAR)], MAP['1', CAST(NULL AS VARCHAR)]),
                (5, MAP['1', '5'], NULL);""", """
                 id | nv             | mv             | nk             | mk             | a              | q              | l       | e    | weight
                -----------------------------------------------------------------------------------------------------------------------------------
                 1  | { 1: 5, 2: -7} | { 1: 5, 2: -7} | { 1: 5, 2: -7} | { 1: 5, 2: -7} | { 1: 5, 2: -7} | { 1: 5, 2: -7} | { x: 1} |NULL  | 1
                 2  | { x: 5}        | { x: 5}        |NULL            |NULL            | { x: 5}        | { x: 5}        | { x: 1} |NULL  | 1
                 3  |NULL            |NULL            | { 1: z, 2: 6}  | { 1: z, 2: 6}  |NULL            |NULL            | { x: 1} |NULL  | 1
                 4  | { 1:NULL}      | { 1:NULL}      | { 1:NULL}      | { 1:NULL}      | { 1:NULL}      | { 1:NULL}      | { x: 1} |NULL  | 1
                 5  | { 1: 5}        |NULL            | { 1: 5}        |NULL            | { 1: 5}        | { 1: 5}        | { x: 1} |NULL  | 1""");
    }

    /** Read a field of a VARIANT column converted to a ROW or a user-defined type */
    @Test
    public void issue8593() {
        // Validated on DuckDB, using TRY_CAST from JSON to STRUCT
        var ccs = this.getCCS("""
                CREATE TYPE s AS (i INT, j INT);
                CREATE TYPE o AS (k VARCHAR, x s);
                CREATE TABLE t (id INT, v VARIANT, w VARIANT NOT NULL);
                CREATE LOCAL VIEW l AS SELECT id, CAST(v AS s) AS c FROM t;
                CREATE VIEW one AS SELECT id, CAST(v AS s).j AS j FROM t;
                CREATE VIEW many AS SELECT id, CAST(v AS ROW(i INT, j INT)).i AS i, CAST(v AS s).j AS j,
                SAFE_CAST(v AS s).i AS si, CAST(w AS o).x.j AS xj FROM t;
                CREATE VIEW filtered AS SELECT id, l.c.i AS i FROM l WHERE l.c.j > 2;
                CREATE VIEW grouped AS SELECT CAST(v AS s).i AS i, SUM(CAST(v AS s).j) AS j
                FROM t GROUP BY CAST(v AS s).i;
                CREATE VIEW joined AS SELECT a.id, CAST(b.v AS s).j AS j
                FROM t a JOIN t b ON CAST(a.v AS s).i = CAST(b.v AS s).i;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES
                (1, PARSE_JSON('{"i": 1, "j": 2}'), PARSE_JSON('{"k": "a", "x": {"i": 1, "j": 8}}')),
                (2, PARSE_JSON('{"i": 1, "j": 5}'), PARSE_JSON('{"k": "a", "x": {"i": 1}}')),
                (3, PARSE_JSON('{"j": 7}'), PARSE_JSON('{"k": "a"}')),
                (4, PARSE_JSON('{"i": 4, "j": null}'), PARSE_JSON('{"x": {"j": 9}}')),
                (5, NULL, PARSE_JSON('3')),
                (6, PARSE_JSON('[1, 2]'), PARSE_JSON('{"x": 3}'));""", Map.of("one", """
                 id | j | weight
                -----------------
                  1 | 2 | 1
                  2 | 5 | 1
                  3 | 7 | 1
                  4 |   | 1
                  5 |   | 1
                  6 |   | 1""", "many", """
                 id | i | j | si | xj | weight
                -------------------------------
                  1 | 1 | 2 |  1 |  8 | 1
                  2 | 1 | 5 |  1 |    | 1
                  3 |   | 7 |    |    | 1
                  4 | 4 |   |  4 |  9 | 1
                  5 |   |   |    |    | 1
                  6 |   |   |    |    | 1""", "filtered", """
                 id | i | weight
                -----------------
                  2 | 1 | 1
                  3 |   | 1""", "grouped", """
                  i | j | weight
                -----------------
                  1 | 7 | 1
                  4 |   | 1
                    | 7 | 1""", "joined", """
                 id | j | weight
                -----------------
                  1 | 2 | 1
                  1 | 5 | 1
                  2 | 2 | 1
                  2 | 5 | 1
                  4 |   | 1"""));
    }

    /** Read a field of a VARIANT inside a ROW, where a cast converts the VARIANT to a ROW */
    @Test
    public void issue8593Nested() {
        // Validated on DuckDB, using TRY_CAST from JSON to STRUCT
        var ccs = this.getCCS("""
                CREATE TYPE s AS (i INT, j INT);
                CREATE TYPE a AS (p VARIANT, q INT);
                CREATE TYPE b AS (p s, q INT);
                CREATE TABLE t (id INT, r a, n a NOT NULL, d ROW(x a, y INT));
                CREATE VIEW one AS SELECT CAST(t.r AS b).p.i AS i FROM t;
                CREATE VIEW many AS SELECT id, CAST(t.r AS ROW(p ROW(i INT, j INT), q INT)).p.j AS j, CAST(t.r AS b).q AS q,
                CAST(t.n AS b).p.j AS n, CAST(t.d AS ROW(x b, y INT)).x.p.i AS d,
                CAST(CAST(t.d AS ROW(x VARIANT, y INT)) AS ROW(x ROW(q INT, z INT, p s), y INT)).x.p.j AS dd FROM t;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES
                (1, a(PARSE_JSON('{"i": 1, "j": 2}'), 3), a(PARSE_JSON('{"i": 4, "j": 5}'), 6),
                    ROW(a(PARSE_JSON('{"i": 7, "j": 8}'), 9), 10)),
                (2, a(PARSE_JSON('{"i": null, "j": 11}'), NULL), a(NULL, 12), ROW(a(NULL, 13), 14)),
                (3, NULL, a(PARSE_JSON('{"i": 15, "j": null}'), 16), NULL);""", Map.of("one", """
                 i | weight
                ------------
                 1 | 1
                   | 2""", "many", """
                 id | j  | q | n | d | dd | weight
                -----------------------------------
                  1 |  2 | 3 | 5 | 7 |  8 | 1
                  2 | 11 |   |   |   |    | 1
                  3 |    |   |   |   |    | 1"""));
    }

    /** Read a field of a ROW built by the query */
    @Test
    public void issue8567() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TYPE s AS (a INT, b INT);
                CREATE TABLE t (id INT, i INT, j INT NOT NULL, k VARCHAR);
                CREATE LOCAL VIEW l AS SELECT id, CAST(ROW(i, j) AS ROW(a INT, b INT)) AS r FROM t;
                CREATE VIEW one AS SELECT ROW(i, j)[1] AS a FROM t;
                CREATE VIEW many AS SELECT id, l.r.b AS b FROM l;
                CREATE VIEW udt AS SELECT id, CAST(ROW(k, i) AS s).b AS b,
                CAST(ROW(ROW(i, j), k) AS ROW(p ROW(a INT, b INT), q VARCHAR)).p.b AS n FROM t;
                CREATE VIEW filtered AS SELECT id FROM t WHERE ROW(i, j)[2] > 5;
                CREATE VIEW joined AS SELECT x.id, ROW(x.j, y.k)[2] AS k
                FROM t x JOIN t y ON ROW(x.i, x.k)[1] = ROW(y.j, y.k)[1];""");
        ccs.stepMultiView("INSERT INTO t VALUES (1, 6, 2, '3'), (2, NULL, 6, '4'), (3, 2, 7, NULL);", Map.of("one", """
                 a | weight
                ------------
                 6 | 1
                   | 1
                 2 | 1""", "many", """
                 id | b | weight
                -----------------
                  1 | 2 | 1
                  2 | 6 | 1
                  3 | 7 | 1""", "udt", """
                 id | b | n | weight
                ---------------------
                  1 | 6 | 2 | 1
                  2 |   | 6 | 1
                  3 | 2 | 7 | 1""", "filtered", """
                 id | weight
                -------------
                  2 | 1
                  3 | 1""", "joined", """
                 id | k | weight
                -----------------
                  1 | 4| 1
                  3 | 3| 1"""));
    }

    /** Aggregates over REAL values accumulate DOUBLE values */
    @Test
    public void issue8653() {
        // Validated on Postgres, with a cast of the argument of SUM to DOUBLE
        this.getCCS("""
                CREATE TABLE t (r REAL, q REAL);
                CREATE VIEW v AS SELECT AVG(r) AS a, SUM(q) AS s FROM t;""")
                .step("INSERT INTO t VALUES (2e38, 100.11), (2e38, 46.98), (2e38, -600.11);", """
                 a    | s       | weight
                -------------------------
                 2e38 | -453.02 | 1""");
    }

    /** The partial results of aggregates over DECIMAL values have the largest precision */
    @Test
    public void issue8653Decimal() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a DECIMAL(4, 2), b DECIMAL(5, 4));
                CREATE TABLE s (c DECIMAL(4, 4), d DECIMAL(38, 38));
                CREATE LOCAL VIEW many AS SELECT a, b FROM t, UNNEST(SEQUENCE(1, 20000)) AS u(n);
                CREATE VIEW sums AS SELECT AVG(a) AS a, AVG(b) AS b, VAR_POP(a) AS v FROM many;
                CREATE VIEW scales AS SELECT AVG(c) AS c, AVG(d) AS d FROM s;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (99.99, 1.5);
                INSERT INTO s VALUES (0.6, 0.25), (0.6, 0.25);""", Map.of("sums", """
                 a     | b   | v | weight
                --------------------------
                 99.99 | 1.5 | 0 | 1""", "scales", """
                 c   | d    | weight
                ---------------------
                 0.6 | 0.25 | 1"""));
    }

    /** Inside the outer CASE the inner CASE is a constant, so each operation becomes a cast of d */
    @Test
    public void issue8744() {
        // Validated on Postgres
        this.getCCS("""
                CREATE TABLE t(id INT, b BOOLEAN, d DECIMAL(10, 2));
                CREATE VIEW v AS SELECT id,
                CASE WHEN (CASE WHEN b THEN 0.00 END + 1) IS NOT NULL THEN CASE WHEN b THEN 0.00 END + d END AS p,
                CASE WHEN (CASE WHEN b THEN 0.00 END + 1) IS NOT NULL THEN d - CASE WHEN b THEN 0.00 END END AS m,
                CASE WHEN (CASE WHEN b THEN 1.0 END + 1) IS NOT NULL THEN CASE WHEN b THEN 1.0 END * d END AS t,
                CASE WHEN (CASE WHEN b THEN 1.0 END + 1) IS NOT NULL THEN d / CASE WHEN b THEN 1.0 END END AS q
                FROM t;""").step("""
                INSERT INTO t VALUES (1, true, 1.25), (2, false, 2.5), (3, NULL, 3.5), (4, true, NULL);""", """
                 id | p    | m    | t    | q    | weight
                -----------------------------------------
                 1  | 1.25 | 1.25 | 1.25 | 1.25 | 1
                 2  |      |      |      |      | 1
                 3  |      |      |      |      | 1
                 4  |      |      |      |      | 1""");
    }

    /** The columns that UNNEST creates can be read without quotes */
    @Test
    public void issue8742() {
        // Array validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE basket (id INT, fruits VARCHAR ARRAY, prices MAP<VARCHAR, INT>);
                CREATE VIEW a AS SELECT id, fruit, ORDINALITY FROM basket, UNNEST(fruits) WITH ORDINALITY AS fruit;
                CREATE VIEW j AS SELECT basket.id, u.ordinality FROM basket
                    LEFT JOIN UNNEST(basket.fruits) WITH ORDINALITY AS u ON TRUE;
                CREATE VIEW m AS SELECT id, u.key, value FROM basket, UNNEST(prices) AS u WHERE u.value > 1;
                CREATE VIEW f AS SELECT "KEY", ordinality
                    FROM UNNEST(ARRAY[CAST(ROW(5) AS ROW("KEY" INT))]) WITH ORDINALITY;
                -- Without the column names there are two columns 'ordinality'
                CREATE VIEW r AS SELECT u.*
                    FROM UNNEST(ARRAY[CAST(ROW(5, 6) AS ROW(ordinality INT, z INT))]) WITH ORDINALITY AS u(a, b, c);
                """).withStringTrim();
        ccs.stepMultiView("""
                INSERT INTO basket VALUES (1, ARRAY['fig', 'kiwi'], MAP['fig', 1, 'kiwi', 2]);
                INSERT INTO basket VALUES (2, NULL, NULL);""", Map.of("a", """
                 id | fruit | ordinality | weight
                ----------------------------------
                 1  | fig   | 1          | 1
                 1  | kiwi  | 2          | 1""", "j", """
                 id | ordinality | weight
                --------------------------
                 1  | 1          | 1
                 1  | 2          | 1
                 2  |            | 1""", "m", """
                 id | key  | value | weight
                ----------------------------
                 1  | kiwi | 2     | 1""", "f", """
                 KEY | ordinality | weight
                ---------------------------
                 5   | 1          | 1""", "r", """
                 a | b | c | weight
                --------------------
                 5 | 6 | 1 | 1"""));
    }

    /** The sum computed by a window AVG can be too large for the type of the result */
    @Test
    public void issue8632() {
        // Validated on Postgres
        this.getCCS("""
                CREATE TABLE t (i TINYINT, d DECIMAL(4, 2), e DECIMAL(20, 7), r REAL);
                CREATE VIEW v AS SELECT i, AVG(i) OVER () AS ai, AVG(d) OVER () AS ad,
                AVG(e) OVER () AS ae, AVG(r) OVER () AS ar FROM t;""")
                .step("INSERT INTO t VALUES (100, 99.5, 0.0000003, 2e38), (102, 99, 0.0000005, 2e38);", """
                 i   | ai  | ad    | ae        | ar   | weight
                -----------------------------------------------
                 100 | 101 | 99.25 | 0.0000004 | 2e38 | 1
                 102 | 101 | 99.25 | 0.0000004 | 2e38 | 1""");
    }

    /** HAVING can repeat a comparison of the GROUP BY that needs an implicit cast */
    @Test
    public void issue8712() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE parcel (pieces BIGINT, weight DECIMAL(5, 2));
                CREATE VIEW large AS SELECT pieces > 9 AS b, COUNT(*) AS parcels
                FROM parcel GROUP BY pieces > 9 HAVING pieces > 9;
                CREATE VIEW small AS SELECT pieces > 9 AS b, COUNT(*) AS parcels
                FROM parcel GROUP BY pieces > 9 HAVING NOT (pieces > 9);
                CREATE VIEW listed AS SELECT pieces IN (5, 10) AS b, COUNT(*) AS parcels
                FROM parcel GROUP BY pieces IN (5, 10) HAVING pieces IN (5, 10);
                CREATE VIEW heavy AS SELECT weight > 1.5 AS b, COUNT(*) AS parcels
                FROM parcel GROUP BY weight > 1.5 HAVING weight > 1.5;""");
        ccs.stepMultiView("INSERT INTO parcel VALUES (10, 1.5), (20, 2.5), (5, NULL);", Map.of("large", """
                 b    | parcels | weight
                -------------------------
                 true | 2       | 1""", "small", """
                 b     | parcels | weight
                --------------------------
                 false | 1       | 1""", "listed", """
                 b    | parcels | weight
                -------------------------
                 true | 2       | 1""", "heavy", """
                 b    | parcels | weight
                -------------------------
                 true | 1       | 1"""));
    }

    /** The compiler does not evaluate a comparison of -0.0 and 0.0 to "less" */
    @Test
    public void issue8720() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE scale (id INT, grams DOUBLE);
                CREATE VIEW v AS SELECT
                CAST('-0.0' AS DOUBLE) = 0e0 AS eq, CAST('-0.0' AS DOUBLE) < 0e0 AS lt,
                CAST('-0.0' AS DOUBLE) >= 0e0 AS ge, CAST('-0' AS DOUBLE) = 0e0 AS e0,
                CAST('-0.0' AS DOUBLE) IN (0e0, 1e0) AS i,
                CAST('-0.0' AS REAL) = CAST(0 AS REAL) AS req, CAST('-0.0' AS REAL) < CAST(0 AS REAL) AS rlt;
                CREATE VIEW w AS SELECT id FROM scale WHERE CAST('-0.0' AS DOUBLE) < 0e0;""");
        ccs.stepMultiView("INSERT INTO scale VALUES (1, 0), (2, 5);", Map.of("v", """
                 eq   | lt    | ge   | e0   | i    | req  | rlt   | weight
                -----------------------------------------------------------
                 true | false | true | true | true | true | false | 1""", "w", """
                 id | weight
                -------------"""));
    }

    @Test
    public void issue8728() {
        String program = """
                CREATE TABLE t(id INT NOT NULL, n INT);
                CREATE VIEW v AS
                SELECT id, SUM(n) OVER (ORDER BY id ROWS BETWEEN %s) AS s FROM t;""";
        // Postgres rejects the first four
        for (String bounds : List.of(
                "TRUE PRECEDING AND CURRENT ROW",
                "'a' PRECEDING AND CURRENT ROW",
                "INTERVAL '1' DAY PRECEDING AND CURRENT ROW",
                "CURRENT ROW AND DATE '2024-01-01' FOLLOWING",
                "1 + 0.5 PRECEDING AND CURRENT ROW",
                "CAST(2 AS DOUBLE) PRECEDING AND CURRENT ROW"))
            this.statementsFailingInCompilation(program.formatted(bounds),
                    "ROWS value must be a non-negative integral constant");
        this.statementsFailingInCompilation("""
                CREATE TABLE t(id INT NOT NULL, n INT);
                CREATE VIEW v AS SELECT id, SUM(n) OVER w AS s FROM t
                WINDOW w AS (ORDER BY id ROWS TRUE PRECEDING);""",
                "ROWS value must be a non-negative integral constant");
        for (String bounds : List.of(
                "1 + 1 PRECEDING AND CURRENT ROW",
                "2.0 PRECEDING AND CAST(1 AS BIGINT) FOLLOWING"))
            this.getCC(program.formatted(bounds));
    }

    /** The code for NULLIF has two copies of the first argument, so the innermost comparison has 2^14 copies.
     * Without the stored results of ValueNumbering the compilation takes more than 90 seconds. */
    @Test(timeout = 90_000)
    public void issue8729() {
        StringBuilder expression = new StringBuilder("x");
        for (int i = 0; i < 15; i++)
            expression.insert(0, "NULLIF(").append(", ").append(i).append(")");
        this.getCC("CREATE TABLE t(x INT); CREATE VIEW v AS SELECT " + expression + " AS y FROM t;");
    }

    /** Functions that expect an integer accept unsigned integers */
    @Test
    public void issue8716() {
        // Validated on Postgres, which has no unsigned types, with INTEGER columns
        this.getCCS("""
                CREATE TABLE plants (name VARCHAR, a TINYINT UNSIGNED, b SMALLINT UNSIGNED,
                                     c INTEGER UNSIGNED, d BIGINT UNSIGNED, t TIMESTAMP);
                CREATE VIEW v AS SELECT LEFT(name, a) AS l, REPEAT(name, b) AS r, LPAD(name, c, 'x') AS p,
                                        TIMESTAMPADD(DAY, d, t) AS t, SUBSTRING(name FROM b FOR a) AS s
                FROM plants;""").withStringTrim()
                .step("""
                INSERT INTO plants VALUES
                    ('fern', 1, 2, 6, 3, '2024-02-27 10:00:00'),
                    ('moss', NULL, NULL, NULL, NULL, '2024-02-27 10:00:00');""", """
                 l | r        | p      | t                   | s | weight
                ---------------------------------------------------------
                 f | fernfern | xxfern | 2024-03-01 10:00:00 | e | 1
                NULL|NULL     |NULL    |                     |NULL| 1""");
    }

    /** The comparison of a signed and an unsigned integer works for all values */
    @Test
    public void issue8569() {
        // Validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t(ut TINYINT UNSIGNED, us SMALLINT UNSIGNED, ui INT UNSIGNED, ub BIGINT UNSIGNED,
                               t TINYINT, s SMALLINT, i INT, b BIGINT);
                CREATE VIEW cmp AS SELECT t < ut AS t, us > s AS s, i < ui AS i, ub > b AS b,
                    ui > 2 AS c, ui BETWEEN i AND 5 AS bt, ui IN (1, 3) AS n, i IN (SELECT ui FROM t) AS q FROM t;
                CREATE VIEW nf AS SELECT NULLIF(ut, t) AS t, NULLIF(s, us) AS s, NULLIF(i, ui) AS i, NULLIF(ub, b) AS b
                FROM t;
                CREATE VIEW j AS SELECT l.i, r.ui FROM t AS l JOIN t AS r ON l.i = r.ui;""");
        ccs.stepMultiView("""
                INSERT INTO t VALUES (255, 65535, 4294967295, 18446744073709551615, -1, -1, -1, -1);
                INSERT INTO t VALUES (3, 3, 3, 3, 3, 3, 3, 3);""", Map.of("cmp", """
                 t     | s     | i     | b     | c    | bt    | n     | q     | weight
                -----------------------------------------------------------------------
                 true  | true  | true  | true  | true | false | false | false | 1
                 false | false | false | false | true | true  | true  | true  | 1""", "nf", """
                 t   | s  | i  | b                    | weight
                -----------------------------------------------
                 255 | -1 | -1 | 18446744073709551615 | 1
                     |    |    |                      | 1""", "j", """
                 i | ui | weight
                -----------------
                 3 | 3  | 1"""));
    }
}
