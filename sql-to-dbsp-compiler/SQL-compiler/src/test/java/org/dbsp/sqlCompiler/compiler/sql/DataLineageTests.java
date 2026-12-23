package org.dbsp.sqlCompiler.compiler.sql;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.LineageSoundness;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;

/** Tests for the "lineage" section of the dataflow JSON. */
public class DataLineageTests extends BaseSQLTests {
    static final ObjectMapper MAPPER = Utilities.deterministicObjectMapper();

    /** The lineage of the program, as JSON. Also checks that the lineage is sound. */
    JsonNode compileLineage(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(sql);
        DBSPCircuit circuit = compiler.getFinalCircuit(true);
        Assert.assertNotNull(compiler.messages.toString(), circuit);
        LineageSoundness.assertSound(compiler);
        StringBuilder builder = new StringBuilder();
        compiler.getDataflow(builder, circuit);
        try {
            return MAPPER.readTree(builder.toString()).get("lineage");
        } catch (IOException e) {
            throw new RuntimeException(builder.toString(), e);
        }
    }

    static int relationIndex(JsonNode lineage, String relation) {
        JsonNode relations = lineage.get("relations");
        for (int i = 0; i < relations.size(); i++)
            if (relations.get(i).get("name").asText().equals(relation))
                return i;
        throw new AssertionError("No relation " + relation + " in " + relations);
    }

    /** A list of [relation, column, kind index] items as text, one "relation.column KIND" for each item.
     * An item with no kind index has the kind at index 0. */
    static String items(JsonNode lineage, JsonNode items) {
        List<String> result = new ArrayList<>();
        for (JsonNode item: items)
            result.add(item(lineage, item));
        return String.join(", ", result);
    }

    /** One [relation, column, kind index] item as "relation.column KIND". */
    static String item(JsonNode lineage, JsonNode item) {
        JsonNode upstream = lineage.get("relations").get(item.get(0).asInt());
        int kind = item.size() > 2 ? item.get(2).asInt() : 0;
        return upstream.get("name").asText() + "."
                + upstream.get("columns").get(item.get(1).asInt()).asText() + " " + lineage.get("kinds").get(kind).asText();
    }

    /** The lineage of one relation as text. Each column has one line {@code column <- upstream items},
     * and a last line {@code rows <- upstream items} gives the row sources. */
    static String describe(JsonNode lineage, String relation) {
        int index = relationIndex(lineage, relation);
        JsonNode columnNames = lineage.get("relations").get(index).get("columns");
        JsonNode columns = lineage.get("columns").get(index);
        Assert.assertEquals(columnNames.size(), columns.size());
        StringBuilder result = new StringBuilder();
        for (int c = 0; c < columns.size(); c++)
            result.append(columnNames.get(c).asText()).append(arrow(items(lineage, columns.get(c)))).append("\n");
        result.append("rows").append(arrow(items(lineage, lineage.get("rows").get(index))));
        return result.toString();
    }

    static String arrow(String items) {
        return items.isEmpty() ? " <-" : " <- " + items;
    }

    void assertLineage(String sql, String view, String expected) {
        JsonNode lineage = this.compileLineage(sql);
        Assert.assertEquals(sql, expected, describe(lineage, view));
    }

    static final String TABLES = """
            CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP, arr INT ARRAY);
            CREATE TABLE u(x INT, y INT, ts TIMESTAMP);
            """;

    @Test
    public void valueIsStrongerThanCondition() {
        this.assertLineage(TABLES + "CREATE VIEW v AS SELECT CASE WHEN b > 0 THEN b END AS r FROM t;", "v", """
                r <- t.b D:T
                rows <-""");
    }

    @Test
    public void uncorrelatedScalarSubquery() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, (SELECT COUNT(*) FROM u WHERE y > 0) AS n FROM t;""", "v", """
                a <- t.a D:I
                n <- u.y I:F
                rows <-""");
    }

    @Test
    public void arraySubquery() {
        this.assertLineage(TABLES + "CREATE VIEW v AS SELECT a, ARRAY(SELECT x FROM u WHERE y > 0) AS xs FROM t;",
                "v", """
                a <- t.a D:I
                xs <- u.x D:A, u.y I:F
                rows <-""");
    }

    @Test
    public void systemRelation() {
        JsonNode lineage = this.compileLineage(TABLES + """
                CREATE VIEW v AS SELECT message FROM error_view WHERE table_or_view_name = 't';""");
        Assert.assertEquals("""
                message <- error_view.message D:I
                rows <- error_view.table_or_view_name I:F""", describe(lineage, "v"));
        JsonNode system = lineage.get("relations").get(relationIndex(lineage, "error_view"));
        Assert.assertEquals("system", system.get("kind").asText());
        Assert.assertNull(system.get("span"));
        // Only the system relations that a view reads are in the lineage.
        Assert.assertEquals(4, lineage.get("relations").size());
    }

    @Test
    public void recursiveView() {
        this.assertLineage("""
                CREATE TABLE e(src INT, dst INT);
                DECLARE RECURSIVE VIEW r(src INT, dst INT);
                CREATE VIEW r AS SELECT src, dst FROM e
                UNION ALL SELECT r.src, e.dst FROM r JOIN e ON r.dst = e.src;""", "r", """
                src <- e.src D:I, r.src D:I
                dst <- e.dst D:I
                rows <- e.src I:J, r.dst I:J""");
    }

    @Test
    public void relationKindsAndOrder() {
        JsonNode lineage = this.compileLineage(TABLES + """
                CREATE LOCAL VIEW lv AS SELECT a FROM t;
                CREATE MATERIALIZED VIEW mv AS SELECT a FROM lv;
                CREATE VIEW v AS SELECT a FROM mv;""");
        List<String> relations = new ArrayList<>();
        for (JsonNode relation: lineage.get("relations"))
            relations.add(relation.get("name").asText() + ":" + relation.get("kind").asText());
        Assert.assertEquals(List.of("t:table", "u:table", "lv:local_view", "mv:view", "v:view"), relations);
        // The parallel arrays have one item per relation.
        for (String field: new String[] { "columns", "rows", "connectors" })
            Assert.assertEquals(field, 5, lineage.get(field).size());
    }

    @Test
    public void droppedTableIsNotARelation() {
        JsonNode lineage = this.compileLineage("""
                CREATE TABLE gone(a INT);
                DROP TABLE gone;
                CREATE TABLE t(a INT);
                CREATE VIEW v AS SELECT a FROM t;""");
        Assert.assertEquals(2, lineage.get("relations").size());
        Assert.assertEquals("a <- t.a D:I\nrows <-", describe(lineage, "v"));
    }

    @Test
    public void emptyProgram() throws IOException {
        JsonNode lineage = this.compileLineage("");
        Assert.assertEquals(MAPPER.readTree("""
                {"version": [1, 0], "kinds": ["D:I", "D:T", "D:A", "I:C", "I:F", "I:J", "I:G", "I:S", "I:W"],
                 "relations": [], "columns": [], "rows": [], "connectors": []}"""), lineage);
    }

    @Test
    public void namesNeedEscapes() {
        JsonNode lineage = this.compileLineage("""
                CREATE TABLE "q""t\\ä" ("a ""b""\" INT) WITH ('connectors' = '[{"name": "c\\"\\\\é",
                  "labels": ["l\\"1"], "transport": {"name": "url_input",
                  "config": {"path": "https://h/a\\"b\\u0001"}}}]');
                CREATE VIEW "v""\" AS SELECT "a ""b""\" FROM "q""t\\ä";""");
        JsonNode table = lineage.get("relations").get(0);
        Assert.assertEquals("q\"t\\ä", table.get("name").asText());
        Assert.assertEquals("a \"b\"", table.get("columns").get(0).asText());
        Assert.assertEquals("v\"", lineage.get("relations").get(1).get("name").asText());
        JsonNode connector = lineage.get("connectors").get(0).get(0);
        Assert.assertEquals("c\"\\é", connector.get("name").asText());
        Assert.assertEquals("l\"1", connector.get("labels").get(0).asText());
        Assert.assertEquals("https://h/a\"b\u0001", connector.get("endpoint").asText());
    }

    // ---- Rule R1: one row for any input ----

    /** A GROUP BY a constant has no row for an empty input, so rule R1 does not apply. */
    @Test
    public void groupByAConstantKeepsTheRowSources() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(a) AS s FROM t WHERE b > 0 GROUP BY 'k';""", "v", """
                n <-
                s <- t.a D:A
                rows <- t.b I:F""");
    }

    /** The GROUP BY in the ARRAY subquery only decides the value of the array. */
    @Test
    public void collectOfAGroupBy() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, ARRAY(SELECT COUNT(*) FROM u GROUP BY y) AS ns FROM t;""", "v", """
                a <- t.a D:I
                ns <- u.y I:G
                rows <-""");
    }

    // ---- Rule R2: a join input that only adds values ----

    /** The GROUP BY x makes the right side unique on the join key. */
    @Test
    public void leftJoinWithAUniqueRightSide() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, s FROM t
                LEFT JOIN (SELECT x, SUM(y) AS s FROM u GROUP BY x) g ON t.a = g.x;""", "v", """
                a <- t.a D:I
                s <- t.a I:J, u.x I:G, u.y D:A
                rows <-""");
    }

    static final String PK_TABLE = "CREATE TABLE pk(k INT NOT NULL PRIMARY KEY, v INT);\n";

    @Test
    public void leftJoinOnAPrimaryKeyThroughAProjection() {
        this.assertLineage(TABLES + PK_TABLE + """
                CREATE VIEW v AS SELECT a, w FROM t LEFT JOIN (SELECT k, v + 1 AS w FROM pk) p ON t.a = p.k;""",
                "v", """
                a <- t.a D:I
                w <- t.a I:J, pk.k I:J, pk.v D:T
                rows <-""");
    }

    /** A LEFT JOIN on a column that is not the whole primary key keeps the row sources. */
    @Test
    public void leftJoinOnAPartOfAPrimaryKeyKeepsTheRowSources() {
        this.assertLineage(TABLES + """
                CREATE TABLE pk2(k1 INT NOT NULL, k2 INT NOT NULL, v INT, PRIMARY KEY (k1, k2));
                CREATE VIEW v AS SELECT a, v FROM t LEFT JOIN pk2 ON t.a = pk2.k1;""", "v", """
                a <- t.a D:I
                v <- pk2.v D:I
                rows <- t.a I:J, pk2.k1 I:J""");
    }

    /** LIMIT 2 can give two matches for one row of t, so the row sources stay. */
    @Test
    public void scalarSubqueryWithLimitTwoKeepsTheRowSources() {
        JsonNode lineage = this.compileLineage(TABLES + """
                CREATE VIEW v AS SELECT a, x FROM t
                LEFT JOIN LATERAL (SELECT x FROM u WHERE u.y = t.b ORDER BY ts LIMIT 2) ON TRUE;""");
        Assert.assertTrue(describe(lineage, "v"), describe(lineage, "v").contains("rows <- t.b I:J"));
    }

    /** With no equality keys, the right side must have at most one row. */
    @Test
    public void leftJoinWithNoKeys() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, m FROM t LEFT JOIN (SELECT MAX(x) AS m FROM u) g ON t.a > g.m;""", "v", """
                a <- t.a D:I
                m <- t.a I:J, u.x D:A
                rows <-""");
        this.assertLineage(TABLES + "CREATE VIEW v AS SELECT a, y FROM t LEFT JOIN u ON t.a > u.x;", "v", """
                a <- t.a D:I
                y <- u.y D:I
                rows <- t.a I:J, u.x I:J""");
    }

    @Test
    public void crossJoinWithOneRowOnEitherSide() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, n FROM t, (SELECT COUNT(*) AS n FROM u WHERE y > 0);""", "v", """
                a <- t.a D:I
                n <- u.y I:F
                rows <-""");
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT n, a FROM (SELECT COUNT(*) AS n FROM u WHERE y > 0), t;""", "v", """
                n <- u.y I:F
                a <- t.a D:I
                rows <-""");
    }

    /** A side with zero or one row can remove all rows of the other side. */
    @Test
    public void crossJoinWithAtMostOneRowKeepsTheRowSources() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, x FROM t, (SELECT x FROM u WHERE y > 0 LIMIT 1);""", "v", """
                a <- t.a D:I
                x <- u.x D:I
                rows <- u.y I:F""");
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT x, a FROM (SELECT x FROM u WHERE y > 0 LIMIT 1), t;""", "v", """
                x <- u.x D:I
                a <- t.a D:I
                rows <- u.y I:F""");
    }

    /** An inner join with a condition can remove rows, even if one side has one row. */
    @Test
    public void innerJoinWithAConditionAndOneRowKeepsTheRowSources() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a, m FROM t
                JOIN (SELECT MAX(x) AS m FROM u WHERE y > 0) g ON t.a = g.m;""", "v", """
                a <- t.a D:I
                m <- u.x D:A, u.y I:F
                rows <- t.a I:J, u.x I:J, u.y I:J""");
    }

    // ---- Rule R3: an aggregate over an aggregate ----

    /** The outer key is computed from an inner key: the rule does not apply. */
    @Test
    public void nestedAggregatesWithAComputedKeyKeepTheRowSources() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT b1, COUNT(*) AS n
                FROM (SELECT b + 1 AS b1, c FROM t GROUP BY b, c) GROUP BY b1;""", "v", """
                b1 <- t.b D:T
                n <-
                rows <- t.b I:G, t.c I:G""");
    }

    /** The plan of COUNT(DISTINCT a) groups by c, a, and computes MIN, MAX and COUNT of each group.
     * The outer MIN over MIN, MAX over MAX and SUM over COUNT give the same result for any grouping,
     * so the inner key a does not decide their values. */
    @Test
    public void countDistinctWithRollups() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT c, COUNT(DISTINCT a) AS d, MIN(b) AS mn, MAX(b) AS mx,
                COUNT(b) AS nb, COUNT(*) AS n FROM t GROUP BY c;""", "v", """
                c <- t.c D:I
                d <- t.a D:A
                mn <- t.b D:A
                mx <- t.b D:A
                nb <- t.b D:A
                n <-
                rows <- t.c I:G""");
    }

    /** Rule R3 needs an outer GROUP BY. With no GROUP BY, rule R1 gives the inner key to each value. */
    @Test
    public void countDistinctWithNoGroupByGivesTheInnerKeyToEachValue() {
        this.assertLineage(TABLES + "CREATE VIEW v AS SELECT COUNT(DISTINCT a) AS d, MIN(b) AS m FROM t;", "v", """
                d <- t.a D:A
                m <- t.a I:G, t.b D:A
                rows <-""");
    }

    // ---- Rule R4: an aggregate that only removes duplicate join keys ----

    @Test
    public void joinWithADistinctSubqueryHasOnlyJoinKeys() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a FROM t JOIN (SELECT DISTINCT x FROM u) g ON t.a = g.x;""", "v", """
                a <- t.a D:I
                rows <- t.a I:J, u.x I:J""");
    }

    /** An aggregate with calls does more than remove duplicate keys. */
    @Test
    public void joinWithAGroupByThatHasCallsKeepsTheGroupByKind() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a FROM t
                JOIN (SELECT x, COUNT(*) AS n FROM u GROUP BY x) g ON t.a = g.x;""", "v", """
                a <- t.a D:I
                rows <- t.a I:J, u.x I:J, u.x I:G""");
    }

    @Test
    public void existsAndNotExists() {
        this.assertLineage(TABLES + """
                CREATE VIEW v AS SELECT a FROM t
                WHERE EXISTS (SELECT 1 FROM u WHERE u.x = t.a)
                AND NOT EXISTS (SELECT 1 FROM u WHERE u.y = t.b);""", "v", """
                a <- t.a D:I
                rows <- t.a I:J, t.b I:F, u.x I:F, u.x I:J, u.y I:F""");
    }

    // ---- The program with a connector of each transport ----

    static final String ALL_CONNECTORS = "lineage-all-connectors.sql";

    @Test
    public void allConnectors() throws IOException {
        JsonNode lineage = this.compileLineage(TestUtil.readStringFromResourceFile(ALL_CONNECTORS));
        JsonNode expected = MAPPER.readTree(
                TestUtil.readStringFromResourceFile("lineage-all-connectors-connectors.json"));
        Assert.assertEquals(expected, lineage.get("connectors"));
    }

    @Test
    public void resourceProgramsAreSound() throws URISyntaxException, IOException {
        int checked = 0;
        for (String file: TestUtil.enumerateResourceFiles()) {
            if (!file.endsWith(".sql"))
                continue;
            DBSPCompiler compiler = this.testCompiler();
            compiler.options.languageOptions.throwOnError = false;
            compiler.submitStatementsForCompilation(TestUtil.readStringFromResourceFile(file));
            compiler.getFinalCircuit(true);
            if (compiler.messages.exitCode != 0)
                continue;
            LineageSoundness.assertSound(compiler);
            checked++;
        }
        Assert.assertTrue("no program compiled", checked > 0);
    }

    @Test
    public void allConnectorsHideCredentials() throws IOException {
        String program = TestUtil.readStringFromResourceFile(ALL_CONNECTORS);
        String lineage = this.compileLineage(program).toString();
        // All credentials in the program are fake values with this prefix.
        Assert.assertTrue(program.contains("fake-kafka-password"));
        for (String secret: new String[] { "fake", "password", "secret_access", "token", "sasl", "sig=" })
            Assert.assertFalse(secret, lineage.toLowerCase().contains(secret));
    }

    // ---- row_only_reads, the relations that a view reads with no column lineage ----

    /** "view <- source" for each pair of "row_only_reads", or "" when the field is absent. */
    static String rowOnlyReads(JsonNode lineage) {
        JsonNode reads = lineage.get("row_only_reads");
        if (reads == null)
            return "";
        Assert.assertTrue("an empty row_only_reads is left out", reads.size() > 0);
        JsonNode relations = lineage.get("relations");
        List<String> result = new ArrayList<>();
        for (JsonNode pair: reads) {
            Assert.assertEquals(2, pair.size());
            result.add(relations.get(pair.get(0).asInt()).get("name").asText() + " <- "
                    + relations.get(pair.get(1).asInt()).get("name").asText());
        }
        return String.join(", ", result);
    }

    void assertRowOnlyReads(String views, String expected) {
        String sql = TABLES + views;
        Assert.assertEquals(sql, expected, rowOnlyReads(this.compileLineage(sql)));
    }

    @Test
    public void rowOnlyReadsOfScalarSubqueries() {
        this.assertRowOnlyReads("""
                CREATE VIEW v AS SELECT (SELECT COUNT(*) FROM t) AS nt, (SELECT COUNT(*) FROM u) AS nu;""",
                "v <- t, v <- u");
    }

    @Test
    public void rowOnlyReadsOfQueriesThatUseNoColumn() {
        this.assertRowOnlyReads("CREATE VIEW v AS SELECT 1 AS one FROM t;", "v <- t");
        this.assertRowOnlyReads("CREATE VIEW v AS SELECT 1 AS one FROM t LIMIT 1;", "v <- t");
        this.assertRowOnlyReads("CREATE VIEW v AS SELECT ROW_NUMBER() OVER () AS r FROM t;", "v <- t");
    }

    @Test
    public void rowOnlyReadsOfUncorrelatedSubqueries() {
        this.assertRowOnlyReads(
                "CREATE VIEW v AS SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u);", "v <- u");
        this.assertRowOnlyReads(
                "CREATE VIEW v AS SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u);", "v <- u");
        this.assertRowOnlyReads(
                "CREATE VIEW v AS SELECT a FROM t WHERE 1 IN (SELECT 1 FROM u);", "v <- u");
    }

    /** Each row of t has at most one match in pk, and no column of pk is used: pk cannot change v. */
    @Test
    public void rowOnlyReadOfALeftJoinOnAPrimaryKey() {
        this.assertRowOnlyReads(PK_TABLE + "CREATE VIEW v AS SELECT a FROM t LEFT JOIN pk ON t.a = pk.k;", "v <- pk");
    }

    @Test
    public void rowOnlyReadOfAJoinOnTrue() {
        this.assertRowOnlyReads("CREATE VIEW v AS SELECT t.a FROM t JOIN u ON TRUE;", "v <- u");
    }

    @Test
    public void noRowOnlyReadWhenAColumnOrARowConditionComesFromTheRelation() {
        // The field is absent, because every relation that a view reads gives a column source or a row source.
        this.assertRowOnlyReads("""
                CREATE VIEW v1 AS SELECT a FROM t;
                CREATE VIEW v2 AS SELECT a, COUNT(*) AS n FROM t GROUP BY a;
                CREATE VIEW v3 AS SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.y = t.b);
                CREATE VIEW v4 AS SELECT a, COUNT(*) OVER () AS n FROM t;
                CREATE VIEW v5 AS SELECT 1 AS one;""", "");
    }

    @Test
    public void noRowOnlyReadOfItselfInARecursiveView() {
        JsonNode lineage = this.compileLineage("""
                CREATE TABLE e(src INT, dst INT);
                DECLARE RECURSIVE VIEW r(n BIGINT);
                CREATE VIEW r AS SELECT COUNT(*) AS n FROM e
                UNION ALL SELECT 0 AS n FROM r;""");
        // `r` reads itself and uses none of its columns, but a view never makes a pair with itself.
        Assert.assertEquals("r <- e", rowOnlyReads(lineage));
    }
}
