package org.dbsp.sqlCompiler.compiler.sql;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.LineageSoundness;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.util.IndentStream;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Compares the lineage of the programs in src/test/resources/lineage-golden/ with one golden file,
 * {@value #GOLDEN}.
 *
 * <p>The golden file has one section for each program NAME.sql, in the order of {@link #PROGRAMS}.
 * A section starts with the line {@code === NAME.sql ===}. Most sections give the lineage in a text
 * form, one line per edge (see {@link #decode}). The section of format.sql gives the raw JSON that the
 * compiler writes. Each test compares one section, so a failure names its program.
 *
 * <p>To write the whole golden file again from the current compiler, run:
 * <pre>
 * mvn test -Dtest=DataLineageGoldenTests -Dlineage.update=true
 * </pre>
 * Then review the diff of the golden file. */
public class DataLineageGoldenTests extends BaseSQLTests {
    static final String DIRECTORY = "lineage-golden";
    static final String GOLDEN = "lineage.golden.txt";
    static final boolean UPDATE = Boolean.getBoolean("lineage.update");
    /** The programs, in the order of their sections in the golden file. */
    static final List<String> PROGRAMS = List.of(
            "projections", "joins", "subqueries", "aggregates", "windows", "setops", "collections",
            "relations", "format");
    /** The program whose section is the raw JSON. */
    static final String RAW_JSON_PROGRAM = "format";
    static final String FILE_COMMENT = "# The lineage of the programs in this directory. "
            + "DataLineageGoldenTests writes this file, see its documentation.\n";
    /** Set when this run has written the golden file, so that the file is written only once. */
    static boolean isGoldenWritten = false;

    DBSPCompiler compile(String program) throws IOException {
        DBSPCompiler compiler = this.testCompiler();
        compiler.submitStatementsForCompilation(
                TestUtil.readStringFromResourceFile(DIRECTORY + "/" + program + ".sql"));
        Assert.assertNotNull(compiler.messages.toString(), compiler.getFinalCircuit(true));
        LineageSoundness.assertSound(compiler);
        return compiler;
    }

    static String header(String program) {
        return "=== " + program + ".sql ===";
    }

    /** The sections of the golden file, by program. */
    static Map<String, String> readSections() throws IOException {
        // readStringFromResourceFile drops the last newline.
        String text = TestUtil.readStringFromResourceFile(DIRECTORY + "/" + GOLDEN) + "\n";
        Map<String, String> result = new LinkedHashMap<>();
        Matcher matcher = Pattern.compile("(?m)^=== (.+)\\.sql ===\n").matcher(text);
        String program = null;
        int bodyStart = 0;
        while (matcher.find()) {
            if (program != null)
                result.put(program, text.substring(bodyStart, matcher.start() - 1));
            program = matcher.group(1);
            bodyStart = matcher.end();
        }
        if (program != null)
            result.put(program, text.substring(bodyStart));
        return result;
    }

    /** Compare the lineage of {@code program} with its section of the golden file. If {@link #UPDATE} is
     * set, write the whole golden file instead. */
    void checkProgram(String program) throws IOException {
        if (UPDATE) {
            this.writeGolden();
            return;
        }
        String expected = readSections().get(program);
        Assert.assertNotNull("No section " + header(program) + " in " + GOLDEN, expected);
        Assert.assertEquals("Section " + header(program) + " of " + GOLDEN
                + " (run with -Dlineage.update=true to write it again)", expected, this.section(program));
    }

    /** Write the golden file with the sections of all programs. */
    void writeGolden() throws IOException {
        if (isGoldenWritten)
            return;
        StringBuilder text = new StringBuilder(FILE_COMMENT);
        for (String program: PROGRAMS)
            text.append("\n").append(header(program)).append("\n").append(this.section(program));
        Path path = Path.of("src", "test", "resources", DIRECTORY, GOLDEN);
        Files.writeString(path, text.toString(), StandardCharsets.UTF_8);
        isGoldenWritten = true;
    }

    /** The golden section of {@code program}, which ends with a newline. */
    String section(String program) throws IOException {
        DBSPCompiler compiler = this.compile(program);
        StringBuilder json = new StringBuilder();
        if (program.equals(RAW_JSON_PROGRAM)) {
            compiler.getDataLineage().writeJson(new IndentStream(json).setIndentAmount(2));
            return json + "\n";
        }
        compiler.getDataLineage().writeJson(new IndentStream(json));
        return decode(DataLineageTests.MAPPER.readTree(json.toString()));
    }

    /** The lineage of each view, one line per edge:
     * <pre>
     * view.column &lt;- relation.column KIND     a column source
     * view.column &lt;- (none)                   a column with no source
     * view[rows] &lt;- relation.column KIND      a row source
     * view[row-only read] &lt;- relation         an item of "row_only_reads"
     * </pre> */
    static String decode(JsonNode lineage) {
        StringBuilder result = new StringBuilder();
        JsonNode relations = lineage.get("relations");
        for (int r = 0; r < relations.size(); r++) {
            JsonNode relation = relations.get(r);
            String kind = relation.get("kind").asText();
            if (!kind.equals("view") && !kind.equals("local_view"))
                continue;
            String name = relation.get("name").asText();
            result.append("\n");
            JsonNode columnNames = relation.get("columns");
            JsonNode columns = lineage.get("columns").get(r);
            for (int c = 0; c < columns.size(); c++) {
                String column = name + "." + columnNames.get(c).asText();
                if (columns.get(c).isEmpty())
                    result.append(column).append(" <- (none)\n");
                for (JsonNode item: columns.get(c))
                    result.append(column).append(" <- ").append(DataLineageTests.item(lineage, item)).append("\n");
            }
            for (JsonNode item: lineage.get("rows").get(r))
                result.append(name).append("[rows] <- ").append(DataLineageTests.item(lineage, item)).append("\n");
            JsonNode reads = lineage.get("row_only_reads");
            if (reads != null)
                for (JsonNode pair: reads)
                    if (pair.get(0).asInt() == r)
                        result.append(name).append("[row-only read] <- ")
                                .append(relations.get(pair.get(1).asInt()).get("name").asText()).append("\n");
        }
        return result.toString();
    }

    @Test
    public void projections() throws IOException {
        this.checkProgram("projections");
    }

    @Test
    public void joins() throws IOException {
        this.checkProgram("joins");
    }

    @Test
    public void subqueries() throws IOException {
        this.checkProgram("subqueries");
    }

    @Test
    public void aggregates() throws IOException {
        this.checkProgram("aggregates");
    }

    @Test
    public void windows() throws IOException {
        this.checkProgram("windows");
    }

    @Test
    public void setops() throws IOException {
        this.checkProgram("setops");
    }

    @Test
    public void collections() throws IOException {
        this.checkProgram("collections");
    }

    @Test
    public void relations() throws IOException {
        this.checkProgram("relations");
    }

    /** The raw JSON, with the kind indexes, the relative spans and "row_only_reads". */
    @Test
    public void format() throws IOException {
        this.checkProgram(RAW_JSON_PROGRAM);
    }
}
