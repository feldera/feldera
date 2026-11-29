package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Keep the Rust function index's inputs in sync while Java owns the operator tables. */
public class FunctionDocumentationCatalogTest {
    private static final Path CATALOG = Path.of("../../crates/sql/sql-functions/documentation.jsonl");

    private record Entry(String name, boolean aggregate, List<String> docs, List<String> tests) {}

    private static String catalog() throws IOException {
        var functions = new ArrayList<>(CalciteFunctions.INSTANCE.getDescriptions());
        functions.addAll(new CustomFunctions().getDescriptions());
        functions.addAll(FunctionDocumentation.SYNTAX_CONSTRUCTS);
        functions.sort(Comparator.comparing(FunctionDocumentation.FunctionDescription::functionName,
                String.CASE_INSENSITIVE_ORDER));

        var mapper = new ObjectMapper();
        var lines = new StringBuilder();
        for (var function : functions) {
            var docs = function.documentation().isEmpty()
                    ? List.<String>of() : List.of(function.documentation().split(","));
            var tests = new ArrayList<String>();
            for (String pattern : function.testedBy().replace("\n", "").split("\\|")) {
                if (!FunctionDocumentation.NO_FILE.equalsIgnoreCase(pattern))
                    tests.addAll(Utilities.expandBraces(pattern));
            }
            var entry = new Entry(function.functionName(), function.aggregate(), docs, tests);
            lines.append(mapper.writeValueAsString(entry)).append('\n');
        }
        return lines.toString();
    }

    @Test
    public void matchesCompiler() throws IOException {
        Assert.assertEquals("Regenerate with " + FunctionDocumentationCatalogTest.class.getName(),
                catalog(), Files.readString(CATALOG));
    }

    public static void main(String[] args) throws IOException {
        Files.writeString(CATALOG, catalog());
    }
}
