package org.dbsp.sqlCompiler.compiler.sql.tools;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** Translate a source location in a frozen runtime assertion to the same node in formatted SQL. */
final class FormattedRuntimeError {
    private FormattedRuntimeError() {}

    private static final Pattern LOCATION = Pattern.compile("^line (\\d+) column (\\d+): ");

    private static List<SqlNode> children(SqlNode node) {
        if (node instanceof SqlCall call)
            return call.getOperandList();
        if (node instanceof SqlNodeList list)
            return list.getList();
        return List.of();
    }

    private static void find(SqlNode before, SqlNode after, SqlParserPos start, Set<SqlParserPos> matches) {
        if (before.getParserPosition().startsAt(start)) {
            var position = after.getParserPosition();
            matches.add(new SqlParserPos(position.getLineNum(), position.getColumnNum()));
        }
        var left = children(before);
        var right = children(after);
        for (int i = 0; i < left.size(); i++) {
            if (left.get(i) != null)
                find(left.get(i), right.get(i), start, matches);
        }
    }

    static String translate(String message, CompilerOptions options, JsonNode original, JsonNode formatted)
            throws IOException {
        var prefix = LOCATION.matcher(message);
        if (!prefix.find())
            return message;
        var start = new SqlParserPos(Integer.parseInt(prefix.group(1)), Integer.parseInt(prefix.group(2)));
        var matches = new HashSet<SqlParserPos>();
        try {
            var before = ParserSemanticProbe.parseSubmissions(options, original);
            var after = ParserSemanticProbe.parseSubmissions(options, formatted);
            if (before.size() != after.size())
                throw new IOException("Statement count changed during formatting");
            for (int i = 0; i < before.size(); i++) {
                if (!ParserAstEquality.equal(before.get(i), after.get(i)))
                    throw new IOException("SQL AST changed while mapping runtime error at " + start);
                find(before.get(i), after.get(i), start, matches);
            }
        } catch (SqlParseException ex) {
            throw new IOException("Could not parse SQL for runtime error at " + start, ex);
        }
        if (matches.size() != 1)
            throw new IOException("Expected one formatted location for " + start + ", found " + matches);
        var location = matches.iterator().next();
        return "line " + location.getLineNum() + " column " + location.getColumnNum() + ": "
                + message.substring(prefix.end());
    }
}
