package org.dbsp.sqlCompiler.compiler.frontend.parser;

import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.parser.SqlParserUtil;

import static org.apache.calcite.util.Static.RESOURCE;

/** Checks used by the Unicode literal and identifier productions in Calcite's grammar. */
public final class UnicodeEscapes {
    private UnicodeEscapes() {}

    public static char escapeCharacter(String text, SqlParserPos pos) {
        try {
            return SqlParserUtil.checkUnicodeEscapeChar(text);
        } catch (CalciteException ex) {
            throw new CalciteContextException(ex.getMessage(), ex, pos.getLineNum(),
                    pos.getColumnNum(), pos.getEndLineNum(), pos.getEndColumnNum());
        }
    }

    public static String identifier(String decoded, SqlParserPos pos) {
        for (int i = 0; i < decoded.length();) {
            int cp = decoded.codePointAt(i);
            if (cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE)
                throw SqlUtil.newContextException(pos, RESOURCE.illegalLiteral(
                        "identifier", "U+%04X".formatted(cp), "unpaired UTF-16 surrogate"));
            i += Character.charCount(cp);
        }
        return decoded;
    }
}
