package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlCollectionTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlMapTypeNameSpec;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlRowTypeNameSpec;
import org.apache.calcite.sql.SqlTypeNameSpec;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.util.NlsString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.util.Utilities;

import java.util.Locale;
import java.util.Objects;
import java.util.function.UnaryOperator;

/** Feldera stores every string in UTF-8 and supports no other character set.
 * The Calcite parser gives U&'...' and E'...' literals the charset UTF-16, and the Calcite
 * validator rejects a comparison of strings with different charsets.  This shuttle gives the
 * default charset UTF-8 to each string literal with a UTF-8 or UTF-16 charset, and rejects
 * the string literals with other charsets. */
public class Utf8Strings extends SqlShuttle {
    final UnaryOperator<SqlParserPos> sourcePositionRemap;

    public Utf8Strings(UnaryOperator<SqlParserPos> sourcePositionRemap) {
        this.sourcePositionRemap = sourcePositionRemap;
    }

    /** The Java name of the charset with the SQL name 'charsetName', or null if Calcite does not know it */
    static @Nullable String javaName(String charsetName) {
        return SqlUtil.translateCharacterSetName(charsetName.toUpperCase(Locale.ROOT));
    }

    static UnsupportedException unsupported(String charsetName, SourcePositionRange position) {
        return new UnsupportedException("Character set " +
                Utilities.singleQuote(charsetName.toUpperCase(Locale.ROOT)) +
                " is not supported; only UTF-8 strings are currently supported", position);
    }

    /** Throws if 'type' or a type in it has a charset other than UTF-8 */
    public static void checkType(SqlTypeNameSpec type, UnaryOperator<SqlParserPos> sourcePositionRemap) {
        if (type instanceof SqlBasicTypeNameSpec basic) {
            String charsetName = basic.getCharSetName();
            if (charsetName != null && !"UTF-8".equals(javaName(charsetName))) {
                SqlParserPos position = sourcePositionRemap.apply(basic.getParserPos());
                throw unsupported(charsetName, new SourcePositionRange(position));
            }
        } else if (type instanceof SqlCollectionTypeNameSpec collection) {
            checkType(collection.getElementTypeName(), sourcePositionRemap);
        } else if (type instanceof SqlRowTypeNameSpec row) {
            for (SqlDataTypeSpec field : row.getFieldTypes())
                checkType(field.getTypeNameSpec(), sourcePositionRemap);
        } else if (type instanceof SqlMapTypeNameSpec map) {
            checkType(map.getKeyType().getTypeNameSpec(), sourcePositionRemap);
            checkType(map.getValType().getTypeNameSpec(), sourcePositionRemap);
        }
    }

    @Override
    public @Nullable SqlNode visit(SqlLiteral literal) {
        if (!(literal instanceof SqlCharStringLiteral string))
            return literal;
        NlsString value = Objects.requireNonNull(string.getValueAs(NlsString.class));
        String charsetName = value.getCharsetName();
        if (charsetName == null)
            return literal;
        String javaName = Objects.requireNonNull(javaName(charsetName));
        if (!javaName.equals("UTF-8") && !javaName.startsWith("UTF-16")) {
            SqlParserPos position = this.sourcePositionRemap.apply(literal.getParserPosition());
            throw unsupported(charsetName, new SourcePositionRange(position));
        }
        return SqlLiteral.createCharString(value.getValue(), literal.getParserPosition());
    }
}
