/*
 * Copyright 2022 VMware, Inc.
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.dbsp.sqlCompiler.compiler.frontend;

import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.dbsp.sqlCompiler.compiler.IErrorReporter;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.RelColumnMetadata;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTableStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.TableModifyStatement;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

/** Information used to translate INSERT or DELETE SQL statements */
class ModifyTableTranslation {
    private final TableModifyStatement statement;
    /** Result of the VALUES expression. */
    @Nullable
    private DBSPZSetExpression valuesTranslation;
    /**
     * Maps each column index to the actual destination column index.
     * This handles SQL statements such as
     * INSERT INTO t1(e,c,b,d,a) VALUES(103,102,100,101,104);
     * which specify explicitly the order of columns. */
    @Nullable
    private HashMap<Integer, Integer> columnPermutation;
    @Nullable
    DBSPTypeTuple resultType;
    private final CreateTableStatement tableDefinition;
    /** Column types of the modified table, in table order */
    private final DBSPTypeTuple tableType;

    public ModifyTableTranslation(TableModifyStatement statement,
                                  CreateTableStatement tableDefinition,
                                  @Nullable SqlNodeList columnList,
                                  TypeCompiler compiler) {
        this.statement = statement;
        this.valuesTranslation = null;
        this.columnPermutation = null;
        this.tableDefinition = tableDefinition;
        DBSPTypeTuple sourceType = tableDefinition.getRowTypeAsTuple(compiler);
        this.tableType = sourceType;
        if (columnList != null) {
            // The column list specifies an order for the columns that are assigned,
            // which may not be the order of the columns in the table.  We need to
            // compute a permutation.
            this.columnPermutation = new HashMap<>();
            int index = 0;
            DBSPType[] columnTypes = new DBSPType[columnList.size()];
            for (SqlNode node : columnList) {
                if (!(node instanceof SqlIdentifier id)) {
                    throw new UnsupportedException(statement.getCalciteObject());
                }
                int actualIndex = tableDefinition.getColumnIndex(id);
                if (actualIndex < 0) {
                    throw new CompilationError("Column " + id + " not found in table " +
                            tableDefinition, CalciteObject.create(id.getParserPosition()));
                }
                // This must be a permutation
                for (int value : this.columnPermutation.values())
                    if (value == actualIndex)
                        throw new InternalCompilerError("Not a column permutation " +
                                this.columnPermutation, statement.getCalciteObject());
                Utilities.putNew(this.columnPermutation, index, actualIndex);
                columnTypes[index] = sourceType.getFieldType(actualIndex);
                index++;
            }
            if (columnList.size() < sourceType.size())
                throw new CompilationError(statement.getSqlOperationName() + " must specify all " +
                        sourceType.size() + " columns of table " + statement.tableName.singleQuote() +
                        " when using a target column list", statement.getCalciteObject());
            this.resultType = new DBSPTypeTuple(columnTypes);
        } else {
            this.resultType = sourceType;
        }
    }

    @Nullable
    public DBSPZSetExpression getTranslation() {
        return this.valuesTranslation;
    }

    public DBSPTypeTuple getResultType() {
        return Objects.requireNonNull(this.resultType);
    }

    public SourcePositionRange getPosition() {
        return this.statement.getPosition();
    }

    /** Apply the same destination order to the row type and each row's fields. */
    private <T> T[] inTableOrder(T[] fields) {
        var permutation = Objects.requireNonNull(this.columnPermutation);
        Utilities.enforce(fields.length == permutation.size());
        T[] ordered = fields.clone();
        for (var entry : permutation.entrySet())
            ordered[entry.getValue()] = fields[entry.getKey()];
        return ordered;
    }

    DBSPZSetExpression permuteColumns(DBSPZSetExpression source) {
        if (this.columnPermutation == null)
            return source;
        var sourceType = source.getElementType().to(DBSPTypeTuple.class);
        var elementType = new DBSPTypeTuple(this.inTableOrder(sourceType.tupFields));
        DBSPZSetExpression result = DBSPZSetExpression.emptyWithElementType(elementType);
        for (var entry : source.data.entrySet()) {
            var tuple = entry.getKey().to(DBSPTupleExpression.class);
            var fields = this.inTableOrder(Objects.requireNonNull(tuple.fields));
            result.append(new DBSPTupleExpression(fields), entry.getValue());
        }
        return result;
    }

    /** Where {@code expression} holds a NULL constant that {@code type} does not allow:
     * "" for the value itself, a phrase for a nested position, null if there is none */
    @Nullable
    private static String disallowedNull(DBSPExpression expression, DBSPType type) {
        while (expression.is(DBSPCastExpression.class))
            expression = expression.to(DBSPCastExpression.class).source;
        DBSPLiteral literal = expression.as(DBSPLiteral.class);
        if (literal != null)
            return literal.isNull() && !type.mayBeNull ? "" : null;

        DBSPMapExpression map = expression.as(DBSPMapExpression.class);
        DBSPTypeMap mapType = type.as(DBSPTypeMap.class);
        if (map != null && mapType != null) {
            if (map.isNull())
                return type.mayBeNull ? null : "";
            String key = disallowedNull(Objects.requireNonNull(map.keys), mapType.getKeyType(), " as a MAP key");
            if (key != null)
                return key;
            return disallowedNull(Objects.requireNonNull(map.values), mapType.getValueType(), " as a MAP value");
        }

        DBSPArrayExpression array = expression.as(DBSPArrayExpression.class);
        DBSPTypeArray arrayType = type.as(DBSPTypeArray.class);
        if (array != null && arrayType != null) {
            if (array.isNull())
                return type.mayBeNull ? null : "";
            return disallowedNull(Objects.requireNonNull(array.data), arrayType.getElementType(), " as an ARRAY element");
        }

        DBSPBaseTupleExpression tuple = expression.as(DBSPBaseTupleExpression.class);
        DBSPTypeTupleBase tupleType = type.as(DBSPTypeTupleBase.class);
        if (tuple != null && tupleType != null) {
            if (tuple.isNull())
                return type.mayBeNull ? null : "";
            for (int i = 0; i < tupleType.size(); i++) {
                String field = disallowedNull(List.of(tuple.get(i)), tupleType.getFieldType(i), " in a ROW field");
                if (field != null)
                    return field;
            }
        }
        return null;
    }

    /** Like {@link #disallowedNull(DBSPExpression, DBSPType)} for each of {@code elements};
     * {@code position} names an element that is itself a disallowed NULL */
    @Nullable
    private static String disallowedNull(List<DBSPExpression> elements, DBSPType type, String position) {
        for (DBSPExpression element : elements) {
            String found = disallowedNull(element, type);
            if (found != null)
                return found.isEmpty() ? position : found;
        }
        return null;
    }

    /** Report an error if a row holds a NULL constant where the table type does not allow it.
     * @param rows Rows in table column order.
     * @return true if an error was reported */
    boolean reportDisallowedNull(DBSPZSetExpression rows, IErrorReporter reporter) {
        List<RelColumnMetadata> columns = this.tableDefinition.getColumns();
        for (DBSPExpression row : rows.data.keySet()) {
            DBSPTupleExpression tuple = row.to(DBSPTupleExpression.class);
            for (int i = 0; i < this.tableType.size(); i++) {
                String found = disallowedNull(tuple.get(i), this.tableType.getFieldType(i));
                if (found == null)
                    continue;
                reporter.reportError(this.getPosition(), "Illegal value",
                        "Column " + columns.get(i).getName().singleQuote() + " of table " +
                                this.statement.tableName.singleQuote() + " does not allow NULL" + found);
                return true;
            }
        }
        return false;
    }

    public void setResult(DBSPZSetExpression literal) {
        if (this.valuesTranslation != null)
            throw new InternalCompilerError("Overwriting logical value translation", CalciteObject.EMPTY);
        this.valuesTranslation = literal;
    }
}
