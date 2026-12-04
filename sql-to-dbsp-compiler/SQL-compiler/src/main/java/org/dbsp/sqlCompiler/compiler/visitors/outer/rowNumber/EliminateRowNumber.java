package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Conditional;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.KeyAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullColumns;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Column;

/** Replaces the row numbers of a ROW_NUMBER() OVER () query (empty partition key)
 * by a key column of the input collection when these row numbers are
 * only used as abstract "keys" to keep track of row identity.
 *
 * <p>Example: the rows of {@code t} whose array has a positive element.
 * <pre>
 * CREATE TABLE t(id BIGINT NOT NULL PRIMARY KEY, a INT ARRAY);
 * CREATE LOCAL VIEW numbered AS SELECT *, ROW_NUMBER() OVER () AS rn FROM t;
 * CREATE VIEW result AS SELECT id FROM numbered
 *     WHERE rn IN (SELECT rn FROM numbered CROSS JOIN UNNEST(a) AS u(e) WHERE e > 0);
 * </pre>
 * The window has no PARTITION BY, so it gives a different number to each row of {@code t}:
 * {@code rn} is a key of {@code numbered}.  Column {@code id} is a key of {@code numbered} too.
 * Two rows thus have the same {@code id} exactly when they have the same {@code rn}.
 *
 * <p>View {@code result} only compares {@code rn} for equality, with the {@code rn} of the same
 * ROW_NUMBER ({@code rn IN ...}), and it does not contain {@code rn}.
 * Column {@code id} never holds NULL and has the type of {@code rn}.  View {@code result} thus has
 * the same contents when {@code rn} holds the values of {@code id}.
 *
 * <p>The plan of {@code numbered}:
 * <pre>
 *          Before                           After
 *
 *             t                               t
 *             |                               |
 *         map_index                       map_index
 *             |                               |
 *       differentiate                   differentiate
 *             |                               |
 *        row_number                  map_index(rn = id)
 *             |                               |
 *         integrate                       integrate
 *             |                               |
 *    numbered(id, a, rn)             numbered(id, a, rn)
 *             |                               |
 *            ...                             ...
 * </pre> */
public class EliminateRowNumber extends Passes {
    public final RowNumberTypes types;

    /** Each row number operator that {@link RowNumberTypes} found is replaced by
     * a map_index operator. */
    static class Replace extends CircuitCloneVisitor {
        private final RowNumberTypes types;

        Replace(DBSPCompiler compiler, RowNumberTypes types) {
            super(compiler, false);
            this.types = types;
        }

        @Override
        public void postorder(DBSPRowNumberOperator operator) {
            Column key = this.types.keyColumns.get(operator);
            if (key == null) {
                super.postorder(operator);
                return;
            }
            DBSPVariablePath row = operator.input().getOutputIndexedZSetType().getKVRefType().var();
            // The key column has the type of the numbers and never holds NULL
            DBSPExpression number = row.field(1).deref().field(key.field())
                    .unwrapIfNullable(operator.getNode(), "The key of a numbered row is NULL");
            // The map_index takes the place of the row number operator, between the differentiator
            // and the integrator
            this.map(operator, RemoveUnusedRowNumbers.mapIndex(
                    this.compiler(), operator, row, number, this.mapped(operator.input())));
        }
    }

    /** Finds whether a circuit has a ROW_NUMBER() OVER (). */
    static class ContainsRowNumber extends CircuitVisitor {
        private boolean found = false;

        ContainsRowNumber(DBSPCompiler compiler) {
            super(compiler);
        }

        boolean found() {
            return this.found;
        }

        @Override
        public Token startVisit(IDBSPOuterNode node) {
            this.found = false;
            return super.startVisit(node);
        }

        /** Skips the other operators once a ROW_NUMBER() OVER () is found. */
        @Override
        public VisitDecision preorder(DBSPOperator operator) {
            return this.found ? VisitDecision.STOP : VisitDecision.CONTINUE;
        }

        @Override
        public void postorder(DBSPRowNumberOperator operator) {
            this.found = FindRowNumberKeys.withoutPartitions(operator);
        }
    }

    public EliminateRowNumber(DBSPCompiler compiler) {
        super("EliminateRowNumber", compiler);
        KeyAnalysis keys = new KeyAnalysis(compiler);
        NonNullColumns nonNull = new NonNullColumns(compiler);
        // The row_number operators whose input collection has a key column that never holds NULL
        FindRowNumberKeys numbered = new FindRowNumberKeys(compiler, keys, nonNull);
        // Among these, the operators whose numbers the plan only copies and compares for equality
        this.types = new RowNumberTypes(compiler, numbered);
        // The analyses run only on a circuit with a ROW_NUMBER() OVER ()
        ContainsRowNumber contains = new ContainsRowNumber(compiler);
        this.add(contains);
        this.add(new Conditional(compiler, keys, contains::found));
        this.add(new Conditional(compiler, nonNull, contains::found));
        this.add(new Conditional(compiler, numbered, contains::found));
        this.add(new Conditional(compiler, this.types, contains::found));
        this.add(new Conditional(compiler, new Replace(compiler, this.types), contains::found));
    }
}
