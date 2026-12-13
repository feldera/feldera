package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.InputColumnMetadata;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.sqlCompiler.ir.statement.DBSPItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Removes from {@link DBSPCircuit#declarationMap} the functions with a body that the circuit
 * does not use. */
public class RemoveUnusedFunctions implements CircuitTransform {
    final DBSPCompiler compiler;

    public RemoveUnusedFunctions(DBSPCompiler compiler) {
        this.compiler = compiler;
    }

    /** True for a function with a body. */
    static boolean removable(DBSPItem item) {
        DBSPFunctionItem function = item.as(DBSPFunctionItem.class);
        return function != null && function.function.body != null;
    }

    /** Collects the removable declarations that {@link DBSPPathExpression} nodes name. */
    static class FindUses extends InnerVisitor {
        /** Key: declaration name; value: the declaration. */
        final Map<String, DBSPDeclaration> declarations;
        /** Names of the removable declarations found */
        final Set<String> used = new HashSet<>();
        /** Declarations found whose items FindUses did not visit yet */
        final List<DBSPDeclaration> pending = new ArrayList<>();

        FindUses(DBSPCompiler compiler, Map<String, DBSPDeclaration> declarations) {
            super(compiler);
            this.declarations = declarations;
        }

        @Override
        public VisitDecision preorder(DBSPType type) {
            // Types name only structs and comparators
            return VisitDecision.STOP;
        }

        @Override
        public VisitDecision preorder(DBSPPathExpression expression) {
            DBSPDeclaration declaration = this.declarations.get(expression.path.asString());
            if (declaration != null && removable(declaration.item) && this.used.add(declaration.getName()))
                this.pending.add(declaration);
            return VisitDecision.STOP;
        }
    }

    @Override
    public DBSPCircuit apply(DBSPCircuit circuit) {
        FindUses uses = new FindUses(this.compiler, circuit.declarationMap);
        uses.getCircuitVisitor(false).apply(circuit);
        // The input tables hold DEFAULT and LATENESS expressions outside the operators
        for (IInputOperator input : circuit.sourceOperators.values()) {
            for (InputColumnMetadata column : input.getMetadata().getColumns()) {
                if (column.defaultValue != null)
                    uses.apply(column.defaultValue);
                if (column.lateness != null)
                    uses.apply(column.lateness);
            }
        }
        for (DBSPDeclaration declaration : circuit.declarations)
            if (!removable(declaration.item))
                uses.apply(declaration.item);
        while (!uses.pending.isEmpty())
            uses.apply(Utilities.removeLast(uses.pending).item);

        List<DBSPDeclaration> kept = Linq.where(circuit.declarations,
                declaration -> !removable(declaration.item) || uses.used.contains(declaration.getName()));
        if (kept.size() == circuit.declarations.size())
            return circuit;
        DBSPCircuit result = new DBSPCircuit(circuit.metadata, circuit.incremental);
        result.setName(circuit.name);
        for (DBSPDeclaration declaration : kept)
            result.addDeclaration(declaration);
        for (DBSPOperator operator : circuit.allOperators)
            result.addOperator(operator);
        return result;
    }

    @Override
    public String getName() {
        return "RemoveUnusedFunctions";
    }
}
