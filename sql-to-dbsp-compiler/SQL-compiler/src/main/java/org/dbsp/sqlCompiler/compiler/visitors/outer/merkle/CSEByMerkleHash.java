package org.dbsp.sqlCompiler.compiler.visitors.outer.merkle;

import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CSE;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitGraphs;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Graph;
import org.dbsp.sqlCompiler.compiler.visitors.outer.MergeRecursiveOutputs;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.util.Utilities;

import java.util.HashMap;
import java.util.Map;

/** Merge the operators that have the same global hash and differ only in the IR of their functions.
 *
 * <p>The hash covers the Rust code of the function, so these operators compute the same result.  The IR
 * of two functions with the same Rust code can differ in the types: CHAR(1), VARCHAR(5), and VARCHAR are
 * all SqlString.
 *
 * <p>Operators with the same hash that differ in anything else remain, and {@link CheckPersistentIds}
 * reports them: the hash does not cover the difference. */
public class CSEByMerkleHash extends Passes {
    CSEByMerkleHash(DBSPCompiler compiler, MerkleOuter hashes) {
        super("CSEByMerkleHash", compiler);
        // Maps each operator to its canonical representative
        Map<DBSPOperator, DBSPOperator> canonical = new HashMap<>();
        Graph graph = new Graph(compiler);
        this.add(graph);
        this.add(new FindEqualHashes(compiler, graph.graphs, canonical, hashes));
        this.add(new CSE.RemoveCSE(compiler, canonical));
        this.add(new MergeRecursiveOutputs(compiler));
    }

    static class FindEqualHashes extends CSE.FindCSE {
        final MerkleOuter hashes;

        FindEqualHashes(DBSPCompiler compiler, CircuitGraphs graphs,
                        Map<DBSPOperator, DBSPOperator> canonical, MerkleOuter hashes) {
            super(compiler, graphs, canonical);
            this.hashes = hashes;
        }

        @Override
        protected boolean equivalent(DBSPOperator candidate, DBSPOperator operator, DBSPOperator afterRemoveCSE) {
            if (!Utilities.getExists(this.hashes.operatorHash, candidate)
                    .equals(Utilities.getExists(this.hashes.operatorHash, operator)))
                return false;
            DBSPSimpleOperator left = candidate.as(DBSPSimpleOperator.class);
            DBSPSimpleOperator right = afterRemoveCSE.as(DBSPSimpleOperator.class);
            if (left == null || right == null || left.getClass() != right.getClass()
                    || !left.outputType.sameType(right.outputType))
                return candidate.equivalent(afterRemoveCSE);
            return left.equivalent(right.withFunction(left.function, left.outputType));
        }
    }
}
