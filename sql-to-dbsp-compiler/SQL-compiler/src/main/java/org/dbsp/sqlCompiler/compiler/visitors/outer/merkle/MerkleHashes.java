package org.dbsp.sqlCompiler.compiler.visitors.outer.merkle;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Repeat;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;

import java.util.HashMap;
import java.util.Map;

/** Compute the Merkle hashes of all operators and store them as {@link OperatorHash} annotations.
 * The global hashes are the persistent ids; the local hashes name the generated code.
 * Merges the operators that have the same global hash. */
public class MerkleHashes extends Passes {
    /** Computes the global hash of each operator.
     * Delta operators and the operators that GC operators read first get a prefix that their global hash includes. */
    static class GlobalHashes extends Passes {
        /** Maps an operator to a prefix that its global hash includes */
        final Map<DBSPOperator, String> prefixes = new HashMap<>();
        final MultisetAnalysis multisets;
        final MerkleOuter hashes;

        GlobalHashes(DBSPCompiler compiler) {
            super("GlobalHashes", compiler);
            this.multisets = new MultisetAnalysis(compiler);
            this.add(this.multisets);
            MerkleOuter unprefixed = new MerkleOuter(compiler, this.multisets, true);
            this.add(unprefixed);
            this.add(new DeltaHashPrefixes(compiler, unprefixed, this.prefixes));
            this.add(new GcHashPrefixes(compiler, unprefixed, this.prefixes));
            this.hashes = new MerkleOuter(
                    compiler, this.multisets, true, MerkleOuter.RECURSIVE_STATE_VERSION, this.prefixes);
            this.add(this.hashes);
        }

        @Override
        public DBSPCircuit apply(DBSPCircuit circuit) {
            this.prefixes.clear();
            return super.apply(circuit);
        }
    }

    public MerkleHashes(DBSPCompiler compiler) {
        super("MerkleHashes", compiler);
        GlobalHashes global = new GlobalHashes(compiler);
        // The last round merges nothing, so its hashes are the hashes of the final circuit
        this.add(new Repeat(compiler, new Passes("HashAndMerge", compiler,
                global, new CSEByMerkleHash(compiler, global.hashes))));
        this.add(new SetOperatorHashes(compiler, global.hashes));
        this.add(new CheckPersistentIds(compiler));
        MerkleOuter local = new MerkleOuter(compiler, global.multisets, false);
        this.add(local);
        this.add(new SetOperatorHashes(compiler, local));
    }
}
