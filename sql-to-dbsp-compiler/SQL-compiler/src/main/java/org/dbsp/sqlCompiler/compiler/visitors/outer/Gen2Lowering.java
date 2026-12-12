package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.merkle.CheckPersistentIds;

/** Replaces operators with the primitives that the Gen-2 engine runs, removes the operators
 * that the primitives leave without consumers, merges the primitives that compute the same
 * stream, names the streams again, and checks the stream kinds and that the persistent ids
 * are still unique.  The Gen-2 backend applies it to the optimized circuit. */
public class Gen2Lowering extends Passes {
    public Gen2Lowering(DBSPCompiler compiler) {
        super("Gen2Lowering", compiler);
        // A lowering can produce operators that the next application lowers
        this.add(new Repeat(compiler, new LowerToPrimitives(compiler)));
        this.add(new DeadCode(compiler, true));
        this.add(new CSE(compiler));
        this.add(new CompactNames(compiler));
        this.add(new ValidateStreamKinds(compiler));
        this.add(new CheckPersistentIds(compiler, false));
    }
}
