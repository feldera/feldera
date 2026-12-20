package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.PositiveAnalysis;

/** Removes the distinct operators of a non-incremental circuit that do not change its result,
 * and moves distinct operators after filters and joins. */
public class OptimizeDistinct extends Passes {
    public OptimizeDistinct(DBSPCompiler compiler) {
        super("OptimizeDistinct", compiler);
        MultisetAnalysis multisets = new MultisetAnalysis(compiler);
        PositiveAnalysis positive = new PositiveAnalysis(compiler);
        this.add(multisets);
        this.add(positive);
        this.add(new OptimizeDistinctVisitor(compiler, multisets, positive));
    }
}
