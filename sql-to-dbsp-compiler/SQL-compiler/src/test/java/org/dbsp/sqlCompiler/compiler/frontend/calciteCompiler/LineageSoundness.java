package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.rel.RelRoot;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.junit.Assert;

import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Checks the lineage of a program against the {@link Liveness} oracle. */
public class LineageSoundness {
    /** Fails if, for a view of the program, a live upstream column is not a column source or a row
     * source of the view, or a relation in "row_only_reads" has a live column. */
    public static void assertSound(DBSPCompiler compiler) {
        DataLineage lineage = compiler.getDataLineage();
        DataLineage.Lineage result = lineage.analyzeAll();
        for (DataLineage.Relation relation: List.copyOf(lineage.relations)) {
            if (relation.view() == null)
                continue;
            Liveness liveness = new Liveness(lineage);
            RelRoot root = relation.view().getRoot();
            BitSet liveFields = new BitSet();
            for (var field: root.fields)
                liveFields.set(field.getKey());
            liveness.visit(root.rel, liveFields);

            Set<Long> sources = new HashSet<>(result.rows().get(relation.index()).byColumn.keySet());
            for (DataLineage.Sources column: result.columns().get(relation.index()))
                sources.addAll(column.byColumn.keySet());
            Set<String> missing = new TreeSet<>();
            for (long column: liveness.live)
                if (!sources.contains(column))
                    missing.add(name(lineage, column));
            Assert.assertTrue("View " + relation.name() + ": live columns with no source " + missing,
                    missing.isEmpty());

            for (int[] pair: result.rowOnlyReads()) {
                if (pair[0] != relation.index())
                    continue;
                for (long column: liveness.live)
                    Assert.assertNotEquals("View " + relation.name() + ": row-only read of a live column "
                            + name(lineage, column), pair[1], DataLineage.relationOf(column));
            }
        }
    }

    static String name(DataLineage lineage, long column) {
        DataLineage.Relation relation = lineage.relations.get(DataLineage.relationOf(column));
        return relation.name() + "." + relation.columns().get(DataLineage.columnOf(column));
    }
}
