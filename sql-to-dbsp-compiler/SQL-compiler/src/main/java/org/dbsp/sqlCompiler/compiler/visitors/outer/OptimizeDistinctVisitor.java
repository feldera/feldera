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

package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.*;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.PositiveAnalysis;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.List;

public class OptimizeDistinctVisitor extends CircuitCloneVisitor {
    final MultisetAnalysis multisets;
    final PositiveAnalysis positive;

    public OptimizeDistinctVisitor(DBSPCompiler compiler, MultisetAnalysis multisets, PositiveAnalysis positive) {
        super(compiler, false);
        this.multisets = multisets;
        this.positive = positive;
    }

    /** True if {@code port} is produced by a distinct whose input has only positive weights */
    boolean isDistinctOfPositive(OutputPort port) {
        return port.node().is(DBSPStreamDistinctOperator.class)
                && this.positive.isDefinitelyPositive(port.node().inputs.get(0));
    }

    /** Adds {@code operator} to the new circuit, and to the analysis, which has only visited the
     * operators of the old circuit. */
    @Override
    protected void addOperator(DBSPOperator operator) {
        super.addOperator(operator);
        operator.accept(this.positive);
    }

    @Override
    public void postorder(DBSPStreamDistinctOperator distinct) {
        // distinct (distinct) = distinct
        OutputPort input = this.mapped(distinct.input());
        if (input.node().is(DBSPStreamDistinctOperator.class) ||
            input.node().is(DBSPDistinctOperator.class) ||
            !this.multisets.isMultiset(input)) {
            this.map(distinct.outputPort(), input, false);
            return;
        } else if (input.node().is(DBSPPositiveOperator.class)) {
            // distinct(positive(x)) = distinct(x)
            DBSPSimpleOperator newDistinct = distinct
                    .withInputs(Linq.list(input.simpleNode().inputs.get(0)), false)
                    .to(DBSPSimpleOperator.class);
            this.map(distinct, newDistinct);
            return;
        } else if (input.node().is(DBSPStreamJoinOperator.class) ||
            input.node().is(DBSPMapOperator.class) ||
            input.node().is(DBSPSumOperator.class) ||
            input.node().is(DBSPAtomicSumOperator.class)) {
            // distinct(map(distinct(x))) = distinct(map(x)) only if x has no negative weights
            if (Linq.all(input.node().inputs, this::isDistinctOfPositive)) {
                List<OutputPort> newInputs = Linq.map(input.node().inputs, i -> i.node().inputs.get(0));
                DBSPSimpleOperator newInput = input.simpleNode()
                        .withInputs(newInputs, false)
                        .to(DBSPSimpleOperator.class);
                this.addOperator(newInput);
                DBSPSimpleOperator newDistinct = distinct
                        .withInputs(Linq.list(newInput.outputPort()), false)
                        .to(DBSPSimpleOperator.class);
                this.map(distinct, newDistinct);
                return;
            }
        }
        super.postorder(distinct);
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        OutputPort input = this.mapped(operator.input());
        if (input.node().is(DBSPPositiveOperator.class)
            || input.node().is(DBSPStreamDistinctOperator.class)) {
            // positive(distinct(x)) = distinct(x), whose weights are all 1;
            // positive(positive(x)) = positive(x)
            this.map(operator.outputPort(), input, false);
            return;
        }
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPDistinctOperator distinct) {
        // The rewrites of this visitor hold for collections; a DBSPDistinctOperator consumes deltas
        Utilities.enforce(false,
                () -> "OptimizeDistinctVisitor applies to circuits without incremental distinct operators");
    }

    public void postorder(DBSPFilterOperator filter) {
        OutputPort input = this.mapped(filter.input());
        // filter(distinct(x)) = distinct(filter(x)); if x has negative weights, the second form
        // evaluates the condition on rows that are not in the result of the distinct
        if (this.isDistinctOfPositive(input)) {
            DBSPSimpleOperator newFilter = filter
                    .withInputs(input.node().inputs, false)
                    .to(DBSPSimpleOperator.class);
            this.addOperator(newFilter);
            DBSPSimpleOperator result = input.simpleNode()
                    .withInputs(Linq.list(newFilter.outputPort()), false)
                    .to(DBSPSimpleOperator.class);
            this.map(filter, result);
        } else {
            super.postorder(filter);
        }
    }

    public void postorder(DBSPStreamJoinOperator join) {
        OutputPort left = this.mapped(join.left());
        OutputPort right = this.mapped(join.right());
        // join(distinct(l), distinct(r)) = distinct(join(l, r)) only if l and r have no negative weights
        if (this.isDistinctOfPositive(left) && this.isDistinctOfPositive(right)) {
            OutputPort newLeft = left.node().inputs.get(0);
            OutputPort newRight = right.node().inputs.get(0);
            DBSPSimpleOperator result = join.withInputs(Linq.list(newLeft, newRight), false)
                    .to(DBSPSimpleOperator.class);
            this.addOperator(result);
            DBSPSimpleOperator distinct = new DBSPStreamDistinctOperator(join.getRelNode(), result.outputPort());
            this.map(join, distinct);
            return;
        }
        super.postorder(join);
    }
}
