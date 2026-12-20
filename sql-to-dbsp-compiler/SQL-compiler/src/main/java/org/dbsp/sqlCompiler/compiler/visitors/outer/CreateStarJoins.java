package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Expensive;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.ShareOutputIntegrators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.KeyAnalysis;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Replaces a tree of joins on the same key by one {@link DBSPStarJoinOperator}, or by one
 * {@link DBSPStarJoinIndexOperator} when the root join produces an indexed Z-set.  The pass runs after
 * incrementalization: it replaces {@link DBSPJoinOperator} and {@link DBSPJoinIndexOperator}, which
 * read and produce changes, as star joins do.
 *
 * <p>Example: a, b and c are indexed by the same key k.
 * <pre>
 * ab = join(a, b)       |k, va, vb| Tup3::new(*k, (*va).x, (*vb).y)
 * f  = filter(ab)       |r| (*r).1 + (*r).2 > 10
 * i  = map_index(f)     |r| ((*r).0, Tup2::new((*r).1, (*r).2))
 * v  = join(i, c)       |k, vi, vc| Tup3::new((*vi).0, (*vi).1, (*vc).z)
 * </pre>
 * becomes
 * <pre>
 * v  = inner_star_join_flatmap(a, b, c)
 *        row:     |k, va, vb, vc| Tup4::new(*k, *va, *vb, *vc)
 *        filter:  |r| (*r).1.x + (*r).2.y > 10
 *        map:     |r| Tup3::new((*r).1.x, (*r).2.y, (*r).3.z)
 * </pre>
 *
 * <p>Between a join of the tree and each of its inputs there is a chain of single-consumer maps, index
 * maps and filters, like f and i above.  The chain starts at another join of the tree, at an operator
 * that keeps the integral of its output, such as an aggregate, or at an input of the star join.  The
 * pass evaluates each chain on the key and the values of the star join inputs; the key that the chain
 * computes must be the key of those inputs, maybe with some fields cast to types that differ only in
 * nullability.  The filters move after the star join, which becomes a {@link DBSPStarJoinFilterMapOperator};
 * this needs a root join that produces a Z-set, and inputs for which the join key is a key. */
public class CreateStarJoins extends Passes {
    public CreateStarJoins(DBSPCompiler compiler) {
        super("CreateStarJoins", compiler);
        Graph g = new Graph(compiler);
        this.add(g);
        KeyAnalysis keys = new KeyAnalysis(compiler);
        this.add(keys);
        FindJoinTrees fjt = new FindJoinTrees(compiler, g.graphs, keys);
        this.add(fjt);
        this.add(new ReplaceStarJoins(compiler, fjt.joinTrees));
    }

    /** Fresh variables for the parameters of a star join that reads {@code inputs}, which all have the same
     * key type: a reference to a key, then a reference to a value of each input */
    static DBSPVariablePath[] freshStarJoinVariables(List<OutputPort> inputs) {
        DBSPVariablePath[] result = new DBSPVariablePath[inputs.size() + 1];
        result[0] = inputs.get(0).getOutputIndexedZSetType().keyType.ref().var();
        for (int i = 0; i < inputs.size(); i++)
            result[i + 1] = inputs.get(i).getOutputIndexedZSetType().elementType.ref().var();
        return result;
    }

    /**
     * An abstract representation of the result computed by a star join over {@code inputs}: for each choice
     * of one element (k, vi) of each input i, all with the same key k, that satisfies {@code filter}, the
     * collection holds {@code function(k, v1, ..., vn)}.
     *
     * @param inputs   Star join inputs; all have the same key type K, and input i has values of type Vi.
     * @param function {@code |k: &K, v1: &V1, ..., vn: &Vn| -> E}: the element of the collection, a row of a
     *                 Z-set or a pair (key, value) of an indexed Z-set.
     * @param filter   {@code |k: &K, v1: &V1, ..., vn: &Vn| -> bool}: true for the choices that produce an
     *                 element; null if it is always true.
     * @param tree     The join tree whose output the collection reads; null if it reads no join tree.
     */
    record StarJoinResult(List<OutputPort> inputs, DBSPClosureExpression function,
                          @Nullable DBSPClosureExpression filter, @Nullable JoinTree tree) {
        StarJoinResult {
            Utilities.enforce(function.parameters.length == inputs.size() + 1);
        }

        /** The result of a star join over the single input {@code input}: the elements of {@code input},
         * unchanged */
        static StarJoinResult ofInput(OutputPort input) {
            DBSPVariablePath[] params = freshStarJoinVariables(List.of(input));
            DBSPClosureExpression function = new DBSPRawTupleExpression(params[0].deref(), params[1].deref())
                    .closure(params);
            return new StarJoinResult(List.of(input), function, null, null);
        }

        DBSPType keyType() {
            return this.inputs.get(0).getOutputIndexedZSetType().keyType;
        }

        /** The closure that applies {@code function} to the fields of a value of type {@code rowType} */
        private static DBSPClosureExpression onFields(
                DBSPCompiler compiler, DBSPClosureExpression function, DBSPType rowType) {
            DBSPVariablePath var = rowType.ref().var();
            DBSPExpression[] fields = new DBSPExpression[function.parameters.length];
            for (int i = 0; i < fields.length; i++)
                fields[i] = var.deref().field(i).borrow();
            return function.call(fields).reduce(compiler).closure(var);
        }

        /** The operator that computes this result, with output type {@code outputType}.  The operator reads
         * {@code inputs}, which replace the inputs of this result in the circuit that contains the operator. */
        DBSPSimpleOperator build(
                DBSPCompiler compiler, CalciteRelNode node, DBSPType outputType, List<OutputPort> inputs) {
            if (this.filter != null) {
                Utilities.enforce(outputType.is(DBSPTypeZSet.class));
                // The star join computes the row (key, value of each input); the filter and the map read the row
                DBSPVariablePath[] params = freshStarJoinVariables(this.inputs);
                DBSPClosureExpression row = new DBSPTupleExpression(
                        Linq.map(params, p -> p.deref().applyCloneIfNeeded(), DBSPExpression.class))
                        .closure(params);
                DBSPClosureExpression filter = onFields(compiler, this.filter, row.getResultType());
                DBSPClosureExpression map = onFields(compiler, this.function, row.getResultType());
                return new DBSPStarJoinFilterMapOperator(node, outputType, row, filter, map, inputs);
            }
            if (outputType.is(DBSPTypeIndexedZSet.class))
                return new DBSPStarJoinIndexOperator(node, outputType, this.function, inputs);
            return new DBSPStarJoinOperator(node, outputType, this.function, inputs);
        }
    }

    /**
     * A tree of joins that a star join can compute.
     *
     * @param root   Join operator at the root.
     * @param result The output of the root, as the result of a star join over the inputs of the tree.
     */
    record JoinTree(DBSPJoinBaseOperator root, StarJoinResult result) {
        JoinTree {
            // A tree with a filter becomes a filter-map star join, which produces a Z-set
            Utilities.enforce(result.filter == null || root.is(DBSPJoinOperator.class));
        }

        @Override
        public String toString() {
            return "root=" + this.root + ", inputs=" + this.result.inputs;
        }

        int size() {
            return this.result.inputs.size() - 1;
        }

        /** Create the JoinTree of {@code root}, whose inputs are computed by {@code left} and {@code right} */
        static JoinTree create(
                DBSPCompiler compiler, DBSPJoinBaseOperator root, StarJoinResult left, StarJoinResult right) {
            Utilities.enforce(left.keyType().sameType(right.keyType()));
            List<OutputPort> inputs = new ArrayList<>(left.inputs);
            inputs.addAll(right.inputs);
            DBSPVariablePath[] params = freshStarJoinVariables(inputs);
            // Each collection reads the key and the values of its own inputs
            DBSPExpression[] leftArgs = new DBSPExpression[left.inputs.size() + 1];
            System.arraycopy(params, 0, leftArgs, 0, leftArgs.length);
            DBSPExpression[] rightArgs = new DBSPExpression[right.inputs.size() + 1];
            rightArgs[0] = params[0];
            System.arraycopy(params, leftArgs.length, rightArgs, 1, right.inputs.size());

            DBSPExpression leftElement = left.function.call(leftArgs).reduce(compiler);
            DBSPExpression rightElement = right.function.call(rightArgs).reduce(compiler);
            // Both collections compute the same join key from the key of the inputs
            DBSPExpression output = root.getClosureFunction().call(
                    leftElement.field(0).borrow(), leftElement.field(1).borrow(), rightElement.field(1).borrow());
            DBSPClosureExpression closure = output.reduce(compiler).closure(params);

            List<DBSPExpression> predicates = new ArrayList<>();
            if (left.filter != null)
                predicates.add(left.filter.call(leftArgs).reduce(compiler));
            if (right.filter != null)
                predicates.add(right.filter.call(rightArgs).reduce(compiler));
            DBSPClosureExpression filter = predicates.isEmpty() ? null :
                    ExpressionCompiler.conjunction(predicates).closure(params);
            return new JoinTree(root, new StarJoinResult(inputs, closure, filter, null));
        }
    }

    /**
     * Single-consumer filters, cheap maps and index maps that compute a join input from {@code top}.
     *
     * @param top       Output that the first operator reads; the join input when there are no operators.
     * @param operators The operators, in order from {@code top} to the join input.
     */
    record Chain(OutputPort top, List<DBSPSimpleOperator> operators) {
        /** True if {@code operator} can be an operator of a chain: a filter, or a map or index map
         * whose function is cheap */
        static boolean isLink(DBSPCompiler compiler, DBSPSimpleOperator operator) {
            if (operator.is(DBSPFilterOperator.class))
                return true;
            // Each use of a field computed by a map repeats its expression
            return (operator.is(DBSPMapOperator.class) || operator.is(DBSPMapIndexOperator.class)) &&
                    !Expensive.isExpensive(compiler, operator.getFunction());
        }

        /** The longest chain that computes {@code input} */
        static Chain ending(DBSPCompiler compiler, CircuitGraph graph, OutputPort input) {
            List<DBSPSimpleOperator> operators = new ArrayList<>();
            OutputPort port = input;
            while (port.isSimpleNode() && graph.getFanout(port.node()) == 1 && isLink(compiler, port.simpleNode())) {
                operators.add(0, port.simpleNode());
                port = port.simpleNode().inputs.get(0);
            }
            return new Chain(port, operators);
        }

        /** True if {@code key} is the key that {@code params[0]} refers to, with some fields cast
         * to types that differ only in nullability.  The key may read all {@code params}. */
        private static boolean isKeyUpToNullability(DBSPExpression key, DBSPVariablePath[] params) {
            DBSPVariablePath var = params[0];
            if (EquivalenceContext.equiv(key.closure(params), var.deref().applyCloneIfNeeded().closure(params)))
                return true;
            DBSPTupleExpression tuple = key.as(DBSPTupleExpression.class);
            DBSPTypeTuple keyType = var.getType().deref().as(DBSPTypeTuple.class);
            if (tuple == null || keyType == null || tuple.getType().mayBeNull || tuple.size() != keyType.size())
                return false;
            for (int i = 0; i < tuple.size(); i++) {
                DBSPExpression field = tuple.get(i);
                // Such a cast returns its source, or fails when the source is NULL
                while (field.is(DBSPCastExpression.class)) {
                    DBSPCastExpression cast = field.to(DBSPCastExpression.class);
                    if (cast.safe != DBSPCastExpression.CastType.SqlUnsafe ||
                            !cast.getType().sameTypeIgnoringNullability(cast.source.getType()))
                        return false;
                    field = cast.source;
                }
                DBSPExpression keyField = var.deref().field(i).applyCloneIfNeeded();
                if (!EquivalenceContext.equiv(field.closure(params), keyField.closure(params)))
                    return false;
            }
            return true;
        }

        /** The result of a star join over the inputs of {@code start} that computes {@code start} followed by
         * this chain: its function applies the maps of the chain after the function of {@code start}, and its
         * filter also checks the filters of the chain.  Null if no star join over these inputs can compute it. */
        @Nullable
        StarJoinResult tryApplyAfter(DBSPCompiler compiler, StarJoinResult start) {
            DBSPVariablePath[] params = freshStarJoinVariables(start.inputs);
            DBSPExpression element = start.function.call(params).reduce(compiler);
            List<DBSPExpression> predicates = new ArrayList<>();
            if (start.filter != null)
                predicates.add(start.filter.call(params).reduce(compiler));
            for (DBSPSimpleOperator operator: this.operators) {
                DBSPExpression result = operator.getClosureFunction().callOnElement(element).reduce(compiler);
                if (operator.is(DBSPFilterOperator.class))
                    predicates.add(result);
                else
                    element = result;
            }
            DBSPExpression key = element.field(0).reduce(compiler);
            if (!isKeyUpToNullability(key, params))
                return null;
            DBSPExpression value = element.field(1).reduce(compiler);
            DBSPClosureExpression function = new DBSPRawTupleExpression(key, value).closure(params);
            DBSPClosureExpression filter = predicates.isEmpty() ? null :
                    ExpressionCompiler.conjunction(predicates).closure(params);
            return new StarJoinResult(start.inputs, function, filter, start.tree);
        }
    }

    static class JoinTrees {
        /** Maps each join operator to the largest join tree rooted there. */
        final Map<DBSPJoinBaseOperator, JoinTree> treeByRoot;
        /** The set of join operators which have a join tree but are not a child of another join tree */
        final Set<DBSPJoinBaseOperator> maximalJoinRoots;

        JoinTrees() {
            this.treeByRoot = new HashMap<>();
            this.maximalJoinRoots = new HashSet<>();
        }

        boolean isMaximal(DBSPJoinBaseOperator join) {
            return this.maximalJoinRoots.contains(join);
        }

        @Nullable JoinTree get(DBSPSimpleOperator root) {
            return this.treeByRoot.get(root);
        }
    }

    static class FindJoinTrees extends CircuitWithGraphsVisitor {
        final JoinTrees joinTrees;
        final KeyAnalysis keys;

        public FindJoinTrees(DBSPCompiler compiler, CircuitGraphs graphs, KeyAnalysis keys) {
            super(compiler, graphs);
            this.joinTrees = new JoinTrees();
            this.keys = keys;
        }

        @Override
        public VisitDecision preorder(DBSPNestedOperator operator) {
            // Do not look inside nested operators
            return VisitDecision.STOP;
        }

        /** Input {@code input} of {@code join}, as the result of a star join */
        StarJoinResult asStarJoinResult(DBSPJoinBaseOperator join, int input) {
            OutputPort port = join.inputs.get(input);
            StarJoinResult direct = StarJoinResult.ofInput(port);
            CircuitGraph graph = this.getGraph();
            Chain chain = Chain.ending(this.compiler, graph, port);
            OutputPort top = chain.top();
            if (!top.isSimpleNode())
                return direct;

            StarJoinResult result = null;
            JoinTree tree = this.joinTrees.get(top.simpleNode());
            if (tree != null) {
                if (graph.getFanout(top.node()) == 1)
                    result = chain.tryApplyAfter(this.compiler,
                            new StarJoinResult(tree.result.inputs, tree.result.function, tree.result.filter, tree));
            } else if (!chain.operators().isEmpty() && ShareOutputIntegrators.sharesOutputIntegrator(top.node())) {
                // The star join shares the integral that the producer keeps of its output
                result = chain.tryApplyAfter(this.compiler, StarJoinResult.ofInput(top));
            }
            if (result == null)
                return direct;
            // A tree with a filter becomes a filter-map star join, which produces a Z-set: its root join
            // must also produce a Z-set
            if (result.filter != null && !join.is(DBSPJoinOperator.class))
                return direct;
            return result;
        }

        /** True if the join key is a key of each input of {@code collections} */
        boolean joinKeyIsKey(StarJoinResult... collections) {
            for (StarJoinResult collection: collections)
                for (OutputPort input: collection.inputs)
                    if (!this.keys.getKeys(input).hasKeyWithinIndex())
                        return false;
            return true;
        }

        void processJoin(DBSPJoinBaseOperator operator) {
            StarJoinResult left = this.asStarJoinResult(operator, 0);
            StarJoinResult right = this.asStarJoinResult(operator, 1);
            DBSPType keyType = operator.getKeyType();
            if (!left.keyType().sameType(right.keyType())) {
                // Keep the collections whose inputs are indexed by the key of the join
                if (!left.keyType().sameType(keyType))
                    left = StarJoinResult.ofInput(operator.left());
                if (!right.keyType().sameType(keyType))
                    right = StarJoinResult.ofInput(operator.right());
            }
            // A filter moves after the star join only if the join key is a key of each input: the star join
            // then computes at most one combination of rows for a key that the filter rejects.  A collection
            // with a filter becomes the input of the join, which is indexed by the key of the join, so the
            // other collection must also be indexed by the key of the join
            if ((left.filter != null || right.filter != null) && !this.joinKeyIsKey(left, right)) {
                if (left.filter != null || !left.keyType().sameType(keyType))
                    left = StarJoinResult.ofInput(operator.left());
                if (right.filter != null || !right.keyType().sameType(keyType))
                    right = StarJoinResult.ofInput(operator.right());
            }
            JoinTree tree = JoinTree.create(this.compiler, operator, left, right);
            if (left.tree != null)
                // We have found a bigger tree
                this.joinTrees.maximalJoinRoots.remove(left.tree.root);
            if (right.tree != null)
                // We have found a bigger tree
                this.joinTrees.maximalJoinRoots.remove(right.tree.root);
            this.joinTrees.maximalJoinRoots.add(operator);
            Utilities.putNew(this.joinTrees.treeByRoot, operator, tree);
        }

        @Override
        public void postorder(DBSPJoinIndexOperator operator) {
            this.processJoin(operator);
        }

        @Override
        public void postorder(DBSPJoinOperator operator) {
            this.processJoin(operator);
        }
    }

    static class ReplaceStarJoins extends CircuitCloneVisitor {
        final JoinTrees joinTrees;

        public ReplaceStarJoins(DBSPCompiler compiler, JoinTrees joinTrees) {
            super(compiler, false);
            this.joinTrees = joinTrees;
        }

        private void replaceJoinTree(DBSPJoinBaseOperator operator) {
            JoinTree tree = this.joinTrees.get(operator);
            if (tree == null || tree.size() <= 1 || !this.joinTrees.isMaximal(operator)) {
                this.replace(operator);
                return;
            }

            List<OutputPort> inputs = Linq.map(tree.result.inputs, this::mapped);
            this.map(operator,
                    tree.result.build(this.compiler, operator.getRelNode(), operator.outputType, inputs));
        }

        @Override
        public void postorder(DBSPJoinOperator operator) {
            this.replaceJoinTree(operator);
        }

        @Override
        public void postorder(DBSPJoinIndexOperator operator) {
            this.replaceJoinTree(operator);
        }
    }
}
