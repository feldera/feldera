package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApply2Operator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApplyNOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApplyOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateWithWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAccumulateConcatOperator;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.ExpressionOracleHarvest;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPFold;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyMethodExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFlatmap;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStrLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPUSizeLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUSize;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeBTreeMap;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeVec;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/** Lowers a circuit's representation; most changes are about
 * generating compilable Rust for operator functions. */
public class LowerCircuitVisitor extends CircuitCloneVisitor {
    /** True if the aggregate operators keep their aggregate lists instead of a single {@link DBSPFold}. */
    final boolean keepAggregateLists;

    public LowerCircuitVisitor(DBSPCompiler compiler) {
        super(compiler, false);
        this.keepAggregateLists = ExpressionOracleHarvest.usesGen2ExpressionShape(compiler.options);
    }

    /** The row that an outer flatmap produces for an empty collection:
     * the passthrough fields, and NULL for every element column and the ordinality.
     * @param flatmap          Outer flatmap.
     * @param passthroughVars  Variables holding the passthrough fields. */
    private static DBSPTupleExpression nullRow(DBSPFlatmap flatmap, List<DBSPVariablePath> passthroughVars) {
        Utilities.enforce(flatmap.postProcess == null);
        List<DBSPExpression> columns = new ArrayList<>();
        for (DBSPVariablePath var: passthroughVars)
            columns.add(var.applyCloneIfNeeded());
        List<DBSPType> types = flatmap.unshuffledColumnTypes();
        for (int i = passthroughVars.size(); i < types.size(); i++)
            columns.add(types.get(i).none());
        return new DBSPTupleExpression(flatmap.shuffle.shuffle(columns), false);
    }

    /** Rewrite a flatmap operation into a Rust method call.
     * @param flatmap  Flatmap operation to rewrite. */
    public static DBSPExpression rewriteFlatmap(
            DBSPFlatmap flatmap, @Nullable DBSPCompiler compiler) {
        //   move |x: &Tuple2<Array<i32>, Option<i32>>, | -> _ {
        //     let x0: Array<i32> = (*x.0).clone();
        //     let x1: x.1.clone();
        //     let collection_clone = (*x).0.clone();
        //     collection_clone.into_iter().map({
        //        move |e: i32, | -> Tuple3<Vec<i32>, Option<i32>, i32> {
        //            Tuple3::new(x0.clone(), x1.clone(), e)
        //        }
        //     })
        DBSPVariablePath rowVar = new DBSPVariablePath(flatmap.inputRowType.ref());
        DBSPType eType = flatmap.getCollectionElementType();
        DBSPType collectionElementType = eType;
        List<DBSPStatement> statements = new ArrayList<>();
        List<DBSPExpression> resultColumns = new ArrayList<>();
        List<DBSPVariablePath> passthroughVars = new ArrayList<>();
        for (int i = 0; i < flatmap.passthroughIndexes.size(); i++) {
            int index = flatmap.passthroughIndexes.get(i);
            // let x0: Vec<i32> = x.0.clone();
            // let x1: x.1.clone();
            DBSPExpression field = rowVar.deref().field(index).applyCloneIfNeeded();
            DBSPVariablePath fieldClone = field.getType().var();
            if (flatmap.shuffle.emitsIndex(i)) {
                DBSPLetStatement stat = new DBSPLetStatement(fieldClone.variable, field);
                statements.add(stat);
            }
            passthroughVars.add(fieldClone);
            resultColumns.add(fieldClone.applyCloneIfNeeded());
        }

        if (flatmap.ordinalityIndexType != null) {
            eType = new DBSPTypeRawTuple(DBSPTypeUSize.INSTANCE, eType);
            // e.0 is usize, from the Rust library, so we do arithmetic using usize
            // and convert at the end.
        }
        DBSPVariablePath e = eType.var();

        // e.0 + 1
        DBSPExpression e0plus1 = null;
        if (flatmap.ordinalityIndexType != null) {
            e0plus1 = new DBSPBinaryExpression(flatmap.getNode(),
                    DBSPTypeUSize.INSTANCE, DBSPOpcode.ADD,
                    e.field(0),
                    new DBSPUSizeLiteral(1))
                    .cast(flatmap.getNode(), flatmap.ordinalityIndexType, DBSPCastExpression.CastType.SqlUnsafe);
        }

        if (flatmap.postProcess != null) {
            for (DBSPClosureExpression clo: flatmap.postProcess) {
                List<DBSPExpression> fields;
                DBSPExpression base = e;
                if (flatmap.ordinalityIndexType != null)
                    base = e.field(1);

                if (collectionElementType.is(DBSPTypeTupleBase.class)) {
                    // apply closure to (e.1.0, e.1.1, ..., e.0+1)
                    fields = DBSPTupleExpression.flatten(base).allFields();
                } else {
                    // apply closure to (e.1, e.0+1)
                    fields = Linq.list(base.applyCloneIfNeeded());
                }
                if (flatmap.ordinalityIndexType != null)
                    fields.add(e0plus1);
                DBSPExpression argument = new DBSPTupleExpression(
                        fields,
                        // Make nullable only if there is no ordinality
                        flatmap.getCollectionElementType().mayBeNull &&
                                flatmap.ordinalityIndexType == null);
                DBSPExpression call = clo.call(argument.borrow());
                if (compiler != null)
                    call = call.reduce(compiler);
                resultColumns.add(call.applyCloneIfNeeded());
            }
        } else {
            if (flatmap.ordinalityIndexType != null) {
                // e.1, as produced by the iterator
                DBSPExpression eField1 = e.field(1);
                // If this is a tuple, flatten it.
                if (eField1.getType().is(DBSPTypeTuple.class)) {
                    resultColumns.addAll(DBSPTypeTuple.flatten(eField1));
                } else {
                    resultColumns.add(eField1.applyCloneIfNeeded());
                }
            } else if (e.getType().is(DBSPTypeTupleBase.class)) {
                // Calcite's UNNEST has a strange semantics:
                // If e is a tuple type, unpack its fields here
                DBSPTypeTupleBase tuple = e.getType().to(DBSPTypeTupleBase.class);
                for (int ei = 0; ei < tuple.size(); ei++)
                    resultColumns.add(e.field(ei).applyCloneIfNeeded());
            } else {
                // e
                resultColumns.add(e);
            }
            if (flatmap.ordinalityIndexType != null) {
                resultColumns.add(e0plus1);
            }
            if (flatmap.isOuter) {
                for (int i = flatmap.passthroughIndexes.size(); i < resultColumns.size(); i++)
                    resultColumns.set(i, resultColumns.get(i).someIfNeeded());
            }
        }
        resultColumns = flatmap.shuffle.shuffle(resultColumns);

        // let collection = if (*x).0.is_none() {
        //    vec!()
        // } else {
        //    (*x).0.clone().unwrap()
        // };
        // or
        // let collection = (*x).0.clone();
        DBSPExpression extractCollection = flatmap.collectionExpression.call(rowVar).applyClone();
        if (compiler != null)
            extractCollection = extractCollection.reduce(compiler);
        DBSPLetStatement statement = new DBSPLetStatement("collection", extractCollection);
        statements.add(statement);
        DBSPType collectionType = extractCollection.getType();

        DBSPExpression collectionExpression;
        if (collectionType.mayBeNull) {
            DBSPExpression condition = statement.getVarReference().is_null();
            DBSPExpression empty;
            if (flatmap.collectionKind == DBSPTypeCode.ARRAY)
                empty = new DBSPTypeVec(collectionElementType, false).emptyVector();
            else if (flatmap.collectionKind == DBSPTypeCode.MAP) {
                DBSPTypeTupleBase tup = collectionElementType.to(DBSPTypeTupleBase.class);
                Utilities.enforce(tup.size() == 2);
                empty = new DBSPTypeBTreeMap(tup.tupFields[0], tup.tupFields[1], false).emptyMap();
            } else {
                throw new InternalCompilerError("Unexpected collection type in flatmap " + flatmap.collectionKind);
            }

            DBSPExpression contents = statement.getVarReference()
                    .unwrap(extractCollection.getNode(), "Collection UNNESTed should not be NULL")
                    .deref().applyClone();
            collectionExpression = new DBSPIfExpression(flatmap.getNode(), condition, empty, contents);
        } else {
            collectionExpression = statement.getVarReference().deref().applyClone();
        }
        statement = new DBSPLetStatement("collection_clone", collectionExpression);
        statements.add(statement);
        DBSPLetStatement nullRowStatement = null;
        if (flatmap.isOuter) {
            // let null_row = if collection_clone.is_empty() { Some(Tup::new(x0.clone(), None, ...)) } else { None };
            DBSPExpression row = nullRow(flatmap, passthroughVars);
            DBSPExpression isEmpty = new DBSPApplyMethodExpression(flatmap.getNode(), "is_empty",
                    DBSPTypeBool.create(false), statement.getVarReference());
            DBSPExpression someRow = new DBSPIfExpression(flatmap.getNode(), isEmpty,
                    row.some(), row.getType().withMayBeNull(true).none());
            nullRowStatement = new DBSPLetStatement("null_row", someRow);
            statements.add(nullRowStatement);
        }

        // move |e: i32, | -> Tuple3<Vec<i32>, Option<i32>, i32> {
        //   Tuple3::new(x0.clone(), x1.clone(), e)
        // }
        DBSPClosureExpression toTuple = new DBSPTupleExpression(resultColumns, false)
                .closure(e);
        DBSPExpression iter = new DBSPApplyMethodExpression(flatmap.getNode(), "into_iter",
                DBSPTypeAny.getDefault(),
                statement.getVarReference());
        if (flatmap.ordinalityIndexType != null) {
            iter = new DBSPApplyMethodExpression(flatmap.getNode(), "enumerate",
                    DBSPTypeAny.getDefault(), iter);
        }
        DBSPExpression function = new DBSPApplyMethodExpression(flatmap.getNode(),
                "map", DBSPTypeAny.getDefault(),
                iter, toTuple);
        if (nullRowStatement != null)
            function = new DBSPApplyMethodExpression(flatmap.getNode(),
                    "chain", DBSPTypeAny.getDefault(),
                    function, nullRowStatement.getVarReference());
        DBSPExpression block = new DBSPBlockExpression(statements, function);
        return block.closure(rowVar);
    }

    @Override
    public void postorder(DBSPFlatMapOperator node) {
        DBSPSimpleOperator result;
        if (node.getFunction().is(DBSPFlatmap.class)) {
            List<OutputPort> sources = Linq.map(node.inputs, this::mapped);
            DBSPExpression function = rewriteFlatmap(node.getFunction().to(DBSPFlatmap.class), this.compiler);
            result = node.with(function, node.outputType, sources, this.force);
            this.map(node, result);
        } else {
            super.postorder(node);
        }
    }

    @Override
    public void postorder(DBSPApplyOperator node) {
        if (this.getDebugLevel() < 1) {
            super.postorder(node);
            return;
        }
        // Instrument apply functions to print their parameters
        DBSPClosureExpression func = node.getClosureFunction();
        DBSPExpression print = new DBSPApplyExpression("println!", DBSPTypeAny.getDefault(),
                new DBSPStrLiteral(node.id + "={:?}"), func.parameters[0].asVariable());
        DBSPExpression block = new DBSPBlockExpression(
                Linq.list(new DBSPExpressionStatement(print)),
                func.body);
        DBSPSimpleOperator instrumented = node.with(
                block.closure(func.parameters), func.getResultType(),
                Linq.map(node.inputs, this::mapped), false);
        this.map(node, instrumented);
    }

    @Override
    public void postorder(DBSPApply2Operator node) {
        if (this.getDebugLevel() < 1) {
            super.postorder(node);
            return;
        }
        // Instrument apply functions to print their parameters
        DBSPClosureExpression func = node.getClosureFunction();
        DBSPExpression print = new DBSPApplyExpression("println!", DBSPTypeAny.getDefault(),
                new DBSPStrLiteral(node.id + "=({:?},{:?})"),
                func.parameters[0].asVariable(), func.parameters[1].asVariable());
        DBSPExpression block = new DBSPBlockExpression(
                Linq.list(new DBSPExpressionStatement(print)),
                func.body);
        DBSPSimpleOperator instrumented = node.with(
                block.closure(func.parameters), func.getResultType(),
                Linq.map(node.inputs, this::mapped), false);
        this.map(node, instrumented);
    }

    @Override
    public void postorder(DBSPApplyNOperator node) {
        if (this.getDebugLevel() < 1) {
            super.postorder(node);
            return;
        }
        // Instrument apply functions to print their parameters
        DBSPClosureExpression func = node.getClosureFunction();
        DBSPExpression[] arguments = new DBSPExpression[func.parameters.length + 1];
        StringBuilder builder = new StringBuilder();
        builder.append("=(");
        int index = 1;
        for (DBSPParameter param: func.parameters) {
            arguments[index] = param.asVariable();
            builder.append("{:?}, ");
            index++;
        }
        builder.append(")");

        arguments[0] = new DBSPStrLiteral(node.id + builder.toString());
        DBSPExpression print = new DBSPApplyExpression("println!", DBSPTypeAny.getDefault(), arguments);
        DBSPExpression block = new DBSPBlockExpression(
                Linq.list(new DBSPExpressionStatement(print)), func.body);
        DBSPSimpleOperator instrumented = node.with(
                block.closure(func.parameters), func.getResultType(),
                Linq.map(node.inputs, this::mapped), false);
        this.map(node, instrumented);
    }

    /** Create the operators that implement an atomic sum; the caller adds the last one, which
     * is the result, to the circuit.  Successors never see changes of a row that cancel, not even
     * when the output takes several steps.
     * <pre>{@code
     * input 0 ... input n
     *       |     |
     *       v     v
     *      [  Sum  ]
     *          |
     *          v
     *  [ AccumulateConcat ] --> output
     * }</pre>
     * @param node    Operator that the atomic sum replaces.
     * @param inputs  Streams to add. */
    private DBSPSimpleOperator atomicSum(DBSPSimpleOperator node, List<OutputPort> inputs) {
        OutputPort sum = inputs.get(0);
        if (inputs.size() > 1) {
            DBSPSimpleOperator all = new DBSPSumOperator(node.getRelNode(), inputs).copyAnnotations(node);
            this.addOperator(all);
            sum = all.outputPort();
        }
        return new DBSPAccumulateConcatOperator(node.getRelNode(), sum).copyAnnotations(node);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator node) {
        if (this.compiler.options.ioOptions.gen2) {
            // LowerToPrimitives lowers it
            super.postorder(node);
            return;
        }
        this.map(node, this.atomicSum(node, Linq.map(node.inputs, this::mapped)));
    }

    /** The subtraction is the atomic sum of the left input and of the right input negated. */
    @Override
    public void postorder(DBSPSubtractOperator node) {
        if (this.compiler.options.ioOptions.gen2) {
            // LowerToPrimitives lowers it
            super.postorder(node);
            return;
        }
        DBSPSimpleOperator negated = new DBSPNegateOperator(node.getRelNode(), this.mapped(node.right()))
                .copyAnnotations(node);
        this.addOperator(negated);
        this.map(node, this.atomicSum(node, Linq.list(this.mapped(node.left()), negated.outputPort())));
    }

    @Override
    public void postorder(DBSPStreamAggregateOperator node) {
        if (node.function != null || this.keepAggregateLists) {
            // OrderBy implemented as an aggregate, or a Gen-2 circuit
            super.postorder(node);
            return;
        }

        DBSPFold function = node.getAggregateList().asFold(this.compiler());
        DBSPSimpleOperator result = new DBSPStreamAggregateOperator(
                node.getRelNode(), node.getOutputIndexedZSetType(),
                function, null, this.mapped(node.input()));
        this.map(node, result);
    }

    @Override
    public void postorder(DBSPAggregateOperator node) {
        if (node.function != null || this.keepAggregateLists) {
            // OrderBy implemented as an aggregate, or a Gen-2 circuit
            super.postorder(node);
            return;
        }
        DBSPFold function = node.getAggregateList().asFold(this.compiler());
        DBSPSimpleOperator result = new DBSPAggregateOperator(
                node.getRelNode(), node.getOutputIndexedZSetType(),
                function, null, this.mapped(node.input()));
        this.map(node, result);
    }

    public static DBSPClosureExpression lowerJoinFilterMapFunctions(
            DBSPCompiler compiler, DBSPClosureExpression expression,
            @Nullable DBSPClosureExpression filter, @Nullable DBSPClosureExpression map) {
        if (filter == null) {
            Utilities.enforce(map == null);
            return expression;
        }
        if (map == null) {
            // Generate code of the form
            // let tmp = join(...);
            // if (filter(tmp)) {
            //    Some(tmp)
            // } else {
            //     None
            // }
            DBSPLetStatement let = new DBSPLetStatement("tmp", expression.body);
            DBSPExpression cond = filter.call(let.getVarReference().borrow()).reduce(compiler);
            DBSPExpression tmp = let.getVarReference();
            DBSPIfExpression ifExp = new DBSPIfExpression(
                    expression.getNode(),
                    cond,
                    tmp.some(),
                    tmp.getType().withMayBeNull(true).none());
            DBSPBlockExpression block = new DBSPBlockExpression(Linq.list(let), ifExp);
            return block.closure(expression.parameters);
        } else {
            // Generate code of the form
            // if (filter(join(...)) {
            //    Some(map(join(...)))
            // } else {
            //    None
            // }
            DBSPExpression cond = filter
                    .call(expression.body.borrow())
                    .reduce(compiler);
            DBSPExpression map0 = map.to(DBSPClosureExpression.class)
                    .call(expression.body.borrow())
                    .reduce(compiler);
            DBSPIfExpression ifExp = new DBSPIfExpression(
                    expression.getNode(),
                    cond,
                    map0.some(),
                    map0.getType().withMayBeNull(true).none());
            return ifExp.closure(expression.parameters);
        }
    }

    @Override
    public void postorder(DBSPJoinFilterMapOperator node) {
        if (node.filter == null) {
            // Already lowered
            super.postorder(node);
            return;
        }
        DBSPExpression newFunction = lowerJoinFilterMapFunctions(this.compiler(),
                node.getClosureFunction(), node.filter, node.map);
        DBSPSimpleOperator result = new DBSPJoinFilterMapOperator(node.getRelNode(), node.getOutputZSetType(),
                newFunction, null, null, this.mapped(node.left()), this.mapped(node.right()), node.balanced)
                .copyAnnotations(node);
        this.map(node, result);
    }

    @Override
    public void postorder(DBSPStarJoinFilterMapOperator node) {
        if (node.filter == null) {
            // Already lowered, or we will remove them later
            super.postorder(node);
            return;
        }
        DBSPClosureExpression newFunction = lowerJoinFilterMapFunctions(this.compiler(),
                node.getClosureFunction(), node.filter, node.map);
        DBSPSimpleOperator result = new DBSPStarJoinFilterMapOperator(node.getRelNode(), node.getOutputZSetType(),
                newFunction, null, null, Linq.map(node.inputs, this::mapped))
                .copyAnnotations(node);
        this.map(node, result);
    }

    @Override
    public void postorder(DBSPLeftJoinFilterMapOperator node) {
        if (node.filter == null) {
            // Already lowered
            super.postorder(node);
            return;
        }
        DBSPExpression newFunction = lowerJoinFilterMapFunctions(this.compiler(), node.getClosureFunction(),
                node.filter, node.map);
        DBSPSimpleOperator result = new DBSPLeftJoinFilterMapOperator(node.getRelNode(), node.getOutputZSetType(),
                newFunction, null, null, this.mapped(node.left()), this.mapped(node.right()), node.balanced)
                .copyAnnotations(node);
        this.map(node, result);
    }

    @Override
    public void postorder(DBSPNoopOperator node) {
        DBSPSimpleOperator replacement;
        if (node.outputType.is(DBSPTypeZSet.class)) {
            replacement = new DBSPMapOperator(node.getRelNode(), node.getFunction(),
                    node.getOutputZSetType(), this.mapped(node.input()));
        } else {
            replacement = new DBSPMapIndexOperator(node.getRelNode(), node.getFunction(),
                    node.getOutputIndexedZSetType(), this.mapped(node.input()));
        }
        this.map(node, replacement);
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator node) {
        if (node.aggregateList == null || this.keepAggregateLists) {
            super.postorder(node);
            return;
        }
        DBSPFold function = node.getAggregateList().asFold(this.compiler());
        DBSPSimpleOperator result = new DBSPPartitionedRollingAggregateOperator(node.getRelNode(),
                node.partitioningFunction, function, null, node.lower, node.upper,
                node.getOutputIndexedZSetType(), this.mapped(node.input()));
        this.map(node, result);
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateWithWaterlineOperator node) {
        if (node.aggregateList == null || this.keepAggregateLists) {
            super.postorder(node);
            return;
        }
        DBSPFold function = node.aggregateList.asFold(this.compiler());
        DBSPSimpleOperator result = new DBSPPartitionedRollingAggregateWithWaterlineOperator(node.getRelNode(),
                node.partitioningFunction, function, null, node.lower, node.upper,
                node.getOutputIndexedZSetType(),
                this.mapped(node.left()), this.mapped(node.right()));
        this.map(node, result);
    }
}
