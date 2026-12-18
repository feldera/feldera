//! Keeps statistics on floating-point columns out of Delta reads.
//!
//! Parquet writers, and the Delta log statistics taken from them, leave NaN out
//! of a column's min and max.  Reads with a filter go wrong in two ways:
//!
//! - DataFusion orders floating-point values by `total_cmp`, which puts NaN
//!   above every number and -NaN below every number, so `x > 100` and
//!   `x < 10` can each be true for a NaN.  Delta Kernel file skipping and
//!   DataFusion Parquet row-group pruning compare the filter with a min and
//!   max without the NaN, so they can skip a file or row group that holds a
//!   matching row.
//!
//! - delta-rs gives DataFusion the log's min and max of each column in the
//!   filter as exact.  When they are equal, DataFusion reads the column as
//!   that constant, so a file that holds 50 and -NaN reads as 50 and 50.
//!
//! [`guard_float_conjuncts`] wraps each conjunct of a filter that reads a
//! floating-point column in [`NO_SKIP`], an identity function that none of
//! them look into.  The rows that the filter keeps do not change.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, Filter, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

/// The name of [`NO_SKIP`].
const NO_SKIP_NAME: &str = "feldera_no_skip";

/// `feldera_no_skip(b)` returns `b`.  Skipping by statistics cannot look into it.
static NO_SKIP: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(NoSkip::default())));

#[derive(Debug, PartialEq, Eq, Hash)]
struct NoSkip {
    signature: Signature,
}

impl Default for NoSkip {
    fn default() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NoSkip {
    fn name(&self) -> &str {
        NO_SKIP_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args.into_iter().next().unwrap())
    }
}

/// Returns `filter`, whose types must be coerced, with each conjunct that
/// reads a floating-point column wrapped in [`NO_SKIP`].
pub(super) fn guard_float_conjuncts(filter: Expr, schema: &DFSchema) -> Expr {
    let conjuncts = split_conjunction_owned(filter).into_iter().map(|conjunct| {
        if is_guarded(&conjunct) || !reads_float(&conjunct, schema) {
            conjunct
        } else {
            Expr::ScalarFunction(ScalarFunction::new_udf(NO_SKIP.clone(), vec![conjunct]))
        }
    });
    conjunction(conjuncts).unwrap()
}

/// Applies [`guard_float_conjuncts`] to each filter in a plan.  It must run
/// after type coercion.
#[derive(Debug, Default)]
pub(super) struct GuardFloatFilters;

impl AnalyzerRule for GuardFloatFilters {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Filter(filter)
                if reads_float(&filter.predicate, filter.input.schema()) =>
            {
                let predicate = guard_float_conjuncts(filter.predicate, filter.input.schema());
                Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(
                    predicate,
                    filter.input,
                )?)))
            }
            plan => Ok(Transformed::no(plan)),
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "guard_float_filters"
    }
}

/// True if `expr` is wrapped in [`NO_SKIP`] already.
fn is_guarded(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(function) if function.func.name() == NO_SKIP_NAME)
}

fn is_float(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    )
}

/// True if `expr` reads a floating-point value that comes from a column.  A
/// cast of an integer column to DOUBLE does not count, because it cannot be
/// NaN.
fn reads_float(expr: &Expr, schema: &DFSchema) -> bool {
    expr.exists(|expr| {
        if expr.column_refs().is_empty() {
            return Ok(false);
        }
        let Ok(data_type) = expr.get_type(schema) else {
            return Ok(true);
        };
        Ok(is_float(&data_type)
            && match expr {
                Expr::Cast(cast) => cast.expr.get_type(schema).is_ok_and(|t| is_float(&t)),
                Expr::TryCast(cast) => cast.expr.get_type(schema).is_ok_and(|t| is_float(&t)),
                _ => true,
            })
    })
    .unwrap_or(true)
}
