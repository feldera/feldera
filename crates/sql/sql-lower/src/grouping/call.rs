//! Validated single-argument aggregates at the S1 boundary.

use crate::{Error, source_table::range};
use feldera_sql_ir::{CircuitEditor, ExpressionId, NodeId, TypeId};
use feldera_sql_rel_model::{
    operators::{ARRAY_AGG_KEY, OperatorObject},
    program::Program,
    relation_properties::{Aggregate, OptionalField, OptionalFields},
    types::{IntegerWidth, TypeKind},
};
use serde_json::Value;

enum Function {
    Count(Option<u32>),
    NumericFold(super::sum::NumericFold, u32),
    Min(u32),
    Max(u32),
    BoolOr(u32),
    ArrayAgg(u32),
}

pub(crate) struct Call {
    function: Function,
    pub(super) filter: Option<u32>,
    pub(super) position: Value,
}

impl Call {
    pub(crate) fn from_call(program: &Program, call: &Aggregate) -> Result<Self, Error> {
        let OperatorObject::Builtin {
            registry,
            registry_version,
            key,
        } = &program.expressions.operator_objects[call.operator.0 as usize]
        else {
            return Err(Error("expected a built-in aggregate".into()));
        };
        let expected_registry = if key == ARRAY_AGG_KEY {
            "feldera-s1-internals"
        } else {
            "calcite-s1-fixture"
        };
        if registry != expected_registry
            || registry_version != "1"
            || call.distinct
            || call.approximate
            || call.ignore_nulls
            || !matches!(call.distinct_keys, OptionalFields::Absent {})
            || !call.collation.is_empty()
            || call.direct_arguments != 0
        {
            return Err(Error("unsupported aggregate modifiers or registry".into()));
        }
        let result = &program.table.type_table.types[call.ty.0 as usize];
        let function = match (key.as_str(), call.arguments.as_slice()) {
            ("SqlStdOperatorTable.COUNT", [] | [_])
                if !result.nullable
                    && matches!(
                        result.kind,
                        TypeKind::Integer {
                            width: IntegerWidth::I64,
                            signed: true
                        }
                    ) =>
            {
                Function::Count(call.arguments.first().copied())
            }
            ("SqlStdOperatorTable.SUM" | "SqlStdOperatorTable.AVG", &[i])
                if matches!(
                    result.kind,
                    TypeKind::Integer { .. } | TypeKind::Decimal { .. }
                ) =>
            {
                Function::NumericFold(
                    if key == "SqlStdOperatorTable.AVG" {
                        super::sum::NumericFold::Average
                    } else {
                        super::sum::NumericFold::Sum
                    },
                    i,
                )
            }
            ("SqlLibraryOperators.BOOL_OR", &[i])
                if matches!(result.kind, TypeKind::Boolean {}) =>
            {
                Function::BoolOr(i)
            }
            (ARRAY_AGG_KEY, &[i]) if matches!(result.kind, TypeKind::Array { .. }) => {
                Function::ArrayAgg(i)
            }
            ("SqlStdOperatorTable.MIN", &[i]) => Function::Min(i),
            ("SqlStdOperatorTable.MAX", &[i]) => Function::Max(i),
            _ => return Err(Error(format!("unsupported aggregate signature for {key}"))),
        };
        let pos = &call.position;
        Ok(Self {
            function,
            filter: match call.filter {
                OptionalField::Absent {} => None,
                OptionalField::Present { field } => Some(field),
            },
            position: range(pos.line, pos.column, pos.end_line, pos.end_column),
        })
    }

    fn signature(&self) -> (&'static str, Option<u32>) {
        match self.function {
            Function::Count(i) => ("COUNT", i),
            Function::ArrayAgg(i) => ("ARRAY_AGG", Some(i)),
            Function::Min(i) => ("MIN", Some(i)),
            Function::Max(i) => ("MAX", Some(i)),
            Function::BoolOr(i) => ("BOOL_OR", Some(i)),
            Function::NumericFold(kind, i) => (kind.name(), Some(i)),
        }
    }

    pub(super) fn digest(&self) -> String {
        let (name, argument) = self.signature();
        let arg = argument.map_or_else(String::new, |i| format!("${i}"));
        let filter = self
            .filter
            .map_or_else(String::new, |i| format!(" FILTER ${i}"));
        format!("{name}({arg}){filter}")
    }

    pub(crate) fn sql<'a>(
        &self,
        column: impl Fn(u32) -> Result<&'a str, Error>,
    ) -> Result<String, Error> {
        let (name, arg) = self.signature();
        let mut sql = format!("{name}({})", arg.map(&column).transpose()?.unwrap_or("*"));
        if let Some(filter) = self.filter {
            sql.push_str(&format!(" FILTER (WHERE {})", column(filter)?));
        }
        Ok(sql)
    }

    pub(super) fn lower(
        &self,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        match self.function {
            Function::ArrayAgg(i) => self.array_agg(i, edit, row, result, next),
            Function::Count(i) => self.count(i, edit, row, result, next),
            Function::NumericFold(kind, i) => self.numeric_fold(kind, i, edit, row, result, next),
            Function::Min(i) | Function::Max(i) | Function::BoolOr(i) => self.extremum(
                i,
                matches!(self.function, Function::Min(_)),
                edit,
                row,
                result,
                next,
            ),
        }
    }
}
