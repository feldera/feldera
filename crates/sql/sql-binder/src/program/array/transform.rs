//! Fold unary transformations after coercion to the array's common element type.
use super::{LiteralArray, can_fold_elements, element_value};
use crate::program::{
    ConstantOperand, composite_null_cast, graph, literal::is_null_literal, source::SqlDisplay,
    table::Aliases, without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};
use std::collections::HashSet;

#[derive(Clone, Copy)]
pub(in crate::program) enum ArrayTransform {
    Compact,
    Distinct,
    Reverse,
}

impl ArrayTransform {
    pub(in crate::program) fn named(name: &str) -> Option<Self> {
        match name {
            "ARRAY_COMPACT" => Some(Self::Compact),
            "ARRAY_DISTINCT" => Some(Self::Distinct),
            "ARRAY_REVERSE" => Some(Self::Reverse),
            _ => None,
        }
    }

    pub(in crate::program) fn bind(
        self,
        program: &mut Program,
        aliases: &Aliases,
        args: &[&Expr],
        fold: bool,
    ) -> Result<ConstantOperand, Failure> {
        let &[arg] = args else {
            return Err(unsupported("expected one array argument"));
        };
        if !fold {
            return Err(unsupported("array transformation requires a runtime call"));
        }
        if let Expr::Array(constructor) = without_parentheses(arg).0 {
            let mut array = LiteralArray::parse(constructor)?;
            if !can_fold_elements(&array.element.kind) {
                return Err(unsupported("array transformation requires a runtime call"));
            }
            let display = self.display(&array.render(true, true)?, &array.render(false, true)?);
            self.apply(&mut array)?;
            let (root, ty) = array.emit(program, ObjectPosition::Absent {})?;
            return Ok(ConstantOperand {
                root,
                ty,
                display,
                folded: false,
                reduction_changed: true,
            });
        }
        let (ty, operand) = if is_null_literal(arg) {
            let ty = graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    kind: TypeKind::Null {},
                    nullable: true,
                    origin: Origin::Absent {},
                },
            );
            (ty, SqlDisplay::atom("NULL".into()))
        } else {
            composite_null_cast(program, aliases, arg)?
                .ok_or_else(|| unsupported("expected an ARRAY constructor or NULL"))?
        };
        let ty = self.null_result_type(program, ty)?;
        Ok(ConstantOperand {
            root: graph::append_literal(program, ty, LiteralValue::Null {}),
            ty,
            display: self.display(&operand.pretty, &operand.diagnostic),
            folded: true,
            reduction_changed: true,
        })
    }

    fn apply(self, array: &mut LiteralArray) -> Result<(), Failure> {
        match self {
            Self::Reverse => array.cells.reverse(),
            Self::Compact => {
                array
                    .cells
                    .retain(|cell| !matches!(cell.value, LiteralValue::Null {}));
                if array.cells.is_empty() {
                    return Err(unsupported(
                        "empty ARRAY_COMPACT result requires a runtime call",
                    ));
                }
                array.element.nullable = false;
            }
            Self::Distinct => {
                let mut seen = HashSet::new();
                let mut distinct = Vec::new();
                for cell in array.cells.drain(..) {
                    if seen.insert(element_value(&array.element.kind, &cell.value)?) {
                        distinct.push(cell);
                    }
                }
                array.cells = distinct;
            }
        }
        Ok(())
    }

    fn null_result_type(self, program: &mut Program, ty: TypeId) -> Result<TypeId, Failure> {
        let types = &mut program.table.type_table;
        let array = types.types[ty.0 as usize].clone();
        match (self, &array.kind) {
            (
                Self::Compact,
                TypeKind::Array {
                    element,
                    cardinality,
                },
            ) => {
                let mut component = types.types[element.0 as usize].clone();
                component.nullable = matches!(component.kind, TypeKind::Null {});
                let element = graph::insert_type(types, component);
                Ok(graph::insert_type(
                    types,
                    SqlType {
                        kind: TypeKind::Array {
                            element,
                            cardinality: *cardinality,
                        },
                        ..array
                    },
                ))
            }
            (_, TypeKind::Array { .. } | TypeKind::Null {}) => Ok(ty),
            _ => Err(unsupported("expected an ARRAY or an untyped NULL")),
        }
    }

    fn display(self, pretty: &str, diagnostic: &str) -> SqlDisplay {
        let name = match self {
            Self::Compact => "ARRAY_COMPACT",
            Self::Distinct => "ARRAY_DISTINCT",
            Self::Reverse => "ARRAY_REVERSE",
        };
        let mut display = SqlDisplay::atom(format!("{name}({pretty})"));
        display.diagnostic = format!("({name}({diagnostic}))");
        display
    }
}
