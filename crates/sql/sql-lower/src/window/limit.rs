//! Find filters that can be implemented by the ranking operator itself.
use crate::{projection::expressions, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind, expressions::ExprId, input_producers::RelationForm,
    literals::LiteralValue, operators::OperatorObject, program::Program, types::TypeKind,
};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(crate) struct RankBounds {
    pub windows: HashMap<u32, u32>,
    pub filters: HashSet<u32>,
}

fn input_column(program: &Program, id: ExprId) -> Option<u32> {
    let ObjectKind::InputRef { object } = program.expressions.expressions[id.0 as usize].kind
    else {
        return None;
    };
    Some(program.table.objects[object.0 as usize].field)
}

fn bound(program: &Program, expr: ExprId) -> Option<(u32, u32)> {
    let objects = &program.expressions;
    let ObjectKind::Call {
        operator,
        arguments,
    } = &objects.expressions[expr.0 as usize].kind
    else {
        return None;
    };
    let op = &objects.operators[operator.0 as usize];
    let OperatorObject::Builtin {
        key,
        registry,
        registry_version,
    } = &objects.operator_objects[op.object.0 as usize]
    else {
        return None;
    };
    if registry != "calcite-s1-fixture" || registry_version != "1" {
        return None;
    }
    let &[left, right] = arguments.as_slice() else {
        return None;
    };
    let (field, literal, reversed) = if let Some(field) = input_column(program, left) {
        (field, right, false)
    } else {
        (input_column(program, right)?, left, true)
    };
    let ObjectKind::Literal { literal } = &objects.expressions[literal.0 as usize].kind else {
        return None;
    };
    let LiteralValue::Integer { value } = &literal.value else {
        return None;
    };
    let n = value.parse::<u32>().ok()?;
    let limit = match (key.strip_prefix("SqlStdOperatorTable.")?, reversed) {
        ("EQUALS", _) if n == 1 => 1,
        ("LESS_THAN", false) | ("GREATER_THAN", true) => n.checked_sub(1)?,
        ("LESS_THAN_OR_EQUAL", false) | ("GREATER_THAN_OR_EQUAL", true) => n,
        _ => return None,
    };
    Some((field, limit))
}

impl RankBounds {
    pub fn find(program: &Program, root: u32) -> Result<Self, Error> {
        let relations = &program.producers.relations;
        let mut pending = vec![root];
        let mut consumers = HashMap::<u32, usize>::new();
        let mut filters = Vec::new();
        while let Some(id) = pending.pop() {
            let count = consumers.entry(id).or_default();
            *count += 1;
            if *count == 1 {
                let node = &relations[id as usize];
                pending.extend_from_slice(&node.inputs);
                if node.form == RelationForm::LogicalFilter {
                    filters.push(id);
                }
            }
        }
        let mut bounds = Self::default();
        for filter in filters {
            let [expr] = expressions(program, filter)? else {
                continue;
            };
            let Some((mut field, limit)) = bound(program, *expr) else {
                continue;
            };
            let &[mut child] = relations[filter as usize].inputs.as_slice() else {
                continue;
            };
            // Every row above the bound disappears. A shared reader may still
            // need it, and evaluating a computed projection may raise an error.
            while consumers.get(&child) == Some(&1) {
                let node = &relations[child as usize];
                match node.form {
                    RelationForm::LogicalProject => {
                        let columns = expressions(program, child)?;
                        if !columns
                            .iter()
                            .all(|id| input_column(program, *id).is_some())
                        {
                            break;
                        }
                        let Some(&id) = columns.get(field as usize) else {
                            break;
                        };
                        field = input_column(program, id).expect("column projection");
                        let &[input] = node.inputs.as_slice() else {
                            break;
                        };
                        child = input;
                    }
                    RelationForm::LogicalWindow => {
                        let TypeKind::Row { fields, .. } =
                            &program.table.type_table.types[node.row.0 as usize].kind
                        else {
                            break;
                        };
                        // Window lowering accepts a single ROW_NUMBER call and
                        // appends its result after all the input columns.
                        if field as usize + 1 == fields.len() {
                            bounds.windows.insert(child, limit);
                            bounds.filters.insert(filter);
                        }
                        break;
                    }
                    _ => break,
                }
            }
        }
        Ok(bounds)
    }
}
