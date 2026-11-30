//! Evaluate each computed equijoin key on its input before joining.
//! The final projection hides the temporary keys from the SELECT scope.
use super::{
    Field, Input, ProjectInput, ProjectValue, TableColumn, TypeId, append_project_on, build_join,
    projected_row, row_type,
};
use crate::{
    Failure,
    program::{graph::TableOperand, table::types::nullable_type},
};
use feldera_sql_rel_model::{catalog::Name, program::Program, relation_properties::JoinKind};

struct Key {
    side: usize,
    value: ProjectValue,
}

impl Key {
    fn from_operand(arg: &TableOperand, left_width: u32) -> Option<Self> {
        let mut value = match arg {
            TableOperand::Column(c) => ProjectValue::Column(*c),
            TableOperand::Computed(expr) => *expr.clone(),
            _ => return None,
        };
        let mut uses = [false; 2];
        value.visit_columns(&mut |c| {
            let side = usize::from(c.field >= left_width);
            uses[side] = true;
            if side == 1 {
                c.field -= left_width;
            }
        });
        let side = match uses {
            [true, false] => 0,
            [false, true] => 1,
            _ => return None,
        };
        Some(Self { side, value })
    }
}

pub(super) fn project(
    program: &mut Program,
    mut relations: [u32; 2],
    inputs: [&Input; 2],
    fields: &[Field<'_>],
    declared: JoinKind,
    reduced: JoinKind,
    condition: &ProjectValue,
) -> Result<Option<(u32, TypeId)>, Failure> {
    let ProjectValue::Call {
        registry,
        key: key @ "SqlStdOperatorTable.EQUALS",
        arguments,
        ty,
        position,
    } = condition
    else {
        return Ok(None);
    };
    let [a, b] = arguments.as_slice() else {
        return Ok(None);
    };
    if matches!((a, b), (TableOperand::Column(_), TableOperand::Column(_))) {
        return Ok(None);
    }
    let left_width = inputs[0].columns.len();
    let (Some(a), Some(b)) = (
        Key::from_operand(a, left_width as u32),
        Key::from_operand(b, left_width as u32),
    ) else {
        return Ok(None);
    };
    if a.side == b.side {
        return Ok(None);
    }
    let mut extras = [None, None];
    let mut operands = Vec::with_capacity(2);
    for Key { side, value } in [a, b] {
        let input = inputs[side];
        let column = if let ProjectValue::Column(c) = value {
            c
        } else {
            let width = input.columns.len();
            let column = ProjectInput {
                field: width as u32,
                ty: value.ty(),
            };
            let extra = TableColumn {
                name: Name {
                    name: format!("$f{width}"),
                    quoted: true,
                },
                ty: value.ty(),
            };
            let output = input
                .columns
                .iter()
                .chain([&extra])
                .map(|c| (c.name.clone(), c.ty))
                .collect::<Vec<_>>();
            let row = projected_row(program, &output);
            let passthrough = input.columns.iter().enumerate().map(|(i, c)| {
                ProjectValue::Column(ProjectInput {
                    field: i as u32,
                    ty: c.ty,
                })
            });
            let projection: Vec<_> = passthrough.chain([value]).collect();
            relations[side] =
                append_project_on(program, relations[side], input.row, row, &projection);
            extras[side] = Some(extra);
            column
        };
        operands.push((side, column));
    }
    let left_width_with_key = left_width + usize::from(extras[0].is_some());
    let condition = ProjectValue::Call {
        registry,
        key,
        arguments: operands
            .into_iter()
            .map(|(side, mut c)| {
                if side == 1 {
                    c.field += left_width_with_key as u32;
                }
                TableOperand::Column(c)
            })
            .collect(),
        ty: *ty,
        position: position.clone(),
    };
    let mut joined = Vec::new();
    let mut restore = Vec::with_capacity(fields.len());
    for (side, original) in [&fields[..left_width], &fields[left_width..]]
        .into_iter()
        .enumerate()
    {
        for field in original {
            let index = joined.len();
            restore.push(ProjectValue::Column(ProjectInput {
                field: index as u32,
                ty: field.output,
            }));
            joined.push(Field { index, ..*field });
        }
        if let Some(extra) = &extras[side] {
            let output = if declared == JoinKind::Full || (declared == JoinKind::Left && side == 1)
            {
                nullable_type(
                    &mut program.table.type_table,
                    extra.ty,
                    &mut Default::default(),
                    feldera_sql_rel_model::ValidationLimits::default().depth,
                )?
            } else {
                extra.ty
            };
            joined.push(Field {
                column: extra,
                qualifier: "",
                index: joined.len(),
                output,
            });
        }
    }
    let (join, row) = build_join(
        program,
        relations,
        declared,
        reduced,
        &joined,
        left_width_with_key,
        &condition,
    )?;
    let output = row_type(program, fields);
    Ok(Some((
        append_project_on(program, join, row, output, &restore),
        output,
    )))
}
