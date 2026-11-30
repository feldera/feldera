//! JOIN_PUSH_EXPRESSIONS computes an ON expression on its input when the
//! entire remaining condition reads one side. A project above the join then
//! restores the SQL columns, including their outer-join nullability.
use super::super::filter::{self, Predicate};
use super::{
    Field, Input, ProjectInput, ProjectValue, TableColumn, TypeId, append_project_on, build_join,
    condition::Condition, projected_row, row_type,
};
use crate::{Failure, program::graph::insert_type};
use feldera_sql_rel_model::{
    catalog::Name, literals::LiteralValue, program::Program, relation_properties::JoinKind,
};

pub(super) struct ProjectedCondition<'a> {
    inputs: [&'a Input; 2],
    side: usize,
    value: ProjectValue,
    filters_input: bool,
}

impl<'a> ProjectedCondition<'a> {
    pub(super) fn from_on(condition: &Condition, inputs: [&'a Input; 2]) -> Option<Self> {
        let left_width = inputs[0].columns.len();
        // For equality Calcite considers its operands separately. For AND
        // it considers only equality conjuncts as new join keys.
        let projectable = |value: &ProjectValue| {
            matches!(value, ProjectValue::Call { key, .. }
            if !matches!(*key, "SqlStdOperatorTable.EQUALS" | "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" | "SqlStdOperatorTable.AND"))
        };
        // The expression project survives even if a later pushdown pass
        // moves the predicate below it and changes the join condition to TRUE.
        if matches!(
            condition.value,
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: true },
                ..
            }
        ) && let [filter] = condition.filters.as_slice()
            && let Predicate::Expression { value, .. } = &filter.predicate
            && projectable(value)
        {
            return Some(Self {
                inputs,
                side: filter.side,
                value: value.clone(),
                filters_input: true,
            });
        }
        if !projectable(&condition.value) {
            return None;
        }
        let mut value = condition.value.clone();
        let mut used = [false; 2];
        value.visit_columns(&mut |c| {
            let side = usize::from(c.field as usize >= left_width);
            used[side] = true;
            if side == 1 {
                c.field -= left_width as u32;
            }
        });
        let side = match used {
            [true, false] => 0,
            [false, true] => 1,
            _ => return None,
        };
        Some(Self {
            inputs,
            side,
            value,
            filters_input: false,
        })
    }

    pub(super) fn append_after_reduction(
        self,
        program: &mut Program,
        relations: [u32; 2],
        fields: &[Field<'_>],
        declared: JoinKind,
        reduced: JoinKind,
        context: &mut super::super::QueryContext,
    ) -> Result<(u32, TypeId), Failure> {
        let physical = super::reduced_fields(fields, self.inputs[0].columns.len(), reduced);
        let selection = super::selection::Selection {
            sql: None,
            filters: vec![],
            kind: reduced,
        };
        let (join, row) =
            self.append(program, relations, &physical, reduced, &selection, context)?;
        Ok(if declared == reduced {
            (join, row)
        } else {
            super::restore_nullability(program, join, fields, &physical)
        })
    }

    pub(super) fn append(
        self,
        program: &mut Program,
        mut relations: [u32; 2],
        fields: &[Field<'_>],
        declared: JoinKind,
        selection: &super::selection::Selection,
        context: &mut super::super::QueryContext,
    ) -> Result<(u32, TypeId), Failure> {
        let inputs = self.inputs;
        let input = inputs[self.side];
        let ty = self.value.ty();
        let extra = TableColumn {
            name: Name {
                name: format!("$f{}", input.columns.len()),
                quoted: true,
            },
            ty,
        };
        let project_fields: Vec<_> = input
            .columns
            .iter()
            .chain([&extra])
            .map(|c| (c.name.clone(), c.ty))
            .collect();
        let input_row = projected_row(program, &project_fields);
        let mut columns: Vec<_> = input
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| column(i, c.ty))
            .collect();
        columns.push(self.value);
        relations[self.side] = append_project_on(
            program,
            relations[self.side],
            input.row,
            input_row,
            &columns,
        );

        let reduced = selection.kind;
        let newly_pushed = declared != reduced
            && !self.filters_input
            && (reduced == JoinKind::Inner
                || reduced == JoinKind::Left && self.side == 1
                || reduced == JoinKind::Right && self.side == 0);
        if newly_pushed {
            relations[self.side] = crate::program::graph::append_filter_on(
                program,
                relations[self.side],
                input_row,
                &column(input.columns.len(), ty),
            );
        }
        for filter in &selection.filters {
            filter.attach(program, &mut relations, context);
        }
        let left_width = inputs[0].columns.len();
        let index = if self.side == 0 {
            left_width
        } else {
            fields.len()
        };
        let mut joined = fields.to_vec();
        let null_extended =
            declared == JoinKind::Full || declared == JoinKind::Left && self.side == 1;
        let output = if null_extended {
            insert_type(&mut program.table.type_table, filter::boolean(true))
        } else {
            ty
        };
        joined.insert(
            index,
            Field {
                column: &extra,
                qualifier: "",
                index,
                output,
            },
        );
        for (i, f) in joined.iter_mut().enumerate().skip(index + 1) {
            f.index = i;
        }
        let condition = if self.filters_input || newly_pushed {
            filter::conjunction::literal(&mut program.table.type_table, true)
        } else {
            column(index, ty)
        };
        let (join, row) = build_join(
            program,
            relations,
            declared,
            reduced,
            &joined,
            left_width + usize::from(self.side == 0),
            &condition,
        )?;
        let join = selection.filters.iter().fold(join, |relation, filter| {
            filter.after_join(program, relation, Some(index))
        });
        let output_row = row_type(program, fields);
        let restore = joined
            .iter()
            .filter(|f| f.index != index)
            .map(|f| column(f.index, f.output))
            .collect::<Vec<_>>();
        Ok((
            append_project_on(program, join, row, output_row, &restore),
            output_row,
        ))
    }
}

fn column(index: usize, ty: TypeId) -> ProjectValue {
    ProjectValue::Column(ProjectInput {
        field: index as u32,
        ty,
    })
}
