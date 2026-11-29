//! Decorrelate equality between an outer column and a column of the subquery.
//! Group the inner keys before joining so each matching outer row survives once.

use super::rows::JoinInput;
use crate::{
    Failure,
    frel::CALCITE,
    program::{
        graph::{
            ProjectInput, ProjectValue, TableOperand, append_aggregate_on, append_filter_on,
            append_project_on, insert_row_fields, insert_type,
        },
        table::{
            TableColumn,
            filter::{self, Predicate},
        },
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, catalog::Name, expression_objects::ObjectPosition, program::Program,
};

pub(super) struct EqualityKey {
    inner: ProjectInput,
    pub(super) outer: ProjectInput,
    name: Name,
    result: TypeId,
    position: ObjectPosition,
    project_key: bool,
}

impl EqualityKey {
    pub(super) fn bind(
        predicate: Option<&Predicate>,
        columns: &[TableColumn],
    ) -> Result<Self, Failure> {
        let Some(Predicate::Expression {
            value:
                ProjectValue::Call {
                    key: "SqlStdOperatorTable.EQUALS",
                    arguments,
                    ty,
                    position,
                    ..
                },
            ..
        }) = predicate
        else {
            return Err(unsupported("EXISTS requires a correlated equality"));
        };
        let [TableOperand::Column(left), TableOperand::Column(right)] = arguments.as_slice() else {
            return Err(unsupported(
                "EXISTS correlation requires two column operands",
            ));
        };
        let width = columns.len() as u32;
        let (inner, mut outer) = match (left.field < width, right.field < width) {
            (true, false) => (*left, *right),
            (false, true) => (*right, *left),
            _ => {
                return Err(unsupported(
                    "expected an inner and an outer column in EXISTS",
                ));
            }
        };
        outer.field -= width;
        let mut name = columns[inner.field as usize].name.clone();
        // Calcite appends the correlation key after the synthetic indicator i.
        if name.name == "i" {
            name.name = "i1".into();
        }
        Ok(Self {
            inner,
            outer,
            name,
            result: *ty,
            position: position.clone(),
            project_key: width != 1,
        })
    }

    pub(super) fn append(
        &self,
        program: &mut Program,
        mut relation: u32,
        row: TypeId,
        outer_key: ProjectInput,
        outer_width: usize,
        negated: bool,
    ) -> JoinInput {
        let key = ProjectValue::Column(self.inner);
        let required = insert_type(&mut program.table.type_table, filter::boolean(false));
        // Decorrelation substitutes the inner key for the outer reference. An
        // inner join can simplify x = x to the null check on x. The left join
        // keeps the original comparison and its validated result type.
        let filter = if program.context.options.language.optimization_level < 2 || negated {
            Some(ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.EQUALS",
                arguments: vec![
                    TableOperand::Column(self.inner),
                    TableOperand::Column(self.inner),
                ],
                ty: self.result,
                position: self.position.clone(),
            })
        } else if program.table.type_table.types[self.inner.ty.0 as usize].nullable {
            Some(ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.IS_NOT_NULL",
                arguments: vec![TableOperand::Column(self.inner)],
                ty: required,
                position: self.position.clone(),
            })
        } else {
            None
        };
        if let Some(predicate) = filter {
            relation = append_filter_on(program, relation, row, &predicate);
        }
        let key_row = insert_row_fields(program, [(self.name.name.as_str(), self.inner.ty)]);
        let input_row = if self.project_key {
            relation = append_project_on(program, relation, row, key_row, [&key]);
            key_row
        } else {
            row
        };
        relation = append_aggregate_on(program, relation, key_row, input_row, vec![0], vec![]);
        let mut fields = vec![(self.name.clone(), self.inner.ty)];
        if negated {
            let marker = Name {
                name: if self.name.name == "$f1" {
                    "$f2"
                } else {
                    "$f1"
                }
                .into(),
                quoted: true,
            };
            fields.push((marker, required));
            let marked = crate::program::projected_row(program, &fields);
            let column = ProjectValue::Column(ProjectInput {
                field: 0,
                ty: self.inner.ty,
            });
            let indicator = filter::conjunction::literal(&mut program.table.type_table, true);
            relation = append_project_on(program, relation, key_row, marked, [&column, &indicator]);
        }
        JoinInput {
            relation,
            fields,
            condition: ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.EQUALS",
                ty: self.result,
                position: ObjectPosition::Absent {},
                arguments: vec![
                    TableOperand::Column(outer_key),
                    TableOperand::Column(ProjectInput {
                        field: outer_width as u32,
                        ty: self.inner.ty,
                    }),
                ],
            },
        }
    }
}
