//! Calcite interns the surviving branches when it removes identity projections,
//! flattens set operations or eliminates repeated distinct operands.

use super::{SetOperation, unsupported};
use crate::{
    Failure,
    program::{
        graph::{append_aggregate_on, append_values, replace_inputs},
        projected_row,
        table::QueryContext,
    },
};
use feldera_sql_rel_model::{
    TypeId, ValidationLimits,
    catalog::Name,
    expression_objects::ObjectKind,
    expressions::ExprId,
    input_producers::{RelationForm, SetKind},
    literals::LiteralValue,
    operators::OperatorObjectId,
    program::Program,
};
use std::collections::{HashMap, HashSet};

#[derive(Hash, PartialEq, Eq)]
enum Scalar {
    Column(u32),
    Literal(LiteralValue),
    Call(OperatorObjectId, Vec<usize>),
}

#[derive(Hash, PartialEq, Eq)]
enum Branch {
    Scan(u32, String),
    Project(u32, Vec<usize>),
    Filter(u32, usize),
}

/// Keys omit SQL positions and projected aliases. The first occurrence owns
/// the physical row names and source positions in the shared graph.
struct Branches<'a> {
    program: &'a Program,
    schemas: HashMap<u32, u32>,
    branches: HashMap<Branch, u32>,
    scalars: HashMap<(TypeId, Scalar), usize>,
    expressions: HashMap<ExprId, usize>,
    visited: HashMap<u32, u32>,
    redirects: Vec<(u32, Vec<u32>)>,
}

impl<'a> Branches<'a> {
    fn new(program: &'a Program) -> Self {
        let schemas = program
            .catalog
            .scans
            .iter()
            .map(|scan| {
                (
                    scan.relation,
                    program.catalog.tables[scan.table as usize].schema,
                )
            })
            .collect();
        Self {
            program,
            schemas,
            branches: HashMap::new(),
            scalars: HashMap::new(),
            expressions: HashMap::new(),
            visited: HashMap::new(),
            redirects: Vec::new(),
        }
    }

    fn scalar(&mut self, id: ExprId, depth: usize) -> Result<usize, Failure> {
        if let Some(key) = self.expressions.get(&id) {
            return Ok(*key);
        }
        if depth >= ValidationLimits::default().depth {
            return Err(unsupported("set operand exceeds expression depth limit"));
        }
        let graph = &self.program.expressions;
        let expr = &graph.expressions[id.0 as usize];
        let key = match &expr.kind {
            ObjectKind::InputRef { object } => {
                Scalar::Column(self.program.table.objects[object.0 as usize].field)
            }
            ObjectKind::Literal { literal } => Scalar::Literal(literal.value.clone()),
            ObjectKind::Call {
                operator,
                arguments,
            } => {
                let args = arguments
                    .iter()
                    .map(|&arg| self.scalar(arg, depth + 1))
                    .collect::<Result<_, _>>()?;
                Scalar::Call(graph.operators[operator.0 as usize].object, args)
            }
            _ => {
                return Err(unsupported(
                    "set operand uses an unsupported scalar expression",
                ));
            }
        };
        let next = self.scalars.len();
        let index = *self.scalars.entry((expr.ty, key)).or_insert(next);
        self.expressions.insert(id, index);
        Ok(index)
    }

    fn representative(&mut self, id: u32, depth: usize) -> Result<u32, Failure> {
        if depth >= ValidationLimits::default().depth {
            return Err(unsupported("set operand exceeds relational depth limit"));
        }
        if let Some(first) = self.visited.get(&id) {
            return Ok(*first);
        }
        let i = id as usize;
        let program = self.program;
        let rel = &program.producers.relations[i];
        let hints = &program.properties.relations[i].metadata.hints;
        let roots = &program.expressions.relation_uses[i].roots;
        let (branch, child) = match (rel.form, rel.inputs.as_slice()) {
            (RelationForm::LogicalTableScan, []) => {
                let [alias] = hints.as_slice() else {
                    return Err(unsupported("expected an alias on the set operand's table"));
                };
                if !alias.is_alias() {
                    return Err(unsupported("unsupported table hint on a set operand"));
                }
                (Branch::Scan(self.schemas[&id], alias.list[0].clone()), None)
            }
            (RelationForm::LogicalProject | RelationForm::LogicalFilter, [input])
                if hints.is_empty() =>
            {
                let child = self.representative(*input, depth + 1)?;
                let branch = if rel.form == RelationForm::LogicalProject {
                    let fields = roots
                        .iter()
                        .map(|&root| self.scalar(root, 0))
                        .collect::<Result<_, _>>()?;
                    Branch::Project(child, fields)
                } else {
                    let [predicate] = roots.as_slice() else {
                        return Err(unsupported("expected one filter predicate"));
                    };
                    Branch::Filter(child, self.scalar(*predicate, 0)?)
                };
                (branch, (*input != child).then_some(child))
            }
            _ => {
                // These operators keep their own identity. Their descendants
                // can still contain scans shared with a different set operand.
                let children = rel
                    .inputs
                    .iter()
                    .map(|&input| self.representative(input, depth + 1))
                    .collect::<Result<Vec<_>, _>>()?;
                if children != rel.inputs {
                    self.redirects.push((id, children));
                }
                self.visited.insert(id, id);
                return Ok(id);
            }
        };
        let first = *self.branches.entry(branch).or_insert(id);
        if first == id
            && let Some(child) = child
        {
            self.redirects.push((id, vec![child]));
        }
        self.visited.insert(id, first);
        Ok(first)
    }
}

pub(super) fn append(
    program: &mut Program,
    operation: SetOperation,
    inputs: Vec<u32>,
    fields: &[(Name, TypeId)],
    context: &mut QueryContext,
) -> Result<u32, Failure> {
    let mut branches = Branches::new(program);
    let mut shared = inputs
        .iter()
        .map(|&input| branches.representative(input, 0))
        .collect::<Result<Vec<_>, _>>()?;
    // A binary operation on two surviving projects retains both subtrees
    // unless the rule actually removes a duplicate input.
    if inputs.len() == 2
        && (operation.all || shared[0] != shared[1])
        && inputs.iter().all(|&id| {
            program.producers.relations[id as usize].form == RelationForm::LogicalProject
        })
    {
        return operation.append(program, inputs, fields);
    }
    let Branches {
        redirects, visited, ..
    } = branches;
    if shared != inputs
        || !redirects.is_empty()
        || !operation.all && shared[1..].contains(&shared[0])
    {
        context.set_branches.extend(visited.into_keys());
    }
    for (parent, child) in redirects {
        replace_inputs(program, parent, child)?;
    }
    if operation.all {
        return operation.append(program, shared, fields);
    }

    let left = shared[0];
    let subtract_self = operation.kind == SetKind::Except && shared[1..].contains(&left);
    let mut seen = HashSet::new();
    shared.retain(|id| seen.insert(*id));
    if subtract_self {
        // A EXCEPT A EXCEPT B leaves an empty left operand for the remaining inputs.
        let row = projected_row(program, fields);
        shared[0] = append_values(program, row, 0, Vec::new())?;
    }
    if shared.len() > 1 {
        operation.append(program, shared, fields)
    } else if subtract_self {
        Ok(shared[0])
    } else {
        let row = program.producers.relations[left as usize].row;
        let group = (0..fields.len() as u32).collect();
        Ok(append_aggregate_on(
            program,
            left,
            row,
            row,
            group,
            Vec::new(),
        ))
    }
}
