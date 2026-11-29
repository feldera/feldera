//! Compact the evaluation graph after projection fusion. Binding keeps the
//! original IDs until every statement has consumed its cached defaults.
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    ObjectLimits,
    expression_objects::ObjectKind,
    expressions::ExprId,
    input_uses::InputUse,
    operators::{FunctionBody, OperatorObject},
    program::Program,
};
use std::collections::HashSet;

/// Retain arena entries in allocation order and map each surviving ID.
fn retain<T>(arena: &mut Vec<T>, mut keep: impl FnMut(usize, &T) -> bool) -> Vec<Option<u32>> {
    let mut ids = Vec::with_capacity(arena.len());
    let mut next = 0;
    arena.retain(|item| {
        let live = keep(ids.len(), item);
        ids.push(live.then_some(next));
        next += u32::from(live);
        live
    });
    ids
}

pub(super) fn scans(program: &mut Program, visited: &[bool]) {
    let catalog = &mut program.catalog;
    let mut removed = HashSet::new();
    catalog.scans.retain(|scan| {
        let live = visited[scan.relation as usize];
        if !live {
            removed.insert(scan.table);
        }
        live
    });
    for scan in &catalog.scans {
        removed.remove(&scan.table);
    }
    let ids = retain(&mut catalog.tables, |i, _| !removed.contains(&(i as u32)));
    for scan in &mut catalog.scans {
        scan.table = ids[scan.table as usize].expect("table of a retained scan");
    }
    program.table_scan_order.retain(|id| visited[*id as usize]);
}

pub(super) fn evaluation_graph(program: &mut Program) -> Result<(), Failure> {
    let graph = &mut program.expressions;
    let table = &mut program.table;
    let mut pending = Vec::new();
    let mut active_environments = vec![false; graph.environments.len()];
    let mut active_inputs = vec![false; table.environments.len()];
    let mut add_roots = |environment: usize, roots: &[ExprId]| {
        active_environments[environment] = true;
        let input = graph.environments[environment].input;
        active_inputs[input.0 as usize] = true;
        pending.extend(roots.iter().map(|id| (id.0, input)));
    };
    for site in &graph.relation_uses {
        add_roots(site.environment.0 as usize, &site.roots);
    }
    for site in &graph.value_uses {
        add_roots(site.environment.0 as usize, &site.roots);
    }
    for op in &graph.operator_objects {
        if let OperatorObject::Function {
            body: FunctionBody::ObjectSql {
                environment, root, ..
            },
            ..
        } = op
        {
            add_roots(environment.0 as usize, std::slice::from_ref(root));
        }
    }

    // The same expression can read different rows in different environments.
    let mut visited = HashSet::new();
    let mut live_uses = HashSet::new();
    let mut expressions = vec![false; graph.expressions.len()];
    let mut objects = vec![false; table.objects.len()];
    let mut work = ObjectLimits::default().work;
    while let Some((id, environment)) = pending.pop() {
        work = work
            .checked_sub(1)
            .ok_or_else(|| unsupported("projection rewrite exceeds expression work limit"))?;
        if !visited.insert((id, environment)) {
            continue;
        }
        expressions[id as usize] = true;
        let kind = &graph.expressions[id as usize].kind;
        if let ObjectKind::InputRef { object } = kind {
            objects[object.0 as usize] = true;
            live_uses.insert(InputUse {
                object: *object,
                environment,
            });
        }
        pending.extend(kind.children().map(|child| (child.0, environment)));
    }

    let inputs = retain(&mut table.environments, |i, _| active_inputs[i]);
    let environments = retain(&mut graph.environments, |i, _| active_environments[i]);
    for env in &mut graph.environments {
        env.input.0 = inputs[env.input.0 as usize].expect("retained input owner");
    }
    let objects = retain(&mut table.objects, |i, _| objects[i]);
    table.uses.retain(|usage| live_uses.remove(usage));
    // A redirected branch can introduce a use under a new input owner.
    let mut new_uses: Vec<_> = live_uses.into_iter().collect();
    new_uses.sort_unstable_by_key(|usage| (usage.environment.0, usage.object.0));
    table.uses.extend(new_uses);
    for usage in &mut table.uses {
        usage.object.0 = objects[usage.object.0 as usize].expect("live input object");
        usage.environment.0 = inputs[usage.environment.0 as usize].expect("live input owner");
    }
    let expressions = retain(&mut graph.expressions, |i, _| expressions[i]);
    let remap = |id: &mut ExprId| id.0 = expressions[id.0 as usize].expect("reachable expression");
    for expr in &mut graph.expressions {
        expr.kind.remap_children(remap);
        if let ObjectKind::InputRef { object } = &mut expr.kind {
            object.0 = objects[object.0 as usize].expect("reachable input object");
        }
    }
    let environment = |id: u32| {
        environments[id as usize]
            .ok_or_else(|| unsupported("live expression refers to a discarded relation"))
    };
    for site in &mut graph.relation_uses {
        site.environment.0 = environment(site.environment.0)?;
        site.roots.iter_mut().for_each(remap);
    }
    for site in &mut graph.value_uses {
        site.environment.0 = environment(site.environment.0)?;
        site.roots.iter_mut().for_each(remap);
    }
    for op in &mut graph.operator_objects {
        if let OperatorObject::Function {
            body:
                FunctionBody::ObjectSql {
                    environment: env,
                    root,
                    ..
                },
            ..
        } = op
        {
            env.0 = environment(env.0)?;
            remap(root);
        }
    }
    Ok(())
}
