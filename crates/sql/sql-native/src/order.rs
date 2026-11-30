use crate::node;
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, ExpressionKind as E, InnerKind, NodeId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SortField {
    pub field: u32,
    pub ascending: bool,
    pub nulls_first: bool,
}
pub(super) fn fields(c: &Circuit, mut id: NodeId) -> Result<Vec<SortField>> {
    let mut keys = Vec::new();
    loop {
        let n = node(c, id)?;
        match n.inner_kind() {
            Some(InnerKind::Expression(E::NoComparator)) => {
                let width = node(c, n.edge("tupleType")?)?.edges("tupFields")?.len();
                ensure!(
                    keys.iter().all(|f: &SortField| (f.field as usize) < width),
                    "comparison field outside native row"
                );
                keys.reverse();
                return Ok(keys);
            }
            Some(InnerKind::Expression(E::FieldComparator)) => {
                let flag = |k| {
                    n.data(k)
                        .and_then(|n| n.as_bool())
                        .context("missing comparison direction")
                };
                keys.push(SortField {
                    field: n
                        .data("fieldNo")
                        .and_then(|v| v.as_u64())
                        .context("missing comparison field")?
                        .try_into()?,
                    ascending: flag("ascending")?,
                    nulls_first: flag("nullsFirst")?,
                });
                id = n.edge("source")?;
            }
            _ => bail!("unsupported native comparator {}", n.class()),
        }
    }
}
