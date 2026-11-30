//! Generate a typed call to each user-supplied Rust function in a native host.
use crate::{
    declarations::declare_tuple, identifier, node, text, types::rust_type, udf::external_functions,
};
use feldera_sql_ir::{Circuit, Error, InnerKind, TypeKind};
use std::{
    collections::{BTreeSet, HashSet},
    fmt::Write,
};

pub fn native_udf_bindings(circuit: &Circuit) -> Result<String, Error> {
    let mut out = String::from(
        "#[allow(unused_imports)]\nuse dbsp::utils::*;\n#[allow(unused_imports)]\nuse feldera_sqllib::*;\n\
         #[allow(unused_imports)]\nuse feldera_sql_native::runtime::udf::UdfValue;\n\n\
         pub fn bind(program: &mut feldera_sql_native::runtime::Program) -> anyhow::Result<()> {\n",
    );
    let mut types = Vec::new();
    for function in external_functions(circuit)? {
        let sql_name = text(function, "name")?;
        let name = identifier(sql_name)?;
        let parameters = function.edges("parameters")?;
        let bindings = (0..parameters.len())
            .map(|i| format!("arg{i}"))
            .collect::<Vec<_>>();
        writeln!(out, "    program.bind_external({sql_name:?}, |args| {{").unwrap();
        let error = format!("expected {} arguments to {sql_name}", bindings.len());
        writeln!(
            out,
            "        let [{}] = args else {{ anyhow::bail!(\"{{}}\", {error:?}) }};",
            bindings.join(", ")
        )
        .unwrap();
        let mut arguments = Vec::with_capacity(parameters.len());
        for (parameter, binding) in parameters.into_iter().zip(bindings) {
            let ty = node(circuit, parameter)?.edge("type")?;
            types.push(ty);
            arguments.push(format!(
                "<{} as UdfValue>::decode({binding})?",
                rust_type(circuit, ty)?
            ));
        }
        let result = function.edge("returnType")?;
        types.push(result);
        writeln!(
            out,
            "        let result: {} = crate::udf::{name}({});",
            rust_type(circuit, result)?,
            arguments.join(", ")
        )
        .unwrap();
        writeln!(out, "        result.map(UdfValue::encode).map_err(|error| anyhow::anyhow!(\"{{error}}\"))\n    }})?;").unwrap();
    }
    out.push_str("    Ok(())\n}\n");
    // Only the types appearing in external signatures belong to this host.
    let mut seen = HashSet::new();
    let mut widths = BTreeSet::new();
    while let Some(id) = types.pop() {
        if seen.insert(id) {
            let ty = node(circuit, id)?;
            if matches!(ty.inner_kind(), Some(InnerKind::Type(TypeKind::Tuple))) {
                let width = ty.edges("tupFields")?.len();
                if width > 10 {
                    widths.insert(width);
                }
            }
            for (_, field) in ty.fields() {
                field.collect_inner_edges(&mut types);
            }
        }
    }
    for width in widths {
        out.push_str(&declare_tuple(width));
        let args = (0..width)
            .map(|i| format!("T{i} f{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        writeln!(
            out,
            "feldera_sql_native::impl_native_udf_tuple!(Tup{width}, {args});"
        )
        .unwrap();
    }
    Ok(out)
}
