//! SQL input and Gen-2 output for the in-process compiler host.
use crate::BridgeError;
use jni::{
    errors::ThrowRuntimeExAndDefault,
    objects::{JByteArray, JClass},
    EnvUnowned,
};
use serde_json::Value;

fn encode<'local>(
    env: &mut jni::Env<'local>,
    value: Value,
) -> Result<JByteArray<'local>, BridgeError> {
    let bytes = serde_json::to_vec(&value).map_err(|e| BridgeError::Optimizer(e.to_string()))?;
    i32::try_from(bytes.len()).map_err(|_| {
        BridgeError::Optimizer("compiler output exceeds the JVM array limit".into())
    })?;
    Ok(env.byte_array_from_slice(&bytes)?)
}

// SAFETY: the exported signature matches RustCircuitPass.lowerSql. JNI owns both input arrays.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_dbsp_sqlCompiler_compiler_backend_RustCircuitPass_lowerSql<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    sql: JByteArray<'local>,
    options: JByteArray<'local>,
) -> JByteArray<'local> {
    env.with_env(|env| -> Result<_, BridgeError> {
        let sql = env.convert_byte_array(&sql)?;
        let sql = std::str::from_utf8(&sql).map_err(|e| BridgeError::Optimizer(e.to_string()))?;
        let options = serde_json::from_slice(&env.convert_byte_array(&options)?)
            .map_err(|e| BridgeError::Optimizer(e.to_string()))?;
        let result =
            sql2dbsp::lower_sql(sql, options).map_err(|e| BridgeError::Optimizer(e.to_string()))?;
        encode(env, result)
    })
    .resolve::<ThrowRuntimeExAndDefault>()
}

// SAFETY: the exported signature matches RustCircuitPass.emitGen2. The result belongs to the JVM.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_dbsp_sqlCompiler_compiler_backend_RustCircuitPass_emitGen2<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    graph: JByteArray<'local>,
) -> JByteArray<'local> {
    env.with_env(|env| -> Result<_, BridgeError> {
        let graph = feldera_sql_ir::parse_circuit_json(&env.convert_byte_array(&graph)?)
            .map_err(|e| BridgeError::Optimizer(e.to_string()))?;
        let circuit = feldera_sql_ir::Circuit::from_checkpoint_json(graph)?;
        encode(env, circuit.to_gen2_json()?)
    })
    .resolve::<ThrowRuntimeExAndDefault>()
}
