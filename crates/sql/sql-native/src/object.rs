use crate::{
    circuit::CircuitPlan,
    expression::{Expr, Kernel, Lazy, Primitive, Unary},
};
use anyhow::{anyhow, Context as _, Result};
use cranelift_codegen::{
    ir::{
        condcodes::IntCC, types, AbiParam, Block, InstBuilder, MemFlags, SigRef, StackSlotData,
        StackSlotKind, Type, Value,
    },
    settings::{self, Configurable},
};
use cranelift_frontend::{FunctionBuilder, FunctionBuilderContext};
use cranelift_module::{DataDescription, Linkage, Module};
use cranelift_object::{ObjectBuilder, ObjectModule};
use std::collections::HashMap;

pub(super) fn emit(mut plan: CircuitPlan, kernels: Vec<Kernel>) -> Result<Vec<u8>> {
    let mut flags = settings::builder();
    flags.set("is_pic", "true")?;
    let isa = cranelift_native::builder()
        .map_err(|e| anyhow!(e))?
        .finish(settings::Flags::new(flags))?;
    let mut module = ObjectModule::new(ObjectBuilder::new(
        isa,
        "feldera_sql",
        cranelift_module::default_libcall_names(),
    )?);
    let pointer = module.target_config().pointer_type();
    let mut signature = module.make_signature();
    signature.params = vec![AbiParam::new(pointer); 3];
    signature.returns.push(AbiParam::new(types::I32));
    let mut callback = module.make_signature();
    callback.params = [pointer, types::I32, pointer, types::I32]
        .map(AbiParam::new)
        .into();
    callback.returns.push(AbiParam::new(types::I32));
    let mut context = module.make_context();
    let mut frontend = FunctionBuilderContext::new();
    let mut primitives = HashMap::new();
    let mut pending = std::collections::VecDeque::from(kernels);
    let mut nested = HashMap::new();
    let mut index = 0;
    while let Some(kernel) = pending.pop_front() {
        let i = index;
        index += 1;
        let function = module.declare_function(
            &format!("feldera_native_k{i}"),
            Linkage::Export,
            &signature,
        )?;
        context.func.signature = signature.clone();
        let mut f = FunctionBuilder::new(&mut context.func, &mut frontend);
        let entry = f.create_block();
        f.append_block_params_for_function_params(entry);
        f.switch_to_block(entry);
        let args = f.block_params(entry);
        let (host, apply, parameters) = (args[0], args[1], args[2]);
        let callback = f.import_signature(callback.clone());
        let error = f.create_block();
        let mut variables = Vec::new();
        for index in 0..kernel.parameters {
            let variable = f.declare_var(types::I32);
            let v = f.ins().load(
                types::I32,
                MemFlags::new(),
                parameters,
                i32::try_from(u64::from(index) * 4)?,
            );
            f.def_var(variable, v);
            variables.push(variable);
        }
        let mut emit = Emitter {
            f: &mut f,
            host,
            apply,
            variables,
            callback,
            error,
            pointer,
            primitives: &mut primitives,
            pending: &mut pending,
            nested: &mut nested,
            arities: &mut plan.arities,
        };
        let value = emit.expr(&kernel.body)?;
        f.ins().return_(&[value]);
        f.switch_to_block(error);
        let failed = f.ins().iconst(types::I32, -1);
        f.ins().return_(&[failed]);
        f.seal_all_blocks();
        f.finalize();
        module
            .define_function(function, &mut context)
            .with_context(|| format!("compile native kernel {i}"))?;
        module.clear_context(&mut context);
    }
    let mut ordered: Vec<_> = primitives.into_iter().collect();
    ordered.sort_unstable_by_key(|(_, index)| *index);
    plan.primitives = ordered.into_iter().map(|(p, _)| p).collect();
    let bytes = serde_json::to_vec(&plan)?;
    let mut manifest = Vec::with_capacity(8 + bytes.len());
    manifest.extend_from_slice(&u64::try_from(bytes.len())?.to_le_bytes());
    manifest.extend_from_slice(&bytes);
    let id = module.declare_data("feldera_native_manifest_v1", Linkage::Export, false, false)?;
    let mut data = DataDescription::new();
    data.define(manifest.into_boxed_slice());
    data.set_align(8);
    module.define_data(id, &data)?;
    Ok(module.finish().emit()?)
}

struct Emitter<'a, 'b> {
    f: &'a mut FunctionBuilder<'b>,
    host: Value,
    apply: Value,
    variables: Vec<cranelift_frontend::Variable>,
    callback: SigRef,
    error: Block,
    pointer: Type,
    primitives: &'a mut HashMap<Primitive, u32>,
    pending: &'a mut std::collections::VecDeque<Kernel>,
    nested: &'a mut HashMap<Kernel, u32>,
    arities: &'a mut Vec<u32>,
}
impl Emitter<'_, '_> {
    fn constant(&mut self, v: i64) -> Value {
        self.f.ins().iconst(types::I32, v)
    }

    fn nested_kernel(&mut self, kernel: &Kernel) -> Result<u32> {
        if let Some(&id) = self.nested.get(kernel) {
            return Ok(id);
        }
        let id = u32::try_from(self.arities.len())?;
        self.nested.insert(kernel.clone(), id);
        self.arities.push(kernel.parameters);
        self.pending.push_back(kernel.clone());
        Ok(id)
    }

    fn expr(&mut self, expr: &Expr) -> Result<Value> {
        Ok(match expr {
            Expr::Variable(i) => self.f.use_var(self.variables[*i as usize]),
            Expr::Let(init, body) => {
                let value = self.expr(init)?;
                let local = self.f.declare_var(types::I32);
                self.f.def_var(local, value);
                self.variables.push(local);
                let result = self.expr(body)?;
                self.variables.pop();
                result
            }
            Expr::Assign(i, expr) => {
                let value = self.expr(expr)?;
                self.f.def_var(self.variables[*i as usize], value);
                self.constant(0)
            }
            Expr::Sequence(first, second) => {
                self.expr(first)?;
                self.expr(second)?
            }
            Expr::Return(result) => {
                let result = self.expr(result)?;
                self.f.ins().return_(&[result]);
                // The enclosing expression can still emit its continuation. No
                // control-flow edge from this return reaches that code.
                let unreachable = self.f.create_block();
                self.f.switch_to_block(unreachable);
                self.constant(0)
            }
            Expr::Null => self.constant(0),
            Expr::Bool(b) => self.constant(if *b { 2 } else { 1 }),
            Expr::Apply(op, args) => {
                let args = args
                    .iter()
                    .map(|e| self.expr(e))
                    .collect::<Result<Vec<_>>>()?;
                self.apply(op, &args)?
            }
            Expr::Defer(initializer) => {
                let kernel = self.nested_kernel(initializer)?;
                let captures = self
                    .variables
                    .iter()
                    .map(|&var| self.f.use_var(var))
                    .collect::<Vec<_>>();
                self.apply(&Primitive::Defer { kernel }, &captures)?
            }
            Expr::Transform {
                input,
                function,
                captures,
                filter,
            } => {
                let kernel = self.nested_kernel(function)?;
                let mut args = vec![self.expr(input)?];
                for &v in &self.variables[..*captures as usize] {
                    args.push(self.f.use_var(v));
                }
                self.apply(
                    &Primitive::Transform {
                        kernel,
                        filter: *filter,
                    },
                    &args,
                )?
            }
            Expr::Unary(op, input) => {
                let a = self.expr(input)?;
                let condition = match op {
                    Unary::Not => {
                        // Boolean handles are 0 = UNKNOWN, 1 = FALSE, 2 = TRUE.
                        let neg = self.f.ins().irsub_imm(a, 3);
                        return Ok(self.f.ins().select(a, neg, a));
                    }
                    Unary::IsNull => self.f.ins().icmp_imm(IntCC::Equal, a, 0),
                    Unary::IsTrue => self.f.ins().icmp_imm(IntCC::Equal, a, 2),
                    Unary::IsFalse => self.f.ins().icmp_imm(IntCC::Equal, a, 1),
                    Unary::IsNotTrue => self.f.ins().icmp_imm(IntCC::NotEqual, a, 2),
                    Unary::IsNotFalse => self.f.ins().icmp_imm(IntCC::NotEqual, a, 1),
                };
                let truth = self.f.ins().uextend(types::I32, condition);
                self.f.ins().iadd_imm(truth, 1)
            }
            Expr::If(test, yes, no) => {
                let test = self.expr(test)?;
                let pass = self.f.ins().icmp_imm(IntCC::Equal, test, 2);
                let a = self.f.create_block();
                let b = self.f.create_block();
                let end = self.merge_block();
                self.f.ins().brif(pass, a, &[], b, &[]);
                self.f.switch_to_block(a);
                let v = self.expr(yes)?;
                self.f.ins().jump(end, &[v.into()]);
                self.f.switch_to_block(b);
                let v = self.expr(no)?;
                self.f.ins().jump(end, &[v.into()]);
                self.f.switch_to_block(end);
                self.f.block_params(end)[0]
            }
            Expr::Lazy(op, left, right) => {
                let l = self.expr(left)?;
                let end = self.merge_block();
                let evaluate = self.f.create_block();
                let (cond, decisive) = match op {
                    Lazy::Coalesce => (IntCC::NotEqual, 0),
                    Lazy::And => (IntCC::Equal, 1),
                    Lazy::Or => (IntCC::Equal, 2),
                };
                let stop = self.f.ins().icmp_imm(cond, l, decisive);
                self.f.ins().brif(stop, end, &[l.into()], evaluate, &[]);
                self.f.switch_to_block(evaluate);
                let mut r = self.expr(right)?;
                if !matches!(op, Lazy::Coalesce) {
                    let wins = self.f.ins().icmp_imm(IntCC::Equal, r, decisive);
                    let nonnull = self.f.ins().icmp_imm(IntCC::NotEqual, l, 0);
                    let use_right = self.f.ins().bor(wins, nonnull);
                    r = self.f.ins().select(use_right, r, l);
                }
                self.f.ins().jump(end, &[r.into()]);
                self.f.switch_to_block(end);
                self.f.block_params(end)[0]
            }
        })
    }

    fn apply(&mut self, op: &Primitive, args: &[Value]) -> Result<Value> {
        let id = self.primitives.len().try_into()?;
        let id = *self.primitives.entry(op.clone()).or_insert(id);
        let size = u32::try_from(
            args.len()
                .checked_mul(4)
                .context("native argument list too large")?,
        )?;
        let address = if args.is_empty() {
            self.f.ins().iconst(self.pointer, 0)
        } else {
            let slot = self.f.create_sized_stack_slot(StackSlotData::new(
                StackSlotKind::ExplicitSlot,
                size,
                2,
            ));
            for (i, &v) in args.iter().enumerate() {
                self.f.ins().stack_store(v, slot, i32::try_from(i * 4)?);
            }
            self.f.ins().stack_addr(self.pointer, slot, 0)
        };
        let count = self.constant(i64::try_from(args.len())?);
        let op = self.constant(i64::from(id));
        let call =
            self.f
                .ins()
                .call_indirect(self.callback, self.apply, &[self.host, op, address, count]);
        let result = self.f.inst_results(call)[0];
        let failed = self.f.ins().icmp_imm(IntCC::Equal, result, -1);
        let ok = self.f.create_block();
        self.f.ins().brif(failed, self.error, &[], ok, &[]);
        self.f.switch_to_block(ok);
        Ok(result)
    }

    fn merge_block(&mut self) -> Block {
        let end = self.f.create_block();
        self.f.append_block_param(end, types::I32);
        end
    }
}
