//! Load the machine code and retain ownership of its library throughout execution.
use crate::{circuit::ABI, Binary, CircuitPlan, Primitive, Value};
use anyhow::{anyhow, bail, ensure, Context, Result};
use libloading::Library;
use std::{collections::BTreeMap, ffi::c_void, path::Path, slice, sync::Arc};

type Apply = extern "C" fn(*mut c_void, u32, *const u32, u32) -> u32;
type NativeKernel = unsafe extern "C" fn(*mut c_void, Apply, *const u32) -> u32;

type External = Arc<dyn Fn(&[Value]) -> Result<Value> + Send + Sync>;
pub struct Program {
    imports: BTreeMap<String, External>,
    plan: CircuitPlan,
    kernels: Vec<NativeKernel>,
    _library: Library,
}
impl Program {
    /// # Safety
    /// The file must be a trusted library produced by this compiler for this host.
    /// Loading a shared object executes its initializers.
    pub unsafe fn load(path: &Path) -> Result<Self> {
        // SAFETY: the caller vouches for the shared object and its manifest ABI.
        let library = unsafe { Library::new(path) }?;
        // SAFETY: this ABI exports an aligned data symbol with eight size bytes followed
        // by that many initialized JSON bytes. The library outlives the borrowed bytes.
        let data = unsafe { *library.get::<*const u8>(b"feldera_native_manifest_v1\0")? };
        // SAFETY: the data symbol has the layout described above.
        let bytes = unsafe {
            let len = u64::from_le_bytes(data.cast::<[u8; 8]>().read());
            slice::from_raw_parts(data.add(8), usize::try_from(len)?)
        };
        let plan: CircuitPlan = serde_json::from_slice(bytes)?;
        ensure!(plan.abi == ABI, "unsupported native ABI {}", plan.abi);
        let kernels = (0..plan.arities.len())
            .map(|i| {
                // SAFETY: all generated kernels have this signature and the library is retained.
                unsafe {
                    library
                        .get::<NativeKernel>(format!("feldera_native_k{i}\0").as_bytes())
                        .map(|symbol| *symbol)
                }
            })
            .collect::<std::result::Result<_, _>>()?;
        Ok(Self {
            plan,
            imports: BTreeMap::new(),
            kernels,
            _library: library,
        })
    }
    pub fn bind_external(
        &mut self,
        name: &str,
        implementation: impl Fn(&[Value]) -> Result<Value> + Send + Sync + 'static,
    ) -> Result<()> {
        let f = self
            .plan
            .functions
            .get(name)
            .context("undeclared native function")?;
        ensure!(
            f.kernel.is_none(),
            "SQL-defined function cannot be imported"
        );
        self.imports.insert(name.into(), Arc::new(implementation));
        Ok(())
    }
    pub fn call(&self, name: &str, args: &[Value]) -> Result<Value> {
        let f = self
            .plan
            .functions
            .get(name)
            .context("undeclared native function")?;
        ensure!(
            f.parameters.len() == args.len(),
            "native function {name} arity"
        );
        if let Some(k) = f.kernel {
            return self.evaluate(k, args);
        }
        self.imports
            .get(name)
            .with_context(|| format!("unbound native import {name}"))?(args)
    }
    pub fn plan(&self) -> &CircuitPlan {
        &self.plan
    }
    pub fn evaluate(&self, kernel: u32, args: &[Value]) -> Result<Value> {
        let index = kernel as usize;
        let function = self.kernels.get(index).context("unknown native kernel")?;
        ensure!(
            args.len() == self.plan.arities[index] as usize,
            "native kernel arity mismatch"
        );
        let mut frame = Frame {
            program: self,
            values: vec![Value::Null, Value::Bool(false), Value::Bool(true)],
            error: None,
        };
        let args = args
            .iter()
            .map(|v| frame.push(v.clone()))
            .collect::<Result<Vec<_>>>()?;
        // SAFETY: the generated function reads exactly its declared arity from args.
        // It invokes apply synchronously on this frame and stores no host pointers.
        let result =
            unsafe { function((&mut frame as *mut Frame<'_>).cast(), apply, args.as_ptr()) };
        if let Some(error) = frame.error {
            return Err(error);
        }
        frame
            .values
            .get(result as usize)
            .cloned()
            .context("invalid native result")
    }
}
struct Frame<'a> {
    program: &'a Program,
    values: Vec<Value>,
    error: Option<anyhow::Error>,
}
impl Frame<'_> {
    fn push(&mut self, v: Value) -> Result<u32> {
        match v {
            Value::Null => Ok(0),
            Value::Bool(false) => Ok(1),
            Value::Bool(true) => Ok(2),
            v => {
                let handle = u32::try_from(self.values.len())?;
                ensure!(handle != u32::MAX, "native value arena exhausted");
                self.values.push(v);
                Ok(handle)
            }
        }
    }
    fn apply(&mut self, op: u32, args: &[u32]) -> Result<u32> {
        let value = |i: usize| {
            self.values
                .get(*args.get(i).context("missing native argument")? as usize)
                .context("invalid native argument")
        };
        let v = match self
            .program
            .plan
            .primitives
            .get(op as usize)
            .context("unknown native primitive")?
        {
            Primitive::Literal(v) => v.clone(),
            Primitive::Function(name) => self.program.call(
                name,
                &(0..args.len())
                    .map(|i| value(i).cloned())
                    .collect::<Result<Vec<_>>>()?,
            )?,
            Primitive::CastInt { width, safe } => match value(0)? {
                Value::Null => Value::Null,
                Value::Integer(n) if fits(*n, *width) => Value::Integer(*n),
                Value::Integer(_) if *safe => Value::Null,
                _ => bail!("cast to signed {width}-bit integer out of range"),
            },
            Primitive::Array => Value::Array(
                (0..args.len())
                    .map(|i| value(i).cloned())
                    .collect::<Result<_>>()?,
            ),
            Primitive::Row => Value::Row(
                (0..args.len())
                    .map(|i| value(i).cloned())
                    .collect::<Result<_>>()?,
            ),
            Primitive::Field(i) => match value(0)? {
                Value::Row(row) => row
                    .get(*i as usize)
                    .context("native field outside row")?
                    .clone(),
                Value::Null => Value::Null,
                _ => bail!("field access expects a row"),
            },
            Primitive::Unwrap(message) => {
                ensure!(
                    value(0)? != &Value::Null,
                    "{}",
                    if message.is_empty() {
                        "unexpected SQL NULL"
                    } else {
                        message
                    }
                );
                return Ok(args[0]);
            }
            Primitive::Binary(op, width) => binary(*op, *width, value(0)?, value(1)?)?,
        };
        self.push(v)
    }
}
extern "C" fn apply(frame: *mut c_void, op: u32, ptr: *const u32, count: u32) -> u32 {
    // SAFETY: only our generated functions receive this callback, directly from
    // evaluate. The frame is exclusively borrowed for this synchronous call.
    let frame = unsafe { &mut *frame.cast::<Frame<'_>>() };
    // SAFETY: native code initialized count handles in its stack frame. For zero
    // arguments it passes null, which must never be used to construct a slice.
    let args = if count == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(ptr, count as usize) }
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| frame.apply(op, args)));
    match result {
        Ok(Ok(handle)) => handle,
        error => {
            frame.error = Some(match error {
                Ok(Err(error)) => error,
                _ => anyhow!("panic in native scalar runtime"),
            });
            u32::MAX
        }
    }
}

fn fits(n: i64, width: u8) -> bool {
    match width {
        8 => i8::try_from(n).is_ok(),
        16 => i16::try_from(n).is_ok(),
        32 => i32::try_from(n).is_ok(),
        64 => true,
        _ => false,
    }
}

fn binary(op: Binary, width: u8, l: &Value, r: &Value) -> Result<Value> {
    use Binary::*;
    if op == Distinct {
        return Ok(Value::Bool(l != r));
    }
    if matches!(op, Min | Max) {
        return Ok(match (l, r) {
            (Value::Null, v) | (v, Value::Null) => v,
            (l, r) if op == Min => l.min(r),
            (l, r) => l.max(r),
        }
        .clone());
    }
    if *l == Value::Null || *r == Value::Null {
        return Ok(Value::Null);
    }
    Ok(Value::Bool(match op {
        Equal => l == r,
        Unequal => l != r,
        Greater => l > r,
        GreaterEqual => l >= r,
        Less => l < r,
        LessEqual => l <= r,
        _ => {
            let (Value::Integer(l), Value::Integer(r)) = (l, r) else {
                bail!("native arithmetic requires integers")
            };
            let n = match op {
                Add => l.checked_add(*r),
                Subtract => l.checked_sub(*r),
                Multiply => l.checked_mul(*r),
                Divide => l.checked_div(*r),
                Remainder if *r == -1 => Some(0),
                Remainder => l.checked_rem(*r),
                _ => unreachable!(),
            }
            .with_context(|| format!("invalid {width}-bit integer operation {l} {op:?} {r}"))?;
            ensure!(fits(n, width), "{width}-bit integer overflow");
            return Ok(Value::Integer(n));
        }
    }))
}
