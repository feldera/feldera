//! Load the machine code and retain ownership of its library throughout execution.
pub mod udf;
use crate::{circuit::ABI, Binary, CircuitPlan, Primitive, Value};
use anyhow::{anyhow, bail, ensure, Context, Result};
use libloading::Library;
use std::{
    cell::OnceCell, collections::BTreeMap, ffi::c_void, path::Path, rc::Rc, slice, sync::Arc,
};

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
        self.evaluate_slots(kernel, args.iter().cloned().map(Slot::Value))
    }

    fn evaluate_slots(
        &self,
        kernel: u32,
        args: impl ExactSizeIterator<Item = Slot>,
    ) -> Result<Value> {
        let index = kernel as usize;
        let function = self.kernels.get(index).context("unknown native kernel")?;
        ensure!(
            args.len() == self.plan.arities[index] as usize,
            "native kernel arity mismatch"
        );
        let mut frame = Frame {
            program: self,
            values: [Value::Null, Value::Bool(false), Value::Bool(true)]
                .map(Slot::Value)
                .into(),
            error: None,
        };
        let args = args
            .map(|slot| frame.push_slot(slot))
            .collect::<Result<Vec<_>>>()?;
        // SAFETY: the generated function reads exactly its declared arity from args.
        // It invokes apply synchronously on this frame and stores no host pointers.
        let result =
            unsafe { function((&mut frame as *mut Frame<'_>).cast(), apply, args.as_ptr()) };
        if let Some(error) = frame.error {
            return Err(error);
        }
        frame.slot(result)?.value().cloned()
    }
}

/// A lazy binding can be captured by another initializer or an array closure.
/// All its readers use the same cached SQL value, including a cached NULL.
#[derive(Clone)]
enum Slot {
    Value(Value),
    Lazy(Rc<Deferred>),
}

impl Slot {
    fn value(&self) -> Result<&Value> {
        match self {
            Self::Value(value) => Ok(value),
            Self::Lazy(_) => bail!("lazy binding used without a dereference"),
        }
    }
}

struct Deferred {
    kernel: u32,
    captures: Vec<Slot>,
    result: OnceCell<Value>,
}

struct Frame<'a> {
    program: &'a Program,
    values: Vec<Slot>,
    error: Option<anyhow::Error>,
}
impl Frame<'_> {
    fn slot(&self, handle: u32) -> Result<&Slot> {
        self.values
            .get(handle as usize)
            .context("invalid native value handle")
    }

    fn push_slot(&mut self, slot: Slot) -> Result<u32> {
        match slot {
            Slot::Value(Value::Null) => Ok(0),
            Slot::Value(Value::Bool(false)) => Ok(1),
            Slot::Value(Value::Bool(true)) => Ok(2),
            slot => {
                let handle = u32::try_from(self.values.len())?;
                ensure!(handle != u32::MAX, "native value arena exhausted");
                self.values.push(slot);
                Ok(handle)
            }
        }
    }
    fn apply(&mut self, op: u32, args: &[u32]) -> Result<u32> {
        let operation = self
            .program
            .plan
            .primitives
            .get(op as usize)
            .context("unknown native primitive")?;
        self.apply_primitive(operation, args)
    }

    fn apply_primitive(&mut self, operation: &Primitive, args: &[u32]) -> Result<u32> {
        let value = |i: usize| {
            self.slot(*args.get(i).context("missing native argument")?)?
                .value()
        };
        let v = match operation {
            Primitive::WithPosition {
                line,
                column,
                operation,
            } => {
                return self
                    .apply_primitive(operation, args)
                    .with_context(|| feldera_sqllib::SourcePosition::new(*line, *column));
            }
            Primitive::Defer { kernel } => {
                let captures = args
                    .iter()
                    .map(|&handle| self.slot(handle).cloned())
                    .collect::<Result<_>>()?;
                return self.push_slot(Slot::Lazy(Rc::new(Deferred {
                    kernel: *kernel,
                    captures,
                    result: OnceCell::new(),
                })));
            }
            Primitive::Force => {
                let [handle] = args else {
                    bail!("expected one lazy binding")
                };
                let Slot::Lazy(cell) = self.slot(*handle)? else {
                    bail!("expected a lazy binding")
                };
                if let Some(value) = cell.result.get() {
                    value.clone()
                } else {
                    let value = self
                        .program
                        .evaluate_slots(cell.kernel, cell.captures.iter().cloned())?;
                    cell.result.get_or_init(|| value).clone()
                }
            }
            Primitive::Transform { kernel, filter } => {
                let elements = match value(0)? {
                    Value::Array(elements) => elements,
                    Value::Null => return Ok(0),
                    _ => bail!("array transform requires an array"),
                };
                let mut row = args[1..]
                    .iter()
                    .map(|&handle| self.slot(handle).cloned())
                    .collect::<Result<Vec<_>>>()?;
                row.push(Slot::Value(Value::Null));
                let mut output = Vec::with_capacity(elements.len());
                for element in elements {
                    *row.last_mut().expect("element slot") = Slot::Value(element.clone());
                    let result = self.program.evaluate_slots(*kernel, row.iter().cloned())?;
                    if !filter {
                        output.push(result);
                    } else if result == Value::Bool(true) {
                        output.push(element.clone());
                    }
                }
                Value::Array(output)
            }
            Primitive::Builtin(b) => {
                b.apply(&(0..args.len()).map(value).collect::<Result<Vec<_>>>()?)?
            }
            Primitive::SetField(path) => {
                let mut row = value(0)?.clone();
                let mut field = &mut row;
                for &part in path {
                    let Value::Row(children) = field else {
                        bail!("assignment expects a row")
                    };
                    field = children
                        .get_mut(part as usize)
                        .context("assignment outside row")?;
                }
                *field = value(1)?.clone();
                row
            }
            Primitive::AppendAggregate => {
                let mut a = match value(0)? {
                    Value::Array(elements) => elements.clone(),
                    Value::Null => return Ok(0),
                    _ => bail!("ARRAY_AGG requires an array accumulator"),
                };
                let Value::Integer(weight) = value(2)? else {
                    bail!("array aggregate requires weight")
                };
                let n = usize::try_from(*weight).context("negative ARRAY_AGG weight")?;
                if n > 0 && value(4)? == &Value::Bool(true) {
                    let n = if value(3)? == &Value::Bool(true) {
                        1
                    } else {
                        n
                    };
                    a.try_reserve(n)?;
                    a.extend(std::iter::repeat_n(value(1)?.clone(), n));
                }
                Value::Array(a)
            }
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
            Primitive::Cast {
                source,
                target,
                safe,
            } => match crate::scalar::cast(value(0)?, source, target) {
                Err(_) if *safe => Value::Null,
                result => result?,
            },
            Primitive::Scalar(s) => {
                s.apply(&(0..args.len()).map(value).collect::<Result<Vec<_>>>()?)?
            }
            Primitive::DecimalBinary {
                op,
                left_scale,
                right_scale,
                result,
            } => match (value(0)?, value(1)?) {
                (Value::Null, _) | (_, Value::Null) => Value::Null,
                (Value::Decimal(l), Value::Decimal(r)) => {
                    result.calculate(*op, *l, *left_scale, *r, *right_scale)?
                }
                _ => bail!("expected decimal operands"),
            },
            Primitive::MaxNullWins => {
                if value(0)? == &Value::Null || value(1)? == &Value::Null {
                    Value::Null
                } else {
                    value(0)?.max(value(1)?).clone()
                }
            }
            Primitive::AddFields => add_fields(value(0)?, value(1)?)?,
            Primitive::ScaleFields => {
                let Value::Integer(w) = value(1)? else {
                    bail!("expected row weight")
                };
                scale_fields(value(0)?, *w)?
            }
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
        self.push_slot(Slot::Value(v))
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

pub(crate) fn fits(n: i64, width: u8) -> bool {
    match width {
        8 => i8::try_from(n).is_ok(),
        16 => i16::try_from(n).is_ok(),
        32 => i32::try_from(n).is_ok(),
        64 => true,
        _ => false,
    }
}

impl Value {
    pub(crate) fn signed(&self) -> Result<i128> {
        match self {
            Self::Integer(n) => Ok(i128::from(*n)),
            Self::WideInteger(n) => Ok(*n),
            _ => bail!("native arithmetic requires an integer"),
        }
    }
    pub(crate) fn from_signed(n: i128, width: u8) -> Result<Self> {
        if width == 128 {
            return Ok(Self::WideInteger(n));
        }
        let n = i64::try_from(n).with_context(|| format!("{width}-bit integer overflow"))?;
        ensure!(fits(n, width), "{width}-bit integer overflow");
        Ok(Self::Integer(n))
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
            if let (Value::Double(l), Value::Double(r)) = (l, r) {
                let (l, r) = (crate::numeric::as_float(*l), crate::numeric::as_float(*r));
                let f = match op {
                    Add => l + r,
                    Subtract => l - r,
                    Multiply => l * r,
                    Divide => l / r,
                    Remainder => l % r,
                    _ => unreachable!(),
                };
                return Ok(crate::numeric::double(f));
            }
            let (l, r) = (l.signed()?, r.signed()?);
            let n = match op {
                Add => l.checked_add(r),
                Subtract => l.checked_sub(r),
                Multiply => l.checked_mul(r),
                Divide => l.checked_div(r),
                Remainder if r == -1 => Some(0),
                Remainder => l.checked_rem(r),
                _ => unreachable!(),
            }
            .with_context(|| format!("invalid {width}-bit integer operation {l} {op:?} {r}"))?;
            return Value::from_signed(n, width);
        }
    }))
}

pub(crate) fn add_fields(l: &Value, r: &Value) -> Result<Value> {
    Ok(match (l, r) {
        (Value::Null, v) | (v, Value::Null) => v.clone(),
        (Value::Integer(l), Value::Integer(r)) => {
            Value::Integer(l.checked_add(*r).context("integer sum overflow")?)
        }
        (Value::WideInteger(l), Value::WideInteger(r)) => {
            Value::WideInteger(l.checked_add(*r).context("wide integer sum overflow")?)
        }
        (Value::Decimal(l), Value::Decimal(r)) => {
            Value::Decimal(l.checked_add(*r).context("decimal sum overflow")?)
        }
        (Value::Double(l), Value::Double(r)) => {
            crate::numeric::double(crate::numeric::as_float(*l) + crate::numeric::as_float(*r))
        }
        (Value::Row(l), Value::Row(r)) if l.len() == r.len() => Value::Row(
            l.iter()
                .zip(r)
                .map(|(l, r)| add_fields(l, r))
                .collect::<Result<_>>()?,
        ),
        _ => bail!("invalid additive accumulator"),
    })
}
pub(crate) fn scale_fields(v: &Value, w: i64) -> Result<Value> {
    Ok(match v {
        Value::Null => Value::Null,
        Value::Integer(i) => Value::Integer(i.checked_mul(w).context("weighted integer overflow")?),
        Value::WideInteger(i) => Value::WideInteger(
            i.checked_mul(i128::from(w))
                .context("weighted wide integer overflow")?,
        ),
        Value::Decimal(i) => Value::Decimal(
            i.checked_mul(w.into())
                .context("weighted decimal overflow")?,
        ),
        Value::Double(d) => crate::numeric::double(crate::numeric::as_float(*d) * w as f64),
        Value::Row(fields) => Value::Row(
            fields
                .iter()
                .map(|v| scale_fields(v, w))
                .collect::<Result<_>>()?,
        ),
        _ => bail!("invalid weighted accumulator"),
    })
}
