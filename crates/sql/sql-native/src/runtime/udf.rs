//! Convert between native kernel arguments and the Rust types used by SQL UDFs.
use crate::{numeric, Value};
use anyhow::{bail, Context, Result};
use feldera_sqllib::{Date, LongInterval, ShortInterval, SqlDecimal, SqlString, Timestamp, F64};
use std::sync::Arc;

pub trait UdfValue: Sized {
    fn decode(value: &Value) -> Result<Self>;
    fn encode(self) -> Value;
}

impl<T: UdfValue> UdfValue for Option<T> {
    fn decode(value: &Value) -> Result<Self> {
        match value {
            Value::Null => Ok(None),
            v => Ok(Some(T::decode(v)?)),
        }
    }
    fn encode(self) -> Value {
        self.map_or(Value::Null, T::encode)
    }
}

impl<T: UdfValue + Clone> UdfValue for Arc<Vec<T>> {
    fn decode(value: &Value) -> Result<Self> {
        let Value::Array(items) = value else {
            bail!("expected a SQL array")
        };
        Ok(Arc::new(
            items.iter().map(T::decode).collect::<Result<_>>()?,
        ))
    }
    fn encode(self) -> Value {
        Value::Array(
            Arc::unwrap_or_clone(self)
                .into_iter()
                .map(T::encode)
                .collect(),
        )
    }
}

macro_rules! integer {
    ($($t:ty),+) => {$(
        impl UdfValue for $t {
            fn decode(value: &Value) -> Result<Self> {
                let Value::Integer(i) = value else { bail!("expected a SQL integer") };
                Ok((*i).try_into()?)
            }
            fn encode(self) -> Value {
                Value::Integer(i64::from(self))
            }
        }
    )+};
}
integer!(i8, i16, i32, i64);

impl UdfValue for bool {
    fn decode(value: &Value) -> Result<Self> {
        let Value::Bool(b) = value else {
            bail!("expected a SQL boolean")
        };
        Ok(*b)
    }
    fn encode(self) -> Value {
        Value::Bool(self)
    }
}

impl UdfValue for SqlString {
    fn decode(value: &Value) -> Result<Self> {
        let Value::String(s) = value else {
            bail!("expected a SQL string")
        };
        Ok(Self::from_ref(s))
    }
    fn encode(self) -> Value {
        Value::String(self.to_string())
    }
}

impl<const P: usize, const S: usize> UdfValue for SqlDecimal<P, S> {
    fn decode(value: &Value) -> Result<Self> {
        let Value::Decimal(mantissa) = value else {
            bail!("expected a SQL decimal")
        };
        Self::new(*mantissa, S.try_into()?).context("decimal outside the UDF parameter's precision")
    }
    fn encode(self) -> Value {
        Value::Decimal(self.mantissa())
    }
}

impl UdfValue for F64 {
    fn decode(value: &Value) -> Result<Self> {
        let Value::Double(bits) = value else {
            bail!("expected a SQL double")
        };
        Ok(Self::new(numeric::as_float(*bits)))
    }
    fn encode(self) -> Value {
        numeric::double(self.into_inner())
    }
}

impl UdfValue for Timestamp {
    fn decode(value: &Value) -> Result<Self> {
        Self::legal_from_microseconds(i64::decode(value)?)
            .context("timestamp outside the SQL range")
    }
    fn encode(self) -> Value {
        self.microseconds().encode()
    }
}

impl UdfValue for Date {
    fn decode(value: &Value) -> Result<Self> {
        Self::legal_from_days(i64::decode(value)?).context("date outside the SQL range")
    }
    fn encode(self) -> Value {
        self.days().encode()
    }
}

impl UdfValue for ShortInterval {
    fn decode(value: &Value) -> Result<Self> {
        Ok(Self::from_microseconds(i64::decode(value)?))
    }
    fn encode(self) -> Value {
        self.microseconds().encode()
    }
}

impl UdfValue for LongInterval {
    fn decode(value: &Value) -> Result<Self> {
        Ok(Self::from_months(i32::decode(value)?))
    }
    fn encode(self) -> Value {
        self.months().encode()
    }
}

impl UdfValue for () {
    fn decode(value: &Value) -> Result<Self> {
        anyhow::ensure!(value == &Value::Null, "expected SQL NULL");
        Ok(())
    }
    fn encode(self) -> Value {
        Value::Null
    }
}

/// Implement the same conversion for DBSP's tuples and the larger tuple types
/// declared by the SQL compiler in a generated UDF host.
#[macro_export]
macro_rules! impl_native_udf_tuple {
    ($tuple:ident, $( $ty:ident $field:ident ),+) => {
        impl<$( $ty: $crate::runtime::udf::UdfValue ),+> $crate::runtime::udf::UdfValue for $tuple<$( $ty ),+> {
            fn decode(value: &$crate::Value) -> anyhow::Result<Self> {
                let $crate::Value::Row(fields) = value else { anyhow::bail!("expected a SQL row") };
                let [$( $field ),+] = fields.as_slice() else { anyhow::bail!("wrong UDF row width") };
                Ok(Self($( $ty::decode($field)? ),+))
            }
            fn encode(self) -> $crate::Value {
                let Self($( $field ),+) = self;
                $crate::Value::Row(vec![$( $field.encode() ),+])
            }
        }
    };
}

#[cfg(feature = "dbsp-runtime")]
mod tuples {
    use super::*;
    use dbsp::utils::{Tup0, Tup1, Tup10, Tup2, Tup3, Tup4, Tup5, Tup6, Tup7, Tup8, Tup9};

    impl UdfValue for Tup0 {
        fn decode(value: &Value) -> Result<Self> {
            anyhow::ensure!(
                matches!(value, Value::Row(fields) if fields.is_empty()),
                "expected an empty SQL row"
            );
            Ok(Tup0::new())
        }
        fn encode(self) -> Value {
            Value::Row(Vec::new())
        }
    }
    impl_native_udf_tuple!(Tup1, A a);
    impl_native_udf_tuple!(Tup2, A a, B b);
    impl_native_udf_tuple!(Tup3, A a, B b, C c);
    impl_native_udf_tuple!(Tup4, A a, B b, C c, D d);
    impl_native_udf_tuple!(Tup5, A a, B b, C c, D d, E e);
    impl_native_udf_tuple!(Tup6, A a, B b, C c, D d, E e, F f);
    impl_native_udf_tuple!(Tup7, A a, B b, C c, D d, E e, F f, G g);
    impl_native_udf_tuple!(Tup8, A a, B b, C c, D d, E e, F f, G g, H h);
    impl_native_udf_tuple!(Tup9, A a, B b, C c, D d, E e, F f, G g, H h, I i);
    impl_native_udf_tuple!(Tup10, A a, B b, C c, D d, E e, F f, G g, H h, I i, J j);
}

#[cfg(all(test, feature = "dbsp-runtime"))]
mod tests {
    use super::*;
    use dbsp::utils::Tup2;

    #[test]
    fn nested_udf_arguments_preserve_nullability_and_decimal_precision() {
        type Argument = Option<Arc<Vec<Option<Tup2<i8, SqlDecimal<38, 18>>>>>>;
        let mantissa = 12_345_678_901_234_567_890_123_456_789_012_345_678i128;
        let populated = Value::Array(vec![
            Value::Null,
            Value::Row(vec![Value::Integer(-128), Value::Decimal(mantissa)]),
        ]);
        for value in [Value::Null, Value::Array(Vec::new()), populated] {
            assert_eq!(Argument::decode(&value).unwrap().encode(), value);
        }
        for bad_row in [vec![], vec![Value::Integer(128), Value::Decimal(0)]] {
            assert!(Argument::decode(&Value::Array(vec![Value::Row(bad_row)])).is_err());
        }
    }
}
