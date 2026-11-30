use anyhow::{bail, ensure, Context, Result};
use feldera_sql_native::{runtime::udf::UdfValue, Value};
use feldera_sqllib::{Date, DynamicDecimal, SqlString, Timestamp, F64};
use feldera_types::{
    program_schema::{ColumnType, Field, SqlType},
    serde_with_context::{DeserializeWithContext, SerializationContext, SqlSerdeConfig},
};
use serde_json::Value as Json;

/// Use the same timestamp and date formats as the default JSON connector.
fn decode(ty: &ColumnType, json: &Json) -> Result<Value> {
    if json.is_null() {
        ensure!(
            ty.nullable || ty.typ == SqlType::Null,
            "NULL in a required field"
        );
        return Ok(Value::Null);
    }
    let config = SqlSerdeConfig::default();
    Ok(match ty.typ {
        SqlType::Boolean => serde_json::from_value::<bool>(json.clone())?.encode(),
        SqlType::TinyInt => serde_json::from_value::<i8>(json.clone())?.encode(),
        SqlType::SmallInt => serde_json::from_value::<i16>(json.clone())?.encode(),
        SqlType::Int => serde_json::from_value::<i32>(json.clone())?.encode(),
        SqlType::BigInt => serde_json::from_value::<i64>(json.clone())?.encode(),
        SqlType::Double => F64::new(json.as_f64().context("expected a double")?).encode(),
        SqlType::Char | SqlType::Varchar => {
            SqlString::from_ref(json.as_str().context("expected a string")?).encode()
        }
        SqlType::Timestamp => {
            <Timestamp as DeserializeWithContext<SqlSerdeConfig>>::deserialize_with_context(
                json, &config,
            )?
            .encode()
        }
        SqlType::Date => {
            <Date as DeserializeWithContext<SqlSerdeConfig>>::deserialize_with_context(
                json, &config,
            )?
            .encode()
        }
        SqlType::Decimal => {
            let decimal: DynamicDecimal = serde_json::from_value(json.clone())?;
            let precision = u32::try_from(ty.precision.context("missing decimal precision")?)?;
            let scale = u8::try_from(ty.scale.context("missing decimal scale")?)?;
            ensure!(
                (1..=38).contains(&precision) && u32::from(scale) <= precision,
                "invalid DECIMAL({precision}, {scale})"
            );
            // The connector deserializes Fixed<P, S> by truncating excess
            // fractional digits towards zero before checking precision.
            let truncated = decimal.trunc_digits(scale);
            let factor = 10i128.pow(u32::from(scale - truncated.exponent()));
            let sig = truncated
                .significand()
                .checked_mul(factor)
                .context("decimal overflow")?;
            ensure!(
                sig.unsigned_abs() < 10u128.pow(precision),
                "decimal overflow"
            );
            Value::Decimal(sig)
        }
        SqlType::Array => {
            let element = ty
                .component
                .as_deref()
                .context("missing ARRAY element type")?;
            Value::Array(
                json.as_array()
                    .context("expected array")?
                    .iter()
                    .map(|v| decode(element, v))
                    .collect::<Result<_>>()?,
            )
        }
        SqlType::Struct => read_row(ty.fields.as_deref().context("missing ROW fields")?, json)?,
        ref other => bail!("unsupported native JSON input type {other:?}"),
    })
}

pub fn read_row(fields: &[Field], record: &Json) -> Result<Value> {
    if let Some(values) = record.as_array() {
        ensure!(values.len() == fields.len(), "wrong positional row width");
        return Ok(Value::Row(
            fields
                .iter()
                .zip(values)
                .map(|(f, v)| decode(&f.columntype, v))
                .collect::<Result<_>>()?,
        ));
    }
    let object = record.as_object().context("expected a row object")?;
    let mut supplied = 0;
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let name = field.name.name();
        let value = match object.get(&name) {
            Some(v) => {
                supplied += 1;
                v
            }
            None => {
                ensure!(
                    field.default.is_none(),
                    "supply the SQL default explicitly for replay field {name}"
                );
                &Json::Null
            }
        };
        values.push(
            decode(&field.columntype, value).with_context(|| format!("replay field {name}"))?,
        );
    }
    ensure!(
        supplied == object.len(),
        "replay record contains an unknown field"
    );
    Ok(Value::Row(values))
}

fn encode(ty: &ColumnType, value: &Value) -> Result<Json> {
    if value == &Value::Null {
        ensure!(
            ty.nullable || ty.typ == SqlType::Null,
            "NULL in a required output field"
        );
        return Ok(Json::Null);
    }
    let config = SqlSerdeConfig::default();
    Ok(match (&ty.typ, value) {
        (SqlType::Boolean, Value::Bool(b)) => (*b).into(),
        (
            SqlType::BigInt | SqlType::Int | SqlType::SmallInt | SqlType::TinyInt,
            Value::Integer(i),
        ) => (*i).into(),
        (SqlType::Char | SqlType::Varchar, Value::String(s)) => s.as_str().into(),
        (SqlType::Double, Value::Double(_)) => serde_json::to_value(F64::decode(value)?)?,
        (SqlType::Decimal, Value::Decimal(m)) => serde_json::to_value(DynamicDecimal::new(
            *m,
            ty.scale.context("missing decimal scale")?.try_into()?,
        ))?,
        (SqlType::Timestamp, Value::Integer(_)) => serde_json::to_value(
            SerializationContext::new(&config, &Timestamp::decode(value)?),
        )?,
        (SqlType::Date, Value::Integer(_)) => {
            serde_json::to_value(SerializationContext::new(&config, &Date::decode(value)?))?
        }
        (SqlType::Array, Value::Array(items)) => {
            let element = ty
                .component
                .as_deref()
                .context("missing ARRAY element type")?;
            Json::Array(
                items
                    .iter()
                    .map(|v| encode(element, v))
                    .collect::<Result<_>>()?,
            )
        }
        (SqlType::Struct, Value::Row(_)) => {
            write_row(ty.fields.as_deref().context("missing ROW fields")?, value)?
        }
        _ => bail!("native result does not match output type {:?}", ty.typ),
    })
}

pub fn write_row(fields: &[Field], row: &Value) -> Result<Json> {
    let Value::Row(row) = row else {
        bail!("expected an output row")
    };
    ensure!(
        row.len() == fields.len(),
        "native output width differs from the public schema"
    );
    let object = fields
        .iter()
        .zip(row)
        .map(|(field, v)| {
            let name = field.name.name();
            let value =
                encode(&field.columntype, v).with_context(|| format!("output field {name}"))?;
            Ok((name, value))
        })
        .collect::<Result<_>>()?;
    Ok(Json::Object(object))
}
