//! Helpers for working with Avro schemas.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use apache_avro::{
    Schema as AvroSchema,
    schema::{
        ArraySchema, DecimalSchema, MapSchema, Name, Namespace, RecordField, RecordFieldOrder,
        RecordSchema, UnionSchema,
    },
};
use feldera_adapterlib::catalog::AvroSchemaRefs;
use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier, SqlType};
use tracing::warn;

use crate::format::avro::coercion::field_coercion;
use crate::format::avro::resolve_ref;

/// Indicates whether the field has an optional type (`["null", T]`) and,
/// if so, whether the non-null element of the union is at position 0 or 1.
pub enum OptionalField {
    NonOptional,
    Optional(u32),
}

/// Convert schema to JSON format.
pub fn schema_json(schema: &AvroSchema) -> String {
    serde_json::to_string(schema).unwrap_or_else(
        // This should never happen, but just in case.
        |_| "Avro schema cannot be converted to JSON".to_string(),
    )
}

pub fn schema_unwrap_optional(schema: &AvroSchema) -> (&AvroSchema, OptionalField) {
    match schema {
        AvroSchema::Union(union_schema) => match union_schema.variants() {
            [AvroSchema::Null, s] => (s, OptionalField::Optional(1)),
            [s, AvroSchema::Null] => (s, OptionalField::Optional(0)),
            _ => (schema, OptionalField::NonOptional),
        },
        _ => (schema, OptionalField::NonOptional),
    }
}

/// Check two limits of the decoder on `avro_schema`: no named record contains itself, and
/// no `fixed` type is larger than the allocation limit of `apache-avro`.
///
/// The decoder recurses once per level of nesting and allocates a `fixed` value at its
/// declared size, so either one lets a small message crash the pipeline. The check covers
/// every field, not only the fields of the table: the decoder decodes all of them. It
/// qualifies names with the enclosing namespace as the decoder does, so that both find the
/// same type for each reference.
pub fn validate_decodable_schema(
    avro_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
) -> Result<(), String> {
    fn check(
        schema: &AvroSchema,
        namespace: &Namespace,
        refs: &AvroSchemaRefs,
        path: &mut Vec<Name>,
        done: &mut HashSet<Name>,
    ) -> Result<(), String> {
        match schema {
            AvroSchema::Ref { name } => {
                let name = name.fully_qualified_name(namespace);
                let resolved = refs
                    .get(&name)
                    .ok_or_else(|| format!("unknown type '{}'", name.fullname(None)))?;
                check(resolved, &name.namespace, refs, path, done)
            }
            AvroSchema::Record(record) => {
                let name = record.name.fully_qualified_name(namespace);
                if path.contains(&name) {
                    return Err(format!(
                        "recursive type '{}' is not supported",
                        name.fullname(None)
                    ));
                }
                if done.contains(&name) {
                    return Ok(());
                }
                let fields_namespace = name.namespace.clone();
                path.push(name);
                for field in &record.fields {
                    check(&field.schema, &fields_namespace, refs, path, done)?;
                }
                done.insert(path.pop().unwrap());
                Ok(())
            }
            AvroSchema::Array(array) => check(&array.items, namespace, refs, path, done),
            AvroSchema::Map(map) => check(&map.types, namespace, refs, path, done),
            AvroSchema::Union(union) => union
                .variants()
                .iter()
                .try_for_each(|variant| check(variant, namespace, refs, path, done)),
            AvroSchema::Decimal(decimal) => check(&decimal.inner, namespace, refs, path, done),
            AvroSchema::Fixed(fixed) => {
                let limit = apache_avro::max_allocation_bytes(DEFAULT_MAX_ALLOCATION_BYTES);
                if fixed.size > limit {
                    return Err(format!(
                        "fixed type '{}' has size {}, larger than the limit of {limit} bytes",
                        fixed.name.fullname(None),
                        fixed.size
                    ));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    check(
        avro_schema,
        &None,
        refs,
        &mut Vec::new(),
        &mut HashSet::new(),
    )
}

/// The default of [apache_avro::max_allocation_bytes], which `apache-avro`
/// does not export.
const DEFAULT_MAX_ALLOCATION_BYTES: usize = 512 * 1024 * 1024;

/// Find a field in a record schema.
fn lookup_field<'a>(fields: &'a [RecordField], field: &'a Field) -> Option<&'a RecordField> {
    let name = field.name.name();

    // TODO: check `record_field.aliases`.
    fields
        .iter()
        .find(|&record_field| record_field.name == name)
}

/// Check that Avro schema can be deserialized into a struct with
/// specified field.
pub fn validate_struct_schema(
    avro_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    struct_schema: &[Field],
) -> Result<(), String> {
    let avro_schema = resolve_ref(avro_schema, refs)
        .map_err(|name| format!("error resolving Avro schema reference: {}", name))?;

    let AvroSchema::Record(record_schema) = avro_schema else {
        return Err(format!(
            "expected schema of type 'record', but found {}",
            schema_json(avro_schema)
        ));
    };

    for field in struct_schema {
        let Some(avro_field) = lookup_field(&record_schema.fields, field) else {
            // Allow nullable fields to be missing in the Avro schema. This is useful to, e.g.,
            // support inputs encoded using older versions of the schema missing some fields.
            if field.columntype.nullable {
                continue;
            } else {
                return Err(format!(
                    "column '{}' is missing in the Avro schema",
                    field.name.name()
                ));
            }
        };

        // A field carrying a coercion annotation (e.g. a Debezium temporal type
        // or variable-scale decimal) is validated against the SQL column type by
        // the coercion itself, since its Avro schema differs from the column's
        // natural Avro type.
        if let Some(coercion) =
            field_coercion(&avro_field.custom_attributes, &avro_field.schema, refs)
        {
            coercion
                .validate(&avro_field.schema, refs, &field.columntype)
                .map_err(|e| {
                    format!(
                        "error validating schema for column '{}': {e}",
                        field.name.name()
                    )
                })?;
            continue;
        }

        validate_field_schema(
            &avro_field.name,
            &avro_field.schema,
            refs,
            &field.columntype,
        )
        .map_err(|e| {
            format!(
                "error validating schema for column '{}': {e}",
                field.name.name()
            )
        })?;
    }

    Ok(())
}

/// Check that Avro schema can be deserialized into an array with
/// specified element type.
fn validate_array_schema(
    name: &str,
    avro_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    component_schema: &ColumnType,
) -> Result<(), String> {
    let AvroSchema::Array(array_schema) = avro_schema else {
        return Err(format!(
            "expected schema of type 'array', but found {}",
            schema_json(avro_schema)
        ));
    };

    validate_field_schema(name, &array_schema.items, refs, component_schema)
        .map_err(|e| format!("error validating array element schema: {e}"))?;

    Ok(())
}

/// Check that Avro schema can be deserialized into a map with
/// specified value type (assumes that map keys are strings).
fn validate_map_schema(
    name: &str,
    avro_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    value_schema: &ColumnType,
) -> Result<(), String> {
    let AvroSchema::Map(map_schema) = avro_schema else {
        return Err(format!(
            "expected schema of type 'map', but found {}",
            schema_json(avro_schema)
        ));
    };

    validate_field_schema(name, &map_schema.types, refs, value_schema)
        .map_err(|e| format!("error validating map value schema: {e}"))?;

    Ok(())
}

/// Check that Avro schema can be deserialized as SQL `BIGINT` type.
fn validate_bigint_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    match avro_schema {
        AvroSchema::Long | AvroSchema::Int => Ok(()),
        _ => Err(format!(
            "invalid Avro schema for a column of type 'BIGINT': expected 'long' or 'int', but found {}",
            schema_json(avro_schema)
        )),
    }
}

/// Check that Avro schema can be deserialized as SQL `INT UNSIGNED` type.
fn validate_uint_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    match avro_schema {
        AvroSchema::Long | AvroSchema::Int => Ok(()),
        _ => Err(format!(
            "invalid Avro schema for a column of type 'INT UNSIGNED': expected 'long' or 'int', but found {}",
            schema_json(avro_schema)
        )),
    }
}

/// Check that Avro schema can be deserialized as SQL `BIGINT UNSIGNED` type.
fn validate_ubigint_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    match avro_schema {
        AvroSchema::Long | AvroSchema::Int | AvroSchema::String => Ok(()),
        _ => Err(format!(
            "invalid Avro schema for a column of type 'BIGINT UNSIGNED': expected 'long', 'int', or 'string', but found {}",
            schema_json(avro_schema)
        )),
    }
}

/// Check that Avro schema can be deserialized as SQL `TIMESTAMP` type.
fn validate_decimal_schema(
    avro_schema: &AvroSchema,
    column_type: &ColumnType,
) -> Result<(), String> {
    match avro_schema {
        AvroSchema::Decimal(decimal_schema) => {
            if decimal_schema.precision as i64 != column_type.precision.unwrap() {
                return Err(format!(
                    "invalid Avro schema for a column of type 'DECIMAL({},{})': expected precision {}, but found {}",
                    column_type.precision.unwrap(),
                    column_type.scale.unwrap(),
                    column_type.precision.unwrap(),
                    decimal_schema.precision
                ));
            }
            if decimal_schema.scale as i64 != column_type.scale.unwrap() {
                return Err(format!(
                    "invalid Avro schema for a column of type 'DECIMAL({},{})': expected scale {}, but found {}",
                    column_type.precision.unwrap(),
                    column_type.scale.unwrap(),
                    column_type.scale.unwrap(),
                    decimal_schema.scale
                ));
            }

            Ok(())
        }
        _ => Err(format!(
            "invalid Avro schema for a column of type 'DECIMAL': expected 'decimal', but found {}",
            schema_json(avro_schema)
        )),
    }
}

/// Check that Avro schema can be deserialized as SQL `TIMESTAMP` type.
fn validate_timestamp_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if avro_schema != &AvroSchema::TimestampMicros
        && avro_schema != &AvroSchema::TimestampMillis
        && avro_schema != &AvroSchema::Long
    {
        return Err(format!(
            "invalid Avro schema for a column of type 'TIMESTAMP': expected 'timestamp-micros', 'timestamp-millis', or 'long', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

/// Check that Avro schema can be deserialized as SQL `TIME` type.
fn validate_time_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if avro_schema != &AvroSchema::TimeMillis
        && avro_schema != &AvroSchema::TimeMicros
        && avro_schema != &AvroSchema::Long
    {
        return Err(format!(
            "invalid Avro schema for a column of type 'TIME': expected 'time-micros', 'timestamp-millis', or 'long', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

/// Check that Avro schema can be deserialized as SQL `VARBINARY` type.
fn validate_varbinary_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if !matches!(avro_schema, AvroSchema::Bytes | AvroSchema::Fixed(_)) {
        return Err(format!(
            "invalid Avro schema for a column of type 'VARBINARY': expected 'bytes' or 'fixed', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

/// Check that Avro schema can be deserialized as SQL `BINARY(n)` type.
fn validate_binary_schema(
    avro_schema: &AvroSchema,
    column_type: &ColumnType,
) -> Result<(), String> {
    let Some(n) = column_type.precision else {
        return Err("internal error: 'BINARY' schema with undefined precision".to_string());
    };

    match avro_schema {
        AvroSchema::Bytes => Ok(()),
        AvroSchema::Fixed(fixed_schema) => {
            if fixed_schema.size as i64 != n {
                return Err(format!(
                    "invalid Avro schema for a column of type 'BINARY({n})': expected size {n}, but found {}",
                    fixed_schema.size
                ));
            }

            Ok(())
        }
        _ => Err(format!(
            "invalid Avro schema for a column of type 'BINARY({n})': expected 'bytes' or 'fixed({n})' but found {}",
            schema_json(avro_schema)
        )),
    }
}

/// Check that Avro schema can be deserialized as SQL `DATE` type.
fn validate_date_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if avro_schema != &AvroSchema::Int && avro_schema != &AvroSchema::Date {
        return Err(format!(
            "invalid Avro schema for a column of type 'DATE': expected 'date' ot 'int', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

/// Check that Avro schema can be deserialized as SQL `UUID` type.
fn validate_uuid_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if !matches!(avro_schema, AvroSchema::String | AvroSchema::Uuid) {
        return Err(format!(
            "invalid Avro schema for a column of type 'UUID': expected 'string' or '{{\"type\": \"string\",\"logicalType\": \"uuid\"}}', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

fn validate_string_schema(avro_schema: &AvroSchema) -> Result<(), String> {
    if !matches!(
        avro_schema,
        AvroSchema::String | AvroSchema::Uuid | AvroSchema::Enum(_)
    ) {
        return Err(format!(
            "invalid Avro schema for a column of type 'STRING': expected 'string', 'enum', or '{{\"type\": \"string\",\"logicalType\": \"uuid\"}}', but found {}",
            schema_json(avro_schema)
        ));
    }

    Ok(())
}

/// Check that Avro schema can be deserialized a SQL column with the given
/// column type.
pub fn validate_field_schema(
    name: &str,
    avro_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    field_schema: &ColumnType,
) -> Result<(), String> {
    let (avro_schema, optional) = schema_unwrap_optional(avro_schema);

    let expected = match field_schema.typ {
        SqlType::Boolean => AvroSchema::Boolean,
        SqlType::TinyInt | SqlType::SmallInt | SqlType::Int => AvroSchema::Int,
        SqlType::UTinyInt | SqlType::USmallInt => AvroSchema::Int,
        SqlType::UInt => {
            return validate_uint_schema(avro_schema);
        }
        SqlType::BigInt => {
            return validate_bigint_schema(avro_schema);
        }
        SqlType::UBigInt => {
            return validate_ubigint_schema(avro_schema);
        }
        SqlType::Real => AvroSchema::Float,
        SqlType::Double => AvroSchema::Double,
        SqlType::Decimal => {
            return validate_decimal_schema(avro_schema, field_schema);
        }
        SqlType::Char | SqlType::Varchar => return validate_string_schema(avro_schema),
        SqlType::Binary => {
            return validate_binary_schema(avro_schema, field_schema);
        }
        SqlType::Varbinary => {
            return validate_varbinary_schema(avro_schema);
        }
        SqlType::Time => {
            return validate_time_schema(avro_schema);
        }
        SqlType::Date => {
            return validate_date_schema(avro_schema);
        }
        SqlType::Timestamp | SqlType::TimestampTz => {
            return validate_timestamp_schema(avro_schema);
        }
        SqlType::Interval(_) => {
            // This type currently cannot occur in SQL table declarations.
            return Err("not implemented: Avro deserialization for 'INTERVAL' type".to_string());
        }
        SqlType::Variant => {
            // VARIANT is serialized as a JSON-encoded string.
            AvroSchema::String
        }
        SqlType::Array => {
            // This schema is generated by the SQL compiler, so this should never happen.
            if field_schema.component.is_none() {
                return Err("internal error: relation schema contains an array field with a missing component type".to_string());
            }
            return validate_array_schema(
                name,
                avro_schema,
                refs,
                field_schema.component.as_ref().unwrap(),
            );
        }
        SqlType::Struct => {
            return validate_struct_schema(
                avro_schema,
                refs,
                field_schema.fields.as_ref().unwrap_or(&vec![]),
            );
        }
        SqlType::Map => {
            let Some(key_type) = &field_schema.key else {
                return Err(
                    "internal error: relation schema contains a map field, with a missing key type"
                        .to_string(),
                );
            };
            let Some(value_type) = &field_schema.value else {
                return Err("internal error: relation schema contains a map field, with a missing value type".to_string());
            };

            if key_type.typ != SqlType::Char && key_type.typ != SqlType::Varchar {
                return Err(format!(
                    "cannot deserialize map with key type '{}': Avro only allows string keys",
                    key_type.typ
                ));
            }

            return validate_map_schema(name, avro_schema, refs, value_type);
        }
        SqlType::Null => AvroSchema::Null,
        SqlType::Uuid => return validate_uuid_schema(avro_schema),
    };

    if avro_schema != &expected {
        return Err(format!(
            "expected Avro schema '{}', but found '{}'",
            schema_json(&expected),
            schema_json(avro_schema)
        ));
    }

    if matches!(optional, OptionalField::Optional(_)) && !field_schema.nullable {
        warn!(
            "Avro schema defines field '{name}' as nullable, but the corresponding SQL column is non-nullable. This may lead to parsing errors if the input data includes null values."
        );
    }

    Ok(())
}

pub fn is_valid_avro_identifier(ident: &str) -> bool {
    if ident.is_empty() {
        return false;
    }
    let first = ident.chars().next().unwrap();

    (first.is_ascii_alphabetic() || first == '_')
        && ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A valid Avro fullname is a sequence of dot-separated identifiers, such as
/// `namespace.record_name`.
pub fn is_valid_avro_fullname(fullname: &str) -> bool {
    fullname.split('.').all(is_valid_avro_identifier)
}

/// Returns `name`, or `name` with the first numeric suffix that `names` does not hold, and
/// records the result in `names`.
fn unique_name(name: String, names: &mut BTreeSet<String>) -> String {
    let unique = if names.contains(&name) {
        (2..)
            .map(|suffix| format!("{name}_{suffix}"))
            .find(|candidate| !names.contains(candidate))
            .expect("some suffix is free")
    } else {
        name
    };
    names.insert(unique.clone());
    unique
}

#[derive(Default)]
pub struct AvroSchemaBuilder {
    namespace: Option<String>,
    key_fields: Option<Vec<SqlIdentifier>>,
}

impl AvroSchemaBuilder {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn with_namespace(mut self, namespace: Option<&str>) -> Self {
        self.namespace = namespace.map(|ns| ns.to_string());
        self
    }

    pub fn with_key_fields(mut self, key_fields: Option<&Vec<SqlIdentifier>>) -> Self {
        self.key_fields = key_fields.cloned();
        self
    }

    pub fn relation_to_avro_schema(
        &self,
        relation_schema: &Relation,
    ) -> Result<AvroSchema, String> {
        Ok(AvroSchema::Record(self.struct_to_avro_schema(
            &relation_schema.name.name(),
            &relation_schema.fields,
            true,
            &mut BTreeSet::new(),
        )?))
    }

    /// Returns the record schema of `struct_fields`, named `name`.
    ///
    /// `name` must be an Avro fullname: one or more dot-separated identifiers, each of which
    /// starts with an ASCII letter or an underscore and holds only ASCII letters, digits, and
    /// underscores. Another name is an error. The identifiers before the last dot form a
    /// namespace, which extends the configured one, and the last one is the record's name.
    /// The top-level record takes the canonical name of the relation
    /// ([`SqlIdentifier::name`]), such as `v`, or `v.key` for the key schema of view `v`. A
    /// nested record takes its path from the top-level record, such as `v_c` for column `c`.
    /// No [`SqlIdentifier`] names that path, so `name` is a string.
    ///
    /// A ROW column becomes a nested record named by its path, so `names` holds the record
    /// names that the schema uses so far: Avro requires them to be unique, and a name that
    /// is taken gets the first free numeric suffix.
    fn struct_to_avro_schema(
        &self,
        name: &str,
        struct_fields: &[Field],
        top_level: bool,
        names: &mut BTreeSet<String>,
    ) -> Result<RecordSchema, String> {
        if !is_valid_avro_fullname(name) {
            return Err(format!(
                "'{name}' is not a valid Avro name: each dot-separated segment must start with a letter or underscore and contain only letters, digits, and underscores"
            ));
        }

        // Names such as 'view.key', which the catalog assigns to the key
        // schema of an indexed view, are Avro fullnames: the segments before
        // the last dot form a namespace, appended to the configured one.
        let prefix = name.rsplit_once('.').map(|(prefix, _)| prefix);
        let (namespace, name) = match name.rsplit_once('.') {
            Some((prefix, base)) => (
                Some(match &self.namespace {
                    Some(ns) => format!("{ns}.{prefix}"),
                    None => prefix.to_string(),
                }),
                base.to_string(),
            ),
            None => (self.namespace.clone(), name.to_string()),
        };
        // The records of one schema share the namespace of its top level, so their names
        // differ when their base names do.
        let name = unique_name(name, names);
        // A nested record's name extends this one with its namespace prefix, so that the
        // record is in the namespace of the top level.
        let path = match prefix {
            Some(prefix) => format!("{prefix}.{name}"),
            None => name.clone(),
        };

        let mut fields = Vec::with_capacity(struct_fields.len());
        let mut lookup = BTreeMap::new();

        for (i, field) in struct_fields.iter().enumerate() {
            let key_field = self.key_fields.is_none()
                || self.key_fields.as_ref().unwrap().contains(&field.name);
            let f = self.field_to_avro_schema(&path, field, i, top_level && !key_field, names)?;
            lookup.insert(f.name.clone(), i);
            fields.push(f);
        }

        Ok(RecordSchema {
            name: Name { name, namespace },
            aliases: None,
            doc: None,
            fields,
            lookup,
            attributes: BTreeMap::new(),
        })
    }

    fn field_to_avro_schema(
        &self,
        record_name: &str,
        field: &Field,
        position: usize,
        force_optional: bool,
        names: &mut BTreeSet<String>,
    ) -> Result<RecordField, String> {
        let name = field.name.name();
        if !is_valid_avro_identifier(&name) {
            return Err(format!("'{name}' is not a valid Avro identifier"));
        }

        Ok(RecordField {
            name: name.clone(),
            doc: None,
            aliases: None,
            default: None,
            schema: self
                .column_type_to_avro_schema(
                    &format!("{record_name}_{name}"),
                    &field.columntype,
                    force_optional,
                    names,
                )
                .map_err(|e| format!("error generating Avro schema for field '{}': {e}", name))?,
            order: RecordFieldOrder::Ascending,
            position,
            custom_attributes: BTreeMap::new(),
        })
    }

    /// `name_hint` names the record that a ROW column becomes: the enclosing record's name
    /// joined to the field's.
    fn column_type_to_avro_schema(
        &self,
        name_hint: &str,
        column_type: &ColumnType,
        force_optional: bool,
        names: &mut BTreeSet<String>,
    ) -> Result<AvroSchema, String> {
        let inner = self.column_type_to_avro_schema_inner(name_hint, column_type, names)?;

        if column_type.nullable || force_optional {
            Ok(AvroSchema::Union(
                UnionSchema::new(vec![AvroSchema::Null, inner])
                    .map_err(|e| format!("error generating union schema: {e}"))?,
            ))
        } else {
            Ok(inner)
        }
    }

    fn column_type_to_avro_schema_inner(
        &self,
        name_hint: &str,
        column_type: &ColumnType,
        names: &mut BTreeSet<String>,
    ) -> Result<AvroSchema, String> {
        Ok(match column_type.typ {
            SqlType::Boolean => AvroSchema::Boolean,
            SqlType::TinyInt => AvroSchema::Int,
            SqlType::SmallInt => AvroSchema::Int,
            SqlType::Int => AvroSchema::Int,
            SqlType::BigInt => AvroSchema::Long,
            SqlType::UTinyInt => AvroSchema::Int,
            SqlType::USmallInt => AvroSchema::Int,
            SqlType::UInt => AvroSchema::Long,
            SqlType::UBigInt => AvroSchema::String,
            SqlType::Real => AvroSchema::Float,
            SqlType::Double => AvroSchema::Double,
            SqlType::Decimal => {
                let precision = column_type
                    .precision
                    .ok_or("internal error: decimal type is missing precision")?
                    as usize;
                let scale = column_type
                    .scale
                    .ok_or("internal error: decimal type is missing scale")?
                    as usize;
                AvroSchema::Decimal(DecimalSchema {
                    precision,
                    scale,
                    inner: Box::new(AvroSchema::Bytes),
                })
            }
            SqlType::Char => AvroSchema::String,
            SqlType::Varchar => AvroSchema::String,
            SqlType::Binary => AvroSchema::Bytes,
            SqlType::Varbinary => AvroSchema::Bytes,
            SqlType::Time => AvroSchema::TimeMicros,
            SqlType::Date => AvroSchema::Date,
            SqlType::Timestamp | SqlType::TimestampTz => AvroSchema::TimestampMicros,
            SqlType::Interval(_) => {
                return Err("not implemented: Avro encoding for the SQL interval type".to_string());
            }
            SqlType::Variant =>
            // VARIANT is serialized as a JSON-encoded string.
            {
                AvroSchema::String
            }
            SqlType::Array => {
                let component = column_type
                    .component
                    .as_ref()
                    .ok_or("internal error: array type is missing array element type")?;
                AvroSchema::Array(ArraySchema {
                    items: Box::new(self.column_type_to_avro_schema(
                        &format!("{name_hint}_item"),
                        component,
                        false,
                        names,
                    )?),
                    attributes: BTreeMap::new(),
                })
            }
            SqlType::Struct => AvroSchema::Record(self.struct_to_avro_schema(
                name_hint,
                column_type.fields.as_ref().unwrap_or(&vec![]),
                false,
                names,
            )?),
            SqlType::Map => {
                let key_type = column_type.key.as_ref().ok_or(
                    "internal error: relation schema contains a map field, with a missing key type",
                )?;
                if !key_type.typ.is_string() {
                    return Err(format!(
                        "cannot serialize map with key type '{}': Avro only allows string keys",
                        key_type.typ
                    ));
                }
                let value_type = column_type.value.as_ref().ok_or("internal error: relation schema contains a map field, with a missing value type")?;
                AvroSchema::Map(MapSchema {
                    types: Box::new(self.column_type_to_avro_schema(
                        &format!("{name_hint}_value"),
                        value_type,
                        false,
                        names,
                    )?),
                    attributes: BTreeMap::new(),
                })
            }
            SqlType::Uuid => AvroSchema::String,
            SqlType::Null => AvroSchema::Null,
        })
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::{AvroSchemaBuilder, is_valid_avro_fullname, schema_json, validate_struct_schema};
    use apache_avro::{Schema as AvroSchema, schema::Name};
    use feldera_adapterlib::catalog::AvroSchemaRefs;
    use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier};
    use std::collections::BTreeMap;

    fn relation(name: &str) -> Relation {
        Relation::new(
            SqlIdentifier::new(name, false),
            vec![Field::new(
                SqlIdentifier::new("id", false),
                ColumnType::boolean(false),
            )],
            false,
            BTreeMap::new(),
        )
    }

    fn record_name(schema: &AvroSchema) -> Name {
        match schema {
            AvroSchema::Record(record) => record.name.clone(),
            _ => panic!("expected a record schema, got {schema:?}"),
        }
    }

    #[test]
    fn fullname_validation() {
        for valid in ["key", "v.key", "_a1.b2.c3"] {
            assert!(is_valid_avro_fullname(valid), "'{valid}' should be valid");
        }
        for invalid in ["", ".", "v..key", ".key", "key.", "1v.key", "v-1.key"] {
            assert!(
                !is_valid_avro_fullname(invalid),
                "'{invalid}' should be invalid"
            );
        }
    }

    #[test]
    fn dotted_relation_name_becomes_namespace() {
        let schema = AvroSchemaBuilder::new()
            .relation_to_avro_schema(&relation("v.key"))
            .unwrap();
        let name = record_name(&schema);
        assert_eq!(name.name, "key");
        assert_eq!(name.namespace.as_deref(), Some("v"));

        // The apache_avro parser must accept the generated schema.
        AvroSchema::parse_str(&schema_json(&schema)).unwrap();
    }

    #[test]
    fn configured_namespace_prefixes_derived_namespace() {
        let schema = AvroSchemaBuilder::new()
            .with_namespace(Some("com.acme"))
            .relation_to_avro_schema(&relation("v.key"))
            .unwrap();
        let name = record_name(&schema);
        assert_eq!(name.name, "key");
        assert_eq!(name.namespace.as_deref(), Some("com.acme.v"));
    }

    #[test]
    fn plain_relation_name_keeps_configured_namespace() {
        let schema = AvroSchemaBuilder::new()
            .with_namespace(Some("com.acme"))
            .relation_to_avro_schema(&relation("v"))
            .unwrap();
        let name = record_name(&schema);
        assert_eq!(name.name, "v");
        assert_eq!(name.namespace.as_deref(), Some("com.acme"));
    }

    #[test]
    fn invalid_relation_name_is_rejected() {
        for invalid in ["v..key", ".key", "key.", "v-1"] {
            assert!(
                AvroSchemaBuilder::new()
                    .relation_to_avro_schema(&relation(invalid))
                    .is_err(),
                "'{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn map_schema_uses_key_type() {
        let builder = AvroSchemaBuilder::new();
        let valid = ColumnType::map(false, ColumnType::varchar(false), ColumnType::bigint(false));
        builder
            .column_type_to_avro_schema_inner("m", &valid, &mut Default::default())
            .unwrap();

        let invalid = ColumnType::map(false, ColumnType::int(false), ColumnType::varchar(false));
        let error = builder
            .column_type_to_avro_schema_inner("m", &invalid, &mut Default::default())
            .unwrap_err();
        assert!(error.contains("Avro only allows string keys"));
    }

    /// Returns the schema that the builder generates for a view `v` of `fields`, which the
    /// Avro parser must accept.
    fn generate(fields: Vec<Field>) -> AvroSchema {
        let schema = AvroSchemaBuilder::new()
            .relation_to_avro_schema(&Relation::new(
                SqlIdentifier::new("v", false),
                fields,
                false,
                BTreeMap::new(),
            ))
            .unwrap();
        AvroSchema::parse_str(&schema_json(&schema)).unwrap();
        schema
    }

    /// Returns the schema of the field `name` of the record `schema`.
    fn field<'a>(schema: &'a AvroSchema, name: &str) -> &'a AvroSchema {
        let AvroSchema::Record(record) = schema else {
            panic!("expected a record schema, got {schema:?}");
        };
        &record.fields[record.lookup[name]].schema
    }

    /// A ROW of one INT column `x`.
    fn point() -> ColumnType {
        ColumnType::structure(false, &[Field::new("x".into(), ColumnType::int(false))])
    }

    /// A ROW column, a ROW inside it, an ARRAY of ROW, and a MAP of ROW become nested
    /// records named by their paths.
    #[test]
    fn row_columns_become_records_named_by_path() {
        let schema = generate(vec![
            Field::new(
                "c".into(),
                ColumnType::structure(false, &[Field::new("d".into(), point())]),
            ),
            Field::new("a".into(), ColumnType::array(false, point())),
            Field::new(
                "m".into(),
                ColumnType::map(false, ColumnType::varchar(false), point()),
            ),
        ]);
        let c = field(&schema, "c");
        assert_eq!(record_name(c).name, "v_c");
        assert_eq!(record_name(field(c, "d")).name, "v_c_d");
        assert_eq!(*field(field(c, "d"), "x"), AvroSchema::Int);
        let AvroSchema::Array(array) = field(&schema, "a") else {
            panic!("expected an array schema");
        };
        assert_eq!(record_name(&array.items).name, "v_a_item");
        let AvroSchema::Map(map) = field(&schema, "m") else {
            panic!("expected a map schema");
        };
        assert_eq!(record_name(&map.types).name, "v_m_value");
    }

    /// A nullable ROW column is a union of null and its record.
    #[test]
    fn a_nullable_row_is_a_union_with_null() {
        let nullable =
            ColumnType::structure(true, &[Field::new("x".into(), ColumnType::int(false))]);
        let schema = generate(vec![Field::new("c".into(), nullable)]);
        let AvroSchema::Union(union) = field(&schema, "c") else {
            panic!("expected a union schema");
        };
        assert_eq!(union.variants()[0], AvroSchema::Null);
        assert_eq!(record_name(&union.variants()[1]).name, "v_c");
    }

    /// A record name that two paths produce goes to the first path; the next path gets the
    /// first free numeric suffix.
    #[test]
    fn a_record_name_that_two_paths_produce_gets_a_suffix() {
        let schema = generate(vec![
            Field::new("a_b".into(), point()),
            Field::new(
                "a".into(),
                ColumnType::structure(false, &[Field::new("b".into(), point())]),
            ),
            Field::new("a_b_2".into(), point()),
        ]);
        assert_eq!(record_name(field(&schema, "a_b")).name, "v_a_b");
        let a = field(&schema, "a");
        assert_eq!(record_name(a).name, "v_a");
        assert_eq!(record_name(field(a, "b")).name, "v_a_b_2");
        assert_eq!(record_name(field(&schema, "a_b_2")).name, "v_a_b_2_2");
    }

    /// Returns the fullnames of the records in `schema`, depth first.
    fn record_fullnames(schema: &AvroSchema) -> Vec<String> {
        fn walk(schema: &AvroSchema, names: &mut Vec<String>) {
            match schema {
                AvroSchema::Record(record) => {
                    names.push(record.name.fullname(None));
                    for field in &record.fields {
                        walk(&field.schema, names);
                    }
                }
                AvroSchema::Array(array) => walk(&array.items, names),
                AvroSchema::Map(map) => walk(&map.types, names),
                AvroSchema::Union(union) => {
                    for variant in union.variants() {
                        walk(variant, names);
                    }
                }
                _ => {}
            }
        }
        let mut names = Vec::new();
        walk(schema, &mut names);
        names
    }

    /// The nested records of a key schema, which a name such as `v.key` gives a namespace,
    /// share that namespace, so a schema registry that parses the schema names every record
    /// as the encoder does.
    #[test]
    fn records_of_a_key_schema_share_its_namespace() {
        for (namespace, prefix) in [(None, "v"), (Some("com.acme"), "com.acme.v")] {
            let schema = AvroSchemaBuilder::new()
                .with_namespace(namespace)
                .relation_to_avro_schema(&Relation::new(
                    SqlIdentifier::new("v.key", false),
                    vec![
                        Field::new(
                            "c".into(),
                            ColumnType::structure(false, &[Field::new("d".into(), point())]),
                        ),
                        Field::new("a".into(), ColumnType::array(false, point())),
                    ],
                    false,
                    BTreeMap::new(),
                ))
                .unwrap();
            let names = record_fullnames(&schema);
            assert_eq!(
                names,
                ["key", "key_c", "key_c_d", "key_a_item"].map(|name| format!("{prefix}.{name}"))
            );
            let parsed = AvroSchema::parse_str(&schema_json(&schema)).unwrap();
            assert_eq!(record_fullnames(&parsed), names);
        }
    }

    /// Every record of a value schema keeps its fullname when a schema registry parses the
    /// schema, with or without a configured namespace.
    #[test]
    fn record_fullnames_survive_parsing() {
        for namespace in [None, Some("com.acme")] {
            let schema = AvroSchemaBuilder::new()
                .with_namespace(namespace)
                .relation_to_avro_schema(&Relation::new(
                    SqlIdentifier::new("v", false),
                    vec![
                        Field::new("c".into(), point()),
                        Field::new("a".into(), ColumnType::array(true, point())),
                        Field::new(
                            "m".into(),
                            ColumnType::map(false, ColumnType::varchar(false), point()),
                        ),
                    ],
                    false,
                    BTreeMap::new(),
                ))
                .unwrap();
            let parsed = AvroSchema::parse_str(&schema_json(&schema)).unwrap();
            assert_eq!(record_fullnames(&parsed), record_fullnames(&schema));
        }
    }

    /// Refuse INTERVAL columns.
    #[test]
    fn an_interval_column_is_refused() {
        let interval: ColumnType =
            serde_json::from_value(serde_json::json!({"type": "INTERVAL_DAY", "nullable": false}))
                .unwrap();
        let error = AvroSchemaBuilder::new()
            .relation_to_avro_schema(&Relation::new(
                SqlIdentifier::new("v", false),
                vec![Field::new("i".into(), interval)],
                false,
                BTreeMap::new(),
            ))
            .unwrap_err();
        assert_eq!(
            error,
            "error generating Avro schema for field 'i': not implemented: Avro encoding for the \
             SQL interval type"
        );
    }

    #[test]
    fn missing_nullable_field_does_not_stop_validation() {
        let avro_schema =
            AvroSchema::parse_str(r#"{"type":"record","name":"input","fields":[]}"#).unwrap();
        let struct_schema = vec![
            Field::new(
                SqlIdentifier::new("optional", false),
                ColumnType::bigint(true),
            ),
            Field::new(
                SqlIdentifier::new("required", false),
                ColumnType::bigint(false),
            ),
        ];

        let error = validate_struct_schema(&avro_schema, &AvroSchemaRefs::new(), &struct_schema)
            .unwrap_err();
        assert_eq!(error, "column 'required' is missing in the Avro schema");
    }
}
