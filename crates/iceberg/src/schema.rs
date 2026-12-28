//! The Iceberg schema of a Delta table

use std::sync::Arc;

use delta_kernel::table_features::ColumnMappingMode;
use deltalake_core::kernel::{
    ColumnMetadataKey, DataType, MetadataValue, PrimitiveType as DeltaPrimitiveType, StructField,
    StructType as DeltaStructType,
};
use iceberg_spec::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, Type,
};

use crate::{Error, Result};

/// The Iceberg id of a column: its column mapping id, which is also its field id in the data
/// files.
pub(crate) fn field_id(field: &StructField) -> Result<i32> {
    field
        .column_mapping_id()
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| Error::Unsupported(format!("column '{}' has no column id", field.name())))
}

/// The name of a column in the data files, the partition values and the file statistics.
pub(crate) fn physical_name(field: &StructField) -> &str {
    field.physical_name(ColumnMappingMode::Name)
}

/// The id of an array element or of a map key or value below `field`, which the field keeps
/// under a path from its physical name, such as `col-1.element` or `col-2.value.key`.
fn nested_id(field: &StructField, path: &str) -> Result<i32> {
    let ids = field
        .metadata()
        .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref());
    match ids {
        Some(MetadataValue::Other(ids)) => ids[path].as_i64().and_then(|id| id.try_into().ok()),
        _ => None,
    }
    .ok_or_else(|| {
        let name = field.name();
        Error::Unsupported(format!("column '{name}' has no field id for '{path}'"))
    })
}

/// The Iceberg type that holds the values of a Delta primitive type.
fn primitive_type(primitive: &DeltaPrimitiveType) -> Option<PrimitiveType> {
    Some(match primitive {
        DeltaPrimitiveType::Boolean => PrimitiveType::Boolean,
        DeltaPrimitiveType::Byte | DeltaPrimitiveType::Short | DeltaPrimitiveType::Integer => {
            PrimitiveType::Int
        }
        DeltaPrimitiveType::Long => PrimitiveType::Long,
        DeltaPrimitiveType::Float => PrimitiveType::Float,
        DeltaPrimitiveType::Double => PrimitiveType::Double,
        DeltaPrimitiveType::Date => PrimitiveType::Date,
        DeltaPrimitiveType::Timestamp => PrimitiveType::Timestamptz,
        DeltaPrimitiveType::TimestampNtz => PrimitiveType::Timestamp,
        DeltaPrimitiveType::String => PrimitiveType::String,
        DeltaPrimitiveType::Binary => PrimitiveType::Binary,
        DeltaPrimitiveType::Decimal(decimal) => PrimitiveType::Decimal {
            precision: decimal.precision().into(),
            scale: decimal.scale().into(),
        },
        _ => return None,
    })
}

/// The Iceberg schema for the schema of a column-mapped Delta table, with the ids of the Delta
/// schema.
pub(crate) fn schema(schema: &DeltaStructType) -> Result<Schema> {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(fields(schema)?);
    Ok(schema.build()?)
}

fn fields(schema: &DeltaStructType) -> Result<Vec<NestedFieldRef>> {
    let field = |field: &StructField| {
        let field_type = iceberg_type(field.data_type(), field, physical_name(field))?;
        let (id, required) = (field_id(field)?, !field.is_nullable());
        Ok(Arc::new(NestedField::new(
            id,
            field.name(),
            field_type,
            required,
        )))
    };
    schema.fields().map(field).collect()
}

/// The Iceberg type for a type at `path` below `field`.
fn iceberg_type(data_type: &DataType, field: &StructField, path: &str) -> Result<Type> {
    let nested = |slot: &str, data_type: &DataType| -> Result<(i32, Type)> {
        let path = format!("{path}.{slot}");
        Ok((
            nested_id(field, &path)?,
            iceberg_type(data_type, field, &path)?,
        ))
    };
    Ok(match data_type {
        DataType::Struct(struct_type) => StructType::new(fields(struct_type)?).into(),
        DataType::Array(array) => {
            let (id, element) = nested("element", array.element_type())?;
            let element = NestedField::list_element(id, element, !array.contains_null());
            ListType::new(element.into()).into()
        }
        DataType::Map(map) => {
            let (key_id, key) = nested("key", map.key_type())?;
            let (value_id, value) = nested("value", map.value_type())?;
            let key = NestedField::map_key_element(key_id, key);
            let value = NestedField::map_value_element(value_id, value, !map.value_contains_null());
            MapType::new(key.into(), value.into()).into()
        }
        _ => {
            let primitive = match data_type {
                DataType::Primitive(primitive) => primitive_type(primitive),
                _ => None,
            };
            let unsupported = || {
                let name = field.name();
                Error::Unsupported(format!(
                    "column '{name}' has type {data_type}, which Iceberg format version 2 does not have"
                ))
            };
            primitive.ok_or_else(unsupported)?.into()
        }
    })
}

/// Delta schemas for tests, with the column mapping metadata of their fields.
#[cfg(test)]
pub(crate) mod test_utils {
    use serde_json::{Value, json};

    use super::*;

    /// A nullable field with id `id` and physical name `col-<id>`.
    pub(crate) fn field(name: &str, data_type: Value, id: i64, nested_ids: Value) -> Value {
        json!({"name": name, "type": data_type, "nullable": true, "metadata": {
            "delta.columnMapping.id": id,
            "delta.columnMapping.physicalName": format!("col-{id}"),
            "delta.columnMapping.nested.ids": nested_ids,
        }})
    }

    pub(crate) fn struct_type(fields: Value) -> Value {
        json!({"type": "struct", "fields": fields})
    }

    pub(crate) fn schema(fields: Value) -> DeltaStructType {
        serde_json::from_value(struct_type(fields)).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::test_utils::{field, struct_type};
    use super::*;

    #[test]
    fn test_schema_keeps_the_delta_ids() -> Result<(), Box<dyn std::error::Error>> {
        let points = json!({"type": "array", "elementType": "double", "containsNull": false});
        let attrs = json!({
            "type": "map", "keyType": "string", "valueContainsNull": true,
            "valueType": {"type": "array", "elementType": "timestamp", "containsNull": true},
        });
        let mut id = field("id", json!("short"), 1, json!({}));
        id["nullable"] = json!(false);
        let delta_schema = test_utils::schema(json!([
            id,
            field(
                "attrs",
                attrs,
                2,
                json!({"col-2.key": 5, "col-2.value": 6, "col-2.value.element": 8}),
            ),
            field(
                "inner",
                struct_type(json!([field(
                    "points",
                    points,
                    4,
                    json!({"col-4.element": 7})
                )])),
                3,
                json!({}),
            ),
        ]));

        assert_eq!(
            serde_json::to_value(schema(&delta_schema)?)?,
            json!({"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "int"},
                {"id": 2, "name": "attrs", "required": false, "type": {
                    "type": "map", "key-id": 5, "key": "string",
                    "value-id": 6, "value-required": false, "value": {
                        "type": "list", "element-id": 8, "element-required": false,
                        "element": "timestamptz",
                    },
                }},
                {"id": 3, "name": "inner", "required": false, "type": {
                    "type": "struct", "fields": [
                        {"id": 4, "name": "points", "required": false, "type": {
                            "type": "list", "element-id": 7, "element-required": true,
                            "element": "double",
                        }},
                    ],
                }},
            ]})
        );
        Ok(())
    }

    #[test]
    fn test_schema_needs_every_id() {
        let tags = json!({"type": "array", "elementType": "string", "containsNull": true});
        let mut no_column_id = field("id", json!("long"), 1, json!({}));
        no_column_id["metadata"] = json!({});
        for (field, message) in [
            (no_column_id, "column 'id' has no column id"),
            (
                field("tags", tags, 1, json!({})),
                "column 'tags' has no field id for 'col-1.element'",
            ),
            (
                field("nothing", json!("void"), 1, json!({})),
                "column 'nothing' has type void, which Iceberg format version 2 does not have",
            ),
        ] {
            let error = schema(&test_utils::schema(json!([field])));
            assert!(
                matches!(&error, Err(Error::Unsupported(found)) if found == message),
                "{error:?}"
            );
        }
    }
}
