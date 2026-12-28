//! The Iceberg schema of a Delta table

use delta_kernel::table_features::ColumnMappingMode;
use deltalake_core::kernel::{
    ColumnMetadataKey, DataType, MetadataValue, PrimitiveType, StructField, StructType,
};
use serde_json::{Value, json};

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

/// The name of the Iceberg type that holds the values of a Delta primitive type.
fn type_name(primitive: &PrimitiveType) -> Option<String> {
    Some(match primitive {
        PrimitiveType::Boolean => "boolean".into(),
        PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer => "int".into(),
        PrimitiveType::Long => "long".into(),
        PrimitiveType::Float => "float".into(),
        PrimitiveType::Double => "double".into(),
        PrimitiveType::Date => "date".into(),
        PrimitiveType::Timestamp => "timestamptz".into(),
        PrimitiveType::TimestampNtz => "timestamp".into(),
        PrimitiveType::String => "string".into(),
        PrimitiveType::Binary => "binary".into(),
        PrimitiveType::Decimal(decimal) => {
            format!("decimal({}, {})", decimal.precision(), decimal.scale())
        }
        _ => return None,
    })
}

/// The Iceberg struct type for the schema of a column-mapped Delta table, in the JSON form of
/// the table metadata.
pub(crate) fn struct_json(schema: &StructType) -> Result<Value> {
    let fields = schema
        .fields()
        .map(|field| {
            Ok(json!({
                "id": field_id(field)?,
                "name": field.name(),
                "required": !field.is_nullable(),
                "type": type_json(field.data_type(), field, physical_name(field))?,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"type": "struct", "fields": fields}))
}

/// The Iceberg type for a type at `path` below `field`.
fn type_json(data_type: &DataType, field: &StructField, path: &str) -> Result<Value> {
    let nested = |slot: &str, data_type: &DataType| -> Result<(i32, Value)> {
        let path = format!("{path}.{slot}");
        Ok((
            nested_id(field, &path)?,
            type_json(data_type, field, &path)?,
        ))
    };
    Ok(match data_type {
        DataType::Struct(fields) => struct_json(fields)?,
        DataType::Array(array) => {
            let (element_id, element) = nested("element", array.element_type())?;
            json!({
                "type": "list",
                "element-id": element_id,
                "element-required": !array.contains_null(),
                "element": element,
            })
        }
        DataType::Map(map) => {
            let (key_id, key) = nested("key", map.key_type())?;
            let (value_id, value) = nested("value", map.value_type())?;
            json!({
                "type": "map",
                "key-id": key_id,
                "key": key,
                "value-id": value_id,
                "value-required": !map.value_contains_null(),
                "value": value,
            })
        }
        DataType::Primitive(primitive) if type_name(primitive).is_some() => {
            json!(type_name(primitive))
        }
        _ => {
            return Err(Error::Unsupported(format!(
                "column '{}' has type {data_type}, which Iceberg format version 2 does not have",
                field.name()
            )));
        }
    })
}

/// Delta schemas for tests, with the column mapping metadata of their fields.
#[cfg(test)]
pub(crate) mod test_utils {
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

    pub(crate) fn schema(fields: Value) -> StructType {
        serde_json::from_value(struct_type(fields)).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::test_utils::*;
    use super::*;

    #[test]
    fn test_schema_keeps_the_delta_ids() -> Result<()> {
        let points = json!({"type": "array", "elementType": "double", "containsNull": false});
        let attrs = json!({
            "type": "map", "keyType": "string", "valueContainsNull": true,
            "valueType": {"type": "array", "elementType": "timestamp", "containsNull": true},
        });
        let mut id = field("id", json!("short"), 1, json!({}));
        id["nullable"] = json!(false);
        let schema = schema(json!([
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
            struct_json(&schema)?,
            json!({"type": "struct", "fields": [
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
            let error = struct_json(&schema(json!([field])));
            assert!(
                matches!(&error, Err(Error::Unsupported(found)) if found == message),
                "{error:?}"
            );
        }
    }
}
