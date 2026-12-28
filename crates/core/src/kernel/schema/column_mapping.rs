//! Column mapping annotations of table schemas

use std::borrow::Cow;
use std::sync::Arc;

use delta_kernel::table_features::{
    ColumnMappingMode, assign_column_mapping_metadata, find_max_column_id_in_schema,
    validate_schema_column_mapping,
};
use delta_kernel::transforms::{SchemaTransform, transform_output_type};

use super::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, StructField, StructType,
};
use crate::DeltaResult;
use crate::kernel::{Metadata, MetadataExt as _};

/// The table property with the largest column id the table has assigned so far.
pub(crate) const COLUMN_MAPPING_MAX_COLUMN_ID: &str = "delta.columnMapping.maxColumnId";

/// Every annotation that only means something on a column-mapped table.
const COLUMN_MAPPING_KEYS: [ColumnMetadataKey; 5] = [
    ColumnMetadataKey::ColumnMappingId,
    ColumnMetadataKey::ColumnMappingPhysicalName,
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldId,
    ColumnMetadataKey::ParquetFieldNestedIds,
];

/// The ids of array elements and map keys and values. Only tables with Iceberg compatibility need
/// them, and Kernel does not assign column ids to a schema that carries them.
const NESTED_ID_KEYS: [ColumnMetadataKey; 2] = [
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldNestedIds,
];

/// Removes the given annotations from every field, nested fields included.
struct DropFieldMetadata(&'static [ColumnMetadataKey]);

impl<'a> SchemaTransform<'a> for DropFieldMetadata {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        let mut field = self.recurse_into_struct_field(field).into_owned();
        for key in self.0 {
            field.metadata.remove(key.as_ref());
        }
        Cow::Owned(field)
    }
}

/// Removes the column mapping annotations from every field, nested fields included.
pub(crate) fn drop_column_mapping_metadata(schema: &StructType) -> StructType {
    DropFieldMetadata(&COLUMN_MAPPING_KEYS)
        .transform_struct(schema)
        .into_owned()
}

/// Gives every field of `schema` that has no column id or physical name a new one.
///
/// The fields that are annotated keep their column id and physical name. With `nested_ids`,
/// which a table with Iceberg compatibility needs, every array element and map key and value keeps its
/// id too, or gets a new one. Without it the nested ids are dropped. New ids are counted from the
/// larger of `max_column_id` and the ids in `schema`. Returns the schema with the new
/// `delta.columnMapping.maxColumnId`.
pub(crate) fn assign_missing_column_mapping(
    schema: &StructType,
    max_column_id: Option<i64>,
    mode: ColumnMappingMode,
    nested_ids: bool,
) -> DeltaResult<(StructType, i64)> {
    let mut max_id = find_max_column_id_in_schema(schema)
        .max(max_column_id)
        .unwrap_or(0);
    let without_nested_ids = DropFieldMetadata(&NESTED_ID_KEYS).transform_struct(schema);
    let mut assigned = assign_column_mapping_metadata(&without_nested_ids, &mut max_id, false)?;
    if nested_ids {
        assigned = assign_missing_nested_ids(&assigned, schema, &mut max_id)?;
    }
    validate_schema_column_mapping(&assigned, mode)?;
    Ok((assigned, max_id))
}

/// Puts `schema` into `metadata`, with a column id and physical name on every field that had
/// none, as [`assign_missing_column_mapping`] gives them. New ids are counted from the
/// `delta.columnMapping.maxColumnId` of `metadata`, which is updated.
pub(crate) fn with_column_mapped_schema(
    metadata: Metadata,
    schema: &StructType,
    mode: ColumnMappingMode,
    nested_ids: bool,
) -> DeltaResult<Metadata> {
    let max_column_id = metadata
        .configuration()
        .get(COLUMN_MAPPING_MAX_COLUMN_ID)
        .and_then(|id| id.parse().ok());
    let (schema, max_id) = assign_missing_column_mapping(schema, max_column_id, mode, nested_ids)?;
    Ok(metadata
        .with_schema(Arc::new(schema))?
        .add_config_key(COLUMN_MAPPING_MAX_COLUMN_ID.to_string(), max_id.to_string())?)
}

type NestedIds = serde_json::Map<String, serde_json::Value>;

/// Sets `delta.columnMapping.nested.ids` on every field of `schema` that holds an array or a
/// map. `known` is the same schema before its nested ids were dropped: an id found there is
/// kept, every other array element and map key and value gets a new one.
///
/// Kernel can assign nested ids too, but only to a schema that has none, and a table must
/// keep the ids its data files were written with.
fn assign_missing_nested_ids(
    schema: &StructType,
    known: &StructType,
    max_id: &mut i64,
) -> DeltaResult<StructType> {
    fn slot(path: &str, known: Option<&NestedIds>, ids: &mut NestedIds, max_id: &mut i64) {
        let id = match known.and_then(|known| known.get(path)?.as_i64()) {
            Some(id) => id,
            None => {
                *max_id += 1;
                *max_id
            }
        };
        ids.insert(path.to_string(), id.into());
    }

    /// `path` starts at the physical name of the field that `ids` are collected for.
    fn walk(
        data_type: &DataType,
        known_type: &DataType,
        path: &str,
        known: Option<&NestedIds>,
        ids: &mut NestedIds,
        max_id: &mut i64,
    ) -> DeltaResult<DataType> {
        Ok(match (data_type, known_type) {
            (DataType::Struct(fields), DataType::Struct(known_fields)) => DataType::Struct(
                Box::new(assign_missing_nested_ids(fields, known_fields, max_id)?),
            ),
            (DataType::Array(array), DataType::Array(known_array)) => {
                let element = format!("{path}.element");
                slot(&element, known, ids, max_id);
                DataType::Array(Box::new(ArrayType::new(
                    walk(
                        array.element_type(),
                        known_array.element_type(),
                        &element,
                        known,
                        ids,
                        max_id,
                    )?,
                    array.contains_null(),
                )))
            }
            (DataType::Map(map), DataType::Map(known_map)) => {
                let key = format!("{path}.key");
                slot(&key, known, ids, max_id);
                let key_type = walk(
                    map.key_type(),
                    known_map.key_type(),
                    &key,
                    known,
                    ids,
                    max_id,
                )?;
                let value = format!("{path}.value");
                slot(&value, known, ids, max_id);
                let value_type = walk(
                    map.value_type(),
                    known_map.value_type(),
                    &value,
                    known,
                    ids,
                    max_id,
                )?;
                DataType::Map(Box::new(MapType::new(
                    key_type,
                    value_type,
                    map.value_contains_null(),
                )))
            }
            _ => data_type.clone(),
        })
    }

    let fields = schema
        .fields()
        .zip(known.fields())
        .map(|(field, known_field)| {
            let known = match known_field
                .metadata
                .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
            {
                Some(MetadataValue::Other(serde_json::Value::Object(known))) => Some(known),
                _ => None,
            };
            let mut ids = NestedIds::new();
            let mut field = field.clone();
            field.data_type = walk(
                &field.data_type,
                known_field.data_type(),
                field.physical_name(ColumnMappingMode::Name),
                known,
                &mut ids,
                max_id,
            )?;
            if !ids.is_empty() {
                field.metadata.insert(
                    ColumnMetadataKey::ColumnMappingNestedIds.as_ref().into(),
                    MetadataValue::Other(serde_json::Value::Object(ids)),
                );
            }
            Ok(field)
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(StructType::try_new(fields)?)
}

/// Which fields of the current table schema hand their column id and physical name to the field
/// with the same path in the new schema.
#[derive(Clone, Copy)]
pub(crate) enum ColumnMappingReuse {
    /// Every field that is still there. The existing data files stay in the table, so their
    /// columns must keep resolving.
    Always,
    /// Only the fields whose type did not change. A field with a new type is a new column.
    UnchangedType,
}

/// Annotates `schema` for a column-mapped table whose schema is `current`.
///
/// The annotations on `schema` itself are ignored. Fields found in `current` take theirs from
/// there, as told by `reuse`. All other fields get a new column id, counted from the larger of
/// `max_column_id` and the ids in `current`, and a new physical name. `nested_ids` is described
/// on [`assign_missing_column_mapping`]. Returns the schema with the new
/// `delta.columnMapping.maxColumnId`.
pub(crate) fn assign_column_mapping(
    schema: &StructType,
    current: &StructType,
    max_column_id: Option<i64>,
    mode: ColumnMappingMode,
    reuse: ColumnMappingReuse,
    nested_ids: bool,
) -> DeltaResult<(StructType, i64)> {
    let schema = reuse_struct(&drop_column_mapping_metadata(schema), current, reuse)?;
    let max_column_id = find_max_column_id_in_schema(current).max(max_column_id);
    assign_missing_column_mapping(&schema, max_column_id, mode, nested_ids)
}

fn reuse_struct(
    schema: &StructType,
    current: &StructType,
    reuse: ColumnMappingReuse,
) -> DeltaResult<StructType> {
    let fields = schema
        .fields()
        .map(|field| match current.field(field.name()) {
            Some(current) => reuse_field(field, current, reuse),
            None => Ok(field.clone()),
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(StructType::try_new(fields)?)
}

/// `field` carries no annotations, `current` is the field of the table schema at the same path.
fn reuse_field(
    field: &StructField,
    current: &StructField,
    reuse: ColumnMappingReuse,
) -> DeltaResult<StructField> {
    let mut new_field = field.clone();
    new_field.data_type = reuse_type(field.data_type(), current.data_type(), reuse)?;

    let reused = match reuse {
        ColumnMappingReuse::Always => true,
        ColumnMappingReuse::UnchangedType => {
            *DropFieldMetadata(&COLUMN_MAPPING_KEYS).transform(current.data_type())
                == *field.data_type()
        }
    };
    if reused {
        for key in [
            ColumnMetadataKey::ColumnMappingId,
            ColumnMetadataKey::ColumnMappingPhysicalName,
            ColumnMetadataKey::ColumnMappingNestedIds,
        ] {
            if let Some(value) = current.metadata.get(key.as_ref()) {
                new_field
                    .metadata
                    .insert(key.as_ref().to_string().into(), value.clone());
            }
        }
    }
    Ok(new_field)
}

fn reuse_type(
    data_type: &DataType,
    current: &DataType,
    reuse: ColumnMappingReuse,
) -> DeltaResult<DataType> {
    Ok(match (data_type, current) {
        (DataType::Struct(fields), DataType::Struct(current)) => {
            DataType::Struct(Box::new(reuse_struct(fields, current, reuse)?))
        }
        (DataType::Array(array), DataType::Array(current)) => {
            DataType::Array(Box::new(ArrayType::new(
                reuse_type(array.element_type(), current.element_type(), reuse)?,
                array.contains_null(),
            )))
        }
        (DataType::Map(map), DataType::Map(current)) => DataType::Map(Box::new(MapType::new(
            reuse_type(map.key_type(), current.key_type(), reuse)?,
            reuse_type(map.value_type(), current.value_type(), reuse)?,
            map.value_contains_null(),
        ))),
        _ => data_type.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{column_mapping_test_field, column_mapping_test_field_with_type};

    fn current() -> StructType {
        let address =
            StructType::try_new([column_mapping_test_field("zip", "col-zip", 3)]).unwrap();
        StructType::try_new([
            column_mapping_test_field("id", "col-id", 1),
            column_mapping_test_field_with_type("address", "col-address", 2, address.into()),
        ])
        .unwrap()
    }

    fn nested<'a>(schema: &'a StructType, parent: &str, name: &str) -> Option<&'a StructField> {
        match schema.field(parent)?.data_type() {
            DataType::Struct(fields) => fields.field(name),
            _ => None,
        }
    }

    /// Fields of the current schema keep their annotations whatever the new schema carries, and
    /// added fields continue from the largest id.
    #[test]
    fn test_reuse_always() -> DeltaResult<()> {
        let current = current();
        let address = StructType::try_new([
            StructField::nullable("zip", DataType::LONG),
            StructField::nullable("city", DataType::STRING),
        ])?;
        let schema = StructType::try_new([
            column_mapping_test_field("id", "col-stale", 9),
            StructField::nullable("address", address),
            StructField::nullable("name", DataType::STRING),
        ])?;

        let (schema, max_id) = assign_column_mapping(
            &schema,
            &current,
            Some(5),
            ColumnMappingMode::Name,
            ColumnMappingReuse::Always,
            false,
        )?;

        assert_eq!(schema.field("id"), current.field("id"));
        assert_eq!(
            schema.field("address").map(StructField::metadata),
            current.field("address").map(StructField::metadata)
        );
        assert_eq!(
            nested(&schema, "address", "zip").map(StructField::metadata),
            nested(&current, "address", "zip").map(StructField::metadata)
        );
        assert_eq!(
            nested(&schema, "address", "city").and_then(StructField::column_mapping_id),
            Some(6)
        );
        assert_eq!(
            schema
                .field("name")
                .and_then(StructField::column_mapping_id),
            Some(7)
        );
        assert_eq!(max_id, 7);

        Ok(())
    }

    /// An array column with the id of its element.
    fn tags() -> StructField {
        let tags = ArrayType::new(DataType::STRING, true);
        let mut tags = column_mapping_test_field_with_type("tags", "col-tags", 1, tags.into());
        tags.metadata.insert(
            ColumnMetadataKey::ColumnMappingNestedIds
                .as_ref()
                .to_string()
                .into(),
            MetadataValue::Other(serde_json::json!({"col-tags.element": 2})),
        );
        tags
    }

    fn nested_ids(field: &StructField) -> Option<&MetadataValue> {
        field
            .metadata
            .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
    }

    /// With nested ids, an array element keeps the id it has, and every other array element and
    /// map key and value gets the next free id, also below a struct.
    #[test]
    fn test_assign_missing_keeps_and_adds_nested_ids() -> DeltaResult<()> {
        let attrs = MapType::new(
            DataType::STRING,
            ArrayType::new(DataType::INTEGER, true),
            true,
        );
        let inner = StructType::try_new([StructField::nullable(
            "scores",
            ArrayType::new(DataType::LONG, true),
        )])?;
        let schema = StructType::try_new([
            tags(),
            StructField::nullable("attrs", attrs),
            StructField::nullable("inner", inner),
        ])?;

        let (schema, max_id) =
            assign_missing_column_mapping(&schema, None, ColumnMappingMode::Name, true)?;

        assert_eq!(schema.field("tags"), Some(&tags()));
        // tags and its element hold 1 and 2, then attrs, inner and inner.scores get 3 to 5
        let attrs = schema.field("attrs").unwrap();
        let name = attrs.physical_name(ColumnMappingMode::Name);
        assert_eq!(
            nested_ids(attrs),
            Some(&MetadataValue::Other(serde_json::json!({
                format!("{name}.key"): 6,
                format!("{name}.value"): 7,
                format!("{name}.value.element"): 8,
            })))
        );
        let scores = nested(&schema, "inner", "scores").unwrap();
        let name = scores.physical_name(ColumnMappingMode::Name);
        assert_eq!(
            nested_ids(scores),
            Some(&MetadataValue::Other(
                serde_json::json!({format!("{name}.element"): 9})
            ))
        );
        assert_eq!(nested_ids(schema.field("inner").unwrap()), None);
        assert_eq!(max_id, 9);

        Ok(())
    }

    /// A field that is reused from the current schema keeps its nested ids.
    #[test]
    fn test_reuse_keeps_nested_ids() -> DeltaResult<()> {
        let current = StructType::try_new([tags()])?;
        let schema = StructType::try_new([
            StructField::nullable("tags", ArrayType::new(DataType::STRING, true)),
            StructField::nullable("more", ArrayType::new(DataType::STRING, true)),
        ])?;

        let (schema, max_id) = assign_column_mapping(
            &schema,
            &current,
            Some(2),
            ColumnMappingMode::Name,
            ColumnMappingReuse::Always,
            true,
        )?;

        assert_eq!(schema.field("tags"), Some(&tags()));
        let more = schema.field("more").unwrap();
        assert_eq!(more.column_mapping_id(), Some(3));
        let name = more.physical_name(ColumnMappingMode::Name);
        assert_eq!(
            nested_ids(more),
            Some(&MetadataValue::Other(
                serde_json::json!({format!("{name}.element"): 4})
            ))
        );
        assert_eq!(max_id, 4);

        Ok(())
    }

    /// An annotated array keeps its column id and physical name but not its nested ids, and new
    /// column ids are still counted from above them.
    #[test]
    fn test_assign_missing_drops_nested_ids() -> DeltaResult<()> {
        let schema =
            StructType::try_new([tags(), StructField::nullable("name", DataType::STRING)])?;

        let (schema, max_id) =
            assign_missing_column_mapping(&schema, None, ColumnMappingMode::Name, false)?;

        let tags = schema.field("tags").unwrap();
        assert_eq!(tags.column_mapping_id(), Some(1));
        assert_eq!(nested_ids(tags), None);
        assert_eq!(
            schema
                .field("name")
                .and_then(StructField::column_mapping_id),
            Some(3)
        );
        assert_eq!(max_id, 3);

        Ok(())
    }

    /// A field whose type changed is a new column, a field with the same type is not.
    #[test]
    fn test_reuse_unchanged_type() -> DeltaResult<()> {
        let current = current();
        let address = StructType::try_new([StructField::nullable("zip", DataType::STRING)])?;
        let schema = StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("address", address),
        ])?;

        let (schema, max_id) = assign_column_mapping(
            &schema,
            &current,
            None,
            ColumnMappingMode::Name,
            ColumnMappingReuse::UnchangedType,
            false,
        )?;

        assert_eq!(schema.field("id"), current.field("id"));
        assert_eq!(
            schema
                .field("address")
                .and_then(StructField::column_mapping_id),
            Some(4)
        );
        assert_eq!(
            nested(&schema, "address", "zip").and_then(StructField::column_mapping_id),
            Some(5)
        );
        assert_eq!(max_id, 5);

        Ok(())
    }
}
