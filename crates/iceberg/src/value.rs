//! Partition values and column statistics of Delta files as Iceberg values

use apache_avro::Decimal;
use apache_avro::types::Value as AvroValue;
use chrono::{DateTime, NaiveDateTime};
use delta_kernel::expressions::Scalar;
use deltalake_core::kernel::PrimitiveType;
use serde_json::{Value, json};

use crate::{Error, Result};

/// Delta writers keep the timestamps in file statistics to the millisecond.
const MICROS_PER_MILLI: i64 = 1000;
/// A JSON number holds this many decimal digits without loss.
const EXACT_JSON_DIGITS: u8 = 15;

/// Which end of the value range of a column a statistic is.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Bound {
    Lower,
    Upper,
}

/// The value of a partition column, from its string in the Delta log. Null and the empty string
/// are both the null value.
pub(crate) fn partition_value(
    primitive: &PrimitiveType,
    raw: Option<&str>,
) -> Result<Option<Scalar>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let scalar = primitive
        .parse_scalar(raw)
        .map_err(|e| Error::Unsupported(format!("partition value '{raw}': {e}")))?;
    Ok(normalize(scalar))
}

/// The value that the file statistics give as the bound of a column. `None` when the statistic
/// can not be turned into an exact bound.
pub(crate) fn stat_value(primitive: &PrimitiveType, stat: &Value, bound: Bound) -> Option<Scalar> {
    let scalar = match (primitive, stat) {
        (PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer, _) => {
            Scalar::Integer(i32::try_from(stat.as_i64()?).ok()?)
        }
        (PrimitiveType::Long, _) => Scalar::Long(stat.as_i64()?),
        (PrimitiveType::Float, _) => Scalar::Float(stat.as_f64()? as f32),
        (PrimitiveType::Double, _) => Scalar::Double(stat.as_f64()?),
        (PrimitiveType::Boolean, _) => Scalar::Boolean(stat.as_bool()?),
        (PrimitiveType::String, Value::String(value)) => Scalar::String(value.clone()),
        (PrimitiveType::Date, Value::String(value)) => primitive.parse_scalar(value).ok()?,
        (PrimitiveType::Timestamp, Value::String(value)) => {
            Scalar::Timestamp(timestamp_micros(value, bound)?)
        }
        (PrimitiveType::TimestampNtz, Value::String(value)) => {
            Scalar::TimestampNtz(timestamp_micros(value, bound)?)
        }
        (PrimitiveType::Decimal(decimal), Value::Number(value))
            if decimal.precision() <= EXACT_JSON_DIGITS =>
        {
            let bits = unscaled(&value.to_string(), decimal.scale())?;
            Scalar::decimal(bits, decimal.precision(), decimal.scale()).ok()?
        }
        _ => return None,
    };
    normalize(scalar)
}

fn normalize(scalar: Scalar) -> Option<Scalar> {
    match scalar {
        Scalar::Null(_) => None,
        Scalar::Byte(value) => Some(Scalar::Integer(value.into())),
        Scalar::Short(value) => Some(Scalar::Integer(value.into())),
        scalar => Some(scalar),
    }
}

/// The unscaled value of a decimal number in plain notation, when the scale holds all its digits.
fn unscaled(number: &str, scale: u8) -> Option<i128> {
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let scale = usize::from(scale);
    if fraction.len() > scale || !fraction.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    format!("{whole}{fraction:0<scale$}").parse().ok()
}

/// Microseconds since the epoch for a timestamp in file statistics. An upper bound that is whole
/// milliseconds is moved to the end of its millisecond, as the writer may have cut it down.
fn timestamp_micros(value: &str, bound: Bound) -> Option<i64> {
    let micros = DateTime::parse_from_rfc3339(value)
        .map(|timestamp| timestamp.timestamp_micros())
        .or_else(|_| {
            NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
                .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f"))
                .map(|timestamp| timestamp.and_utc().timestamp_micros())
        })
        .ok()?;
    if bound == Bound::Upper && micros % MICROS_PER_MILLI == 0 {
        micros.checked_add(MICROS_PER_MILLI - 1)
    } else {
        Some(micros)
    }
}

/// The Iceberg single-value serialization, which column and partition bounds are stored in.
pub(crate) fn bound_bytes(scalar: &Scalar) -> Option<Vec<u8>> {
    Some(match scalar {
        Scalar::Boolean(value) => vec![u8::from(*value)],
        Scalar::Integer(value) | Scalar::Date(value) => value.to_le_bytes().to_vec(),
        Scalar::Long(value) | Scalar::Timestamp(value) | Scalar::TimestampNtz(value) => {
            value.to_le_bytes().to_vec()
        }
        Scalar::Float(value) if !value.is_nan() => value.to_le_bytes().to_vec(),
        Scalar::Double(value) if !value.is_nan() => value.to_le_bytes().to_vec(),
        Scalar::String(value) => value.as_bytes().to_vec(),
        Scalar::Binary(value) => value.clone(),
        Scalar::Decimal(value) => {
            let bytes = value.bits().to_be_bytes();
            let sign = if value.bits() < 0 { 0xff } else { 0x00 };
            let redundant = bytes
                .windows(2)
                .take_while(|pair| pair[0] == sign && (pair[1] & 0x80) == (sign & 0x80))
                .count();
            bytes[redundant..].to_vec()
        }
        _ => return None,
    })
}

/// The bytes that a decimal of this precision takes in a manifest.
fn decimal_size(precision: u8) -> usize {
    let max = 10_i128.pow(precision.into()) - 1;
    (1..16_usize)
        .find(|bytes| max < 1_i128 << (8 * bytes - 1))
        .unwrap_or(16)
}

/// The Avro type that the values of a partition column have in a manifest.
pub(crate) fn avro_type(primitive: &PrimitiveType) -> Option<Value> {
    Some(match primitive {
        PrimitiveType::Boolean => json!("boolean"),
        PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer => json!("int"),
        PrimitiveType::Long => json!("long"),
        PrimitiveType::Float => json!("float"),
        PrimitiveType::Double => json!("double"),
        PrimitiveType::String => json!("string"),
        PrimitiveType::Binary => json!("bytes"),
        PrimitiveType::Date => json!({"type": "int", "logicalType": "date"}),
        PrimitiveType::Timestamp | PrimitiveType::TimestampNtz => {
            json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        PrimitiveType::Decimal(decimal) => json!({
            "type": "fixed",
            "name": format!("decimal_{}_{}", decimal.precision(), decimal.scale()),
            "size": decimal_size(decimal.precision()),
            "logicalType": "decimal",
            "precision": decimal.precision(),
            "scale": decimal.scale(),
        }),
        _ => return None,
    })
}

/// The Avro value of a partition value, for the type that [`avro_type`] gives its column.
pub(crate) fn avro_value(scalar: &Scalar) -> Result<AvroValue> {
    Ok(match scalar {
        Scalar::Boolean(value) => AvroValue::Boolean(*value),
        Scalar::Integer(value) => AvroValue::Int(*value),
        Scalar::Long(value) => AvroValue::Long(*value),
        Scalar::Float(value) => AvroValue::Float(*value),
        Scalar::Double(value) => AvroValue::Double(*value),
        Scalar::String(value) => AvroValue::String(value.clone()),
        Scalar::Binary(value) => AvroValue::Bytes(value.clone()),
        Scalar::Date(value) => AvroValue::Date(*value),
        Scalar::Timestamp(value) | Scalar::TimestampNtz(value) => {
            AvroValue::TimestampMicros(*value)
        }
        Scalar::Decimal(value) => {
            let bytes = value.bits().to_be_bytes();
            let size = decimal_size(value.precision());
            AvroValue::Decimal(Decimal::new(&bytes[bytes.len() - size..])?)
        }
        other => {
            return Err(Error::Unsupported(format!(
                "partition value {other:?} has no Iceberg type"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use deltalake_core::kernel::DecimalType;

    use super::*;

    fn decimal(precision: u8, scale: u8) -> PrimitiveType {
        PrimitiveType::Decimal(DecimalType::try_new(precision, scale).unwrap())
    }

    #[test]
    fn test_partition_values() -> Result<()> {
        assert_eq!(partition_value(&PrimitiveType::String, None)?, None);
        assert_eq!(partition_value(&PrimitiveType::String, Some(""))?, None);
        assert_eq!(
            partition_value(&PrimitiveType::Short, Some("7"))?,
            Some(Scalar::Integer(7))
        );
        assert_eq!(
            partition_value(&PrimitiveType::Date, Some("1970-01-11"))?,
            Some(Scalar::Date(10))
        );
        assert_eq!(
            partition_value(&PrimitiveType::Timestamp, Some("1970-01-01 00:00:01.5"))?,
            Some(Scalar::Timestamp(1_500_000))
        );
        assert!(partition_value(&PrimitiveType::Integer, Some("seven")).is_err());
        Ok(())
    }

    #[test]
    fn test_stat_values() {
        let stat = |primitive, value, bound| stat_value(&primitive, &value, bound);
        assert_eq!(
            stat(PrimitiveType::Byte, json!(3), Bound::Lower),
            Some(Scalar::Integer(3))
        );
        assert_eq!(
            stat(PrimitiveType::Integer, json!(1_i64 << 40), Bound::Lower),
            None
        );
        assert_eq!(
            stat(PrimitiveType::Date, json!("1970-01-02"), Bound::Upper),
            Some(Scalar::Date(1))
        );
        // The upper bound covers the microseconds that the writer dropped.
        for (bound, micros) in [(Bound::Lower, 1_000_000), (Bound::Upper, 1_000_999)] {
            assert_eq!(
                stat(
                    PrimitiveType::Timestamp,
                    json!("1970-01-01T00:00:01.000Z"),
                    bound
                ),
                Some(Scalar::Timestamp(micros))
            );
        }
        assert_eq!(
            stat(
                PrimitiveType::TimestampNtz,
                json!("1970-01-01T00:00:00.000123"),
                Bound::Upper
            ),
            Some(Scalar::TimestampNtz(123))
        );
        assert_eq!(
            stat(decimal(5, 2), json!(-1.5), Bound::Lower).and_then(|value| bound_bytes(&value)),
            Some(vec![0xff, 0x6a])
        );
        assert_eq!(
            stat(decimal(5, 2), json!(12), Bound::Lower).and_then(|value| bound_bytes(&value)),
            Some(vec![0x04, 0xb0])
        );
        assert_eq!(stat(decimal(5, 2), json!(1.555), Bound::Lower), None);
        assert_eq!(stat(decimal(5, 2), json!(1e-7), Bound::Lower), None);
        assert_eq!(stat(decimal(20, 2), json!(1.5), Bound::Lower), None);
        assert_eq!(stat(PrimitiveType::Long, json!("1"), Bound::Lower), None);
    }

    #[test]
    fn test_bound_bytes() {
        assert_eq!(bound_bytes(&Scalar::Integer(1)), Some(vec![1, 0, 0, 0]));
        assert_eq!(bound_bytes(&Scalar::Timestamp(-1)), Some(vec![0xff; 8]));
        assert_eq!(
            bound_bytes(&Scalar::String("ab".into())),
            Some(b"ab".to_vec())
        );
        assert_eq!(bound_bytes(&Scalar::Double(f64::NAN)), None);
        for (bits, bytes) in [
            (0, vec![0x00]),
            (127, vec![0x7f]),
            (128, vec![0x00, 0x80]),
            (-128, vec![0x80]),
            (-129, vec![0xff, 0x7f]),
        ] {
            let value = Scalar::decimal(bits, 10, 0).unwrap();
            assert_eq!(bound_bytes(&value), Some(bytes), "{bits}");
        }
    }

    #[test]
    fn test_decimal_partition_values_fill_the_fixed_size() -> Result<()> {
        assert_eq!(
            [1, 2, 3, 9, 10, 18, 19, 38].map(decimal_size),
            [1, 1, 2, 4, 5, 8, 9, 16]
        );
        let value = partition_value(&decimal(9, 2), Some("-1.50"))?.unwrap();
        assert_eq!(
            avro_value(&value)?,
            AvroValue::Decimal(Decimal::new([0xff, 0xff, 0xff, 0x6a])?)
        );
        Ok(())
    }
}
