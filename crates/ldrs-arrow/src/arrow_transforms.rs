use std::sync::Arc;

use anyhow::Context;
use arrow::{
    array::AsArray,
    buffer::Buffer,
    compute::CastOptions,
    datatypes::{Decimal32Type, Decimal64Type, Decimal128Type, Int32Type, Int64Type},
    util::display::FormatOptions,
};
use arrow_array::{
    Array, ArrayRef, BinaryArrayType, FixedSizeBinaryArray, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringArrayType,
    StringViewArray,
};
use arrow_schema::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION, DataType, Field,
    SchemaRef,
    extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType},
};

use crate::{ScaledInt, UtcTimestamp};

pub fn fast_pow10(exp: i32) -> f64 {
    match exp {
        0 => 1.0,
        1 => 10.0,
        2 => 100.0,
        3 => 1_000.0,
        4 => 10_000.0,
        5 => 100_000.0,
        6 => 1_000_000.0,
        7 => 10_000_000.0,
        8 => 100_000_000.0,
        9 => 1_000_000_000.0,
        10 => 10_000_000_000.0,
        11 => 100_000_000_000.0,
        12 => 1_000_000_000_000.0,
        13 => 10_000_000_000_000.0,
        14 => 100_000_000_000_000.0,
        15 => 1_000_000_000_000_000.0,
        16 => 10_000_000_000_000_000.0,
        17 => 100_000_000_000_000_000.0,
        18 => 1_000_000_000_000_000_000.0,
        _ => 10_f64.powi(exp),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrowCustomTransform {
    Uuid,
    UuidToString {
        target_type: arrow_schema::DataType,
    },
    Double {
        scale: i32,
    },
    RescaleDecimal {
        precision: u8,
        scale: i8,
        target_type: arrow_schema::DataType,
    },
    IntToDecimal {
        scale: i8,
        target_type: arrow_schema::DataType,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrowColumnTransformStrategy {
    ArrowCast { target_type: arrow_schema::DataType },
    Custom(ArrowCustomTransform),
}

/// The decimal type with the narrowest storage that holds `precision`.
pub fn decimal_datatype(precision: u8, scale: i8) -> DataType {
    match precision {
        ..=DECIMAL32_MAX_PRECISION => DataType::Decimal32(precision, scale),
        ..=DECIMAL64_MAX_PRECISION => DataType::Decimal64(precision, scale),
        ..=DECIMAL128_MAX_PRECISION => DataType::Decimal128(precision, scale),
        _ => DataType::Decimal256(precision, scale),
    }
}

/// The target for a `source` column: the type its extension declares, else the source unchanged.
pub fn default_target(source: &Field) -> Field {
    match declared_type(source) {
        Some(data_type) => {
            let mut metadata = source.metadata().clone();
            metadata.remove(EXTENSION_TYPE_NAME_KEY);
            metadata.remove(EXTENSION_TYPE_METADATA_KEY);
            source
                .clone()
                .with_data_type(data_type)
                .with_metadata(metadata)
        }
        None => source.clone(),
    }
}

fn declared_type(source: &Field) -> Option<DataType> {
    match source.extension_type_name() {
        Some(ScaledInt::NAME) => {
            scaled_int(source).map(|ext| decimal_datatype(ext.precision, ext.scale))
        }
        Some(UtcTimestamp::NAME) => match source.data_type() {
            DataType::Timestamp(unit, None) => Some(DataType::Timestamp(*unit, Some("UTC".into()))),
            _ => None,
        },
        _ => None,
    }
}

fn is_uuid(field: &Field) -> bool {
    field.extension_type_name() == Some(arrow_schema::extension::Uuid::NAME)
}

fn scaled_int(field: &Field) -> Option<ScaledInt> {
    field.try_extension_type::<ScaledInt>().ok()
}

/// The transform that turns a `source` column into the `target` field, or `None` when the column
/// passes through unchanged.
pub fn build_arrow_transform_strategy(
    source: &Field,
    target: &Field,
) -> Result<Option<ArrowColumnTransformStrategy>, anyhow::Error> {
    let (src, tgt) = (source.data_type(), target.data_type());
    match (src, tgt) {
        (
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView,
            DataType::FixedSizeBinary(16),
        ) if is_uuid(target) => Ok(Some(ArrowColumnTransformStrategy::Custom(
            ArrowCustomTransform::Uuid,
        ))),
        (_, DataType::FixedSizeBinary(16)) if is_uuid(target) && src != tgt => Err(
            anyhow::anyhow!("column '{}' cannot become a uuid from {src}", source.name()),
        ),
        (
            DataType::FixedSizeBinary(16),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) if is_uuid(source) => Ok(Some(ArrowColumnTransformStrategy::Custom(
            ArrowCustomTransform::UuidToString {
                target_type: tgt.clone(),
            },
        ))),
        _ => match scaled_int(source) {
            Some(ext) if ext.scale > 0 => scaled_int_strategy(source, ext, tgt),
            _ if src == tgt => Ok(None),
            _ => arrow_cast(source, tgt),
        },
    }
}

/// An integer column holding a decimal already multiplied by 10^scale.
fn scaled_int_strategy(
    source: &Field,
    ext: ScaledInt,
    tgt: &DataType,
) -> Result<Option<ArrowColumnTransformStrategy>, anyhow::Error> {
    match tgt {
        DataType::Decimal32(_, target_scale)
        | DataType::Decimal64(_, target_scale)
        | DataType::Decimal128(_, target_scale)
        | DataType::Decimal256(_, target_scale)
            if *target_scale == ext.scale =>
        {
            Ok(Some(ArrowColumnTransformStrategy::Custom(
                ArrowCustomTransform::IntToDecimal {
                    scale: ext.scale,
                    target_type: tgt.clone(),
                },
            )))
        }
        DataType::Float64 => Ok(Some(ArrowColumnTransformStrategy::Custom(
            ArrowCustomTransform::Double {
                scale: ext.scale.into(),
            },
        ))),
        _ if arrow::compute::can_cast_types(
            &DataType::Decimal128(ext.precision, ext.scale),
            tgt,
        ) =>
        {
            Ok(Some(ArrowColumnTransformStrategy::Custom(
                ArrowCustomTransform::RescaleDecimal {
                    precision: ext.precision,
                    scale: ext.scale,
                    target_type: tgt.clone(),
                },
            )))
        }
        _ => Err(anyhow::anyhow!(
            "column '{}' cannot cast from decimal({}, {}) to {tgt}",
            source.name(),
            ext.precision,
            ext.scale
        )),
    }
}

fn arrow_cast(
    source: &Field,
    tgt: &DataType,
) -> Result<Option<ArrowColumnTransformStrategy>, anyhow::Error> {
    match arrow::compute::can_cast_types(source.data_type(), tgt) {
        true => Ok(Some(ArrowColumnTransformStrategy::ArrowCast {
            target_type: tgt.clone(),
        })),
        false => Err(anyhow::anyhow!(
            "column '{}' cannot cast from {} to {tgt}",
            source.name(),
            source.data_type()
        )),
    }
}

pub fn transform_batch(
    batch: &RecordBatch,
    strategies: &[Option<ArrowColumnTransformStrategy>],
    target_schema: SchemaRef,
) -> Result<RecordBatch, anyhow::Error> {
    let columns = batch
        .columns()
        .iter()
        .zip(strategies.iter())
        .map(|(col, strategy)| match strategy {
            None => Ok(Arc::clone(col)),
            Some(ArrowColumnTransformStrategy::ArrowCast { target_type }) => {
                arrow::compute::cast_with_options(
                    col,
                    target_type,
                    &CastOptions {
                        safe: false,
                        format_options: FormatOptions::default(),
                    },
                )
                .with_context(|| format!("Failed to cast column to type {:?} ", target_type))
            }
            Some(ArrowColumnTransformStrategy::Custom(custom)) => {
                apply_custom_transform(col, custom)
            }
        })
        .collect::<Result<Vec<ArrayRef>, anyhow::Error>>()?;

    RecordBatch::try_new(target_schema, columns)
        .with_context(|| "Failed to create RecordBatch with schema")
}

fn apply_custom_transform(
    col: &ArrayRef,
    transform: &ArrowCustomTransform,
) -> Result<ArrayRef, anyhow::Error> {
    match transform {
        ArrowCustomTransform::Uuid => match col.data_type() {
            DataType::Utf8 => string_to_uuid_array(col.as_string::<i32>()),
            DataType::LargeUtf8 => string_to_uuid_array(col.as_string::<i64>()),
            DataType::Utf8View => string_to_uuid_array(col.as_string_view()),
            DataType::Binary => binary_to_uuid_array(col.as_binary::<i32>()),
            DataType::LargeBinary => binary_to_uuid_array(col.as_binary::<i64>()),
            DataType::BinaryView => binary_to_uuid_array(col.as_binary_view()),
            dt => Err(anyhow::anyhow!(
                "uuid expects a string or binary column, found {dt}"
            )),
        },
        ArrowCustomTransform::UuidToString { target_type } => {
            let uuid_arr = col.as_fixed_size_binary_opt().ok_or_else(|| {
                anyhow::anyhow!(
                    "uuid to string expects a fixed size binary column, found {}",
                    col.data_type()
                )
            })?;
            uuid_to_string_array(uuid_arr, target_type)
        }
        ArrowCustomTransform::Double { scale } => int_to_double_array(col, *scale),
        ArrowCustomTransform::RescaleDecimal {
            precision,
            scale,
            target_type,
        } => rescale_decimal_array(col, *precision, *scale, target_type),
        ArrowCustomTransform::IntToDecimal { scale, target_type } => {
            int_to_decimal_arrow_cast(col, *scale, target_type)
        }
    }
}

pub fn string_to_uuid_array<'a, S: StringArrayType<'a>>(
    source: S,
) -> Result<ArrayRef, anyhow::Error> {
    let num_rows = source.len();
    let mut values = vec![0u8; num_rows * 16];

    for i in 0..num_rows {
        if source.is_valid(i) {
            let uuid = uuid::Uuid::parse_str(source.value(i))
                .with_context(|| format!("invalid UUID at row {}: {:?}", i, source.value(i)))?;
            values[i * 16..(i + 1) * 16].copy_from_slice(uuid.as_bytes());
        }
    }

    let nulls = source.nulls().cloned();
    Ok(Arc::new(
        FixedSizeBinaryArray::try_new(16, Buffer::from(values), nulls)
            .context("failed to build UUID FixedSizeBinaryArray")?,
    ))
}

pub fn binary_to_uuid_array<'a, B: BinaryArrayType<'a>>(
    source: B,
) -> Result<ArrayRef, anyhow::Error> {
    let num_rows = source.len();
    let mut values = vec![0u8; num_rows * 16];

    for i in 0..num_rows {
        if source.is_valid(i) {
            let bytes = source.value(i);
            match bytes.len() {
                16 => values[i * 16..(i + 1) * 16].copy_from_slice(bytes),
                len => {
                    return Err(anyhow::anyhow!(
                        "uuid expects 16 bytes at row {i}, found {len}"
                    ));
                }
            }
        }
    }

    let nulls = source.nulls().cloned();
    Ok(Arc::new(
        FixedSizeBinaryArray::try_new(16, Buffer::from(values), nulls)
            .context("failed to build UUID FixedSizeBinaryArray")?,
    ))
}

const UUID_STR_LEN: usize = uuid::fmt::Hyphenated::LENGTH;

pub fn uuid_to_string_array(
    source: &FixedSizeBinaryArray,
    target_type: &DataType,
) -> Result<ArrayRef, anyhow::Error> {
    let mut buf = vec![0u8; source.len() * UUID_STR_LEN];
    for (i, chunk) in buf.as_chunks_mut::<UUID_STR_LEN>().0.iter_mut().enumerate() {
        if source.is_valid(i) {
            let uuid = uuid::Uuid::from_slice(source.value(i))
                .with_context(|| format!("invalid UUID bytes at row {i}"))?;
            uuid.hyphenated().encode_lower(chunk);
        }
    }
    let text = std::str::from_utf8(&buf).context("uuid encoding produced invalid UTF-8")?;
    let strs = (0..source.len()).map(|i| {
        source
            .is_valid(i)
            .then(|| &text[i * UUID_STR_LEN..(i + 1) * UUID_STR_LEN])
    });
    match target_type {
        DataType::Utf8 => Ok(Arc::new(StringArray::from_iter(strs))),
        DataType::LargeUtf8 => Ok(Arc::new(LargeStringArray::from_iter(strs))),
        DataType::Utf8View => Ok(Arc::new(StringViewArray::from_iter(strs))),
        dt => Err(anyhow::anyhow!(
            "uuid to string expects a string target, found {dt}"
        )),
    }
}

pub fn int_to_decimal_arrow_cast(
    source: &ArrayRef,
    scale: i8,
    target_type: &DataType,
) -> Result<ArrayRef, anyhow::Error> {
    // relabel the integers as decimals of the same width; the values are already scaled
    let decimal_arr: ArrayRef = match source.data_type() {
        DataType::Int8 | DataType::Int16 => Arc::new(
            arrow::compute::cast(source, &DataType::Int32)?
                .as_primitive::<Int32Type>()
                .reinterpret_cast::<Decimal32Type>()
                .with_precision_and_scale(DECIMAL32_MAX_PRECISION, scale)?,
        ),
        DataType::Int32 => Arc::new(
            source
                .as_primitive::<Int32Type>()
                .reinterpret_cast::<Decimal32Type>()
                .with_precision_and_scale(DECIMAL32_MAX_PRECISION, scale)?,
        ),
        DataType::Int64 => Arc::new(
            source
                .as_primitive::<Int64Type>()
                .reinterpret_cast::<Decimal64Type>()
                .with_precision_and_scale(DECIMAL64_MAX_PRECISION, scale)?,
        ),
        dt => {
            return Err(anyhow::anyhow!(
                "int to decimal expects an integer column, found {dt}"
            ));
        }
    };

    if decimal_arr.data_type() == target_type {
        return Ok(decimal_arr);
    }
    // arrow cast will now take the correct action and return the correct value
    arrow::compute::cast_with_options(
        &decimal_arr,
        target_type,
        &CastOptions {
            safe: false,
            format_options: FormatOptions::default(),
        },
    )
    .map_err(|e| anyhow::anyhow!("Failed to cast decimal: {}", e))
}

pub fn rescale_decimal_array(
    source: &ArrayRef,
    precision: u8,
    scale: i8,
    target_type: &DataType,
) -> Result<ArrayRef, anyhow::Error> {
    // int -> Decimal with 0 maintaining the value
    // Decimal128 should cover all the values and precision we need
    let decimal_type = match source.data_type() {
        DataType::Int8 => DataType::Decimal128(precision, 0),
        DataType::Int16 => DataType::Decimal128(precision, 0),
        DataType::Int32 => DataType::Decimal128(precision, 0),
        DataType::Int64 => DataType::Decimal128(precision, 0),
        _ => {
            return Err(anyhow::anyhow!(
                "Unsupported source type for rescale_decimal_array"
            ));
        }
    };
    let decimal_arr = arrow::compute::cast_with_options(
        source,
        &decimal_type,
        &CastOptions {
            safe: false,
            format_options: FormatOptions::default(),
        },
    )
    .with_context(|| format!("Failed to cast to Decimal({}, {})", precision, scale))?;
    // Decimal -> Decimal with the desired scale
    let rescaled = decimal_arr
        .as_primitive::<Decimal128Type>()
        .clone()
        .with_precision_and_scale(precision, scale)?;

    // Decimal -> target
    arrow::compute::cast_with_options(
        &rescaled,
        target_type,
        &CastOptions {
            safe: false,
            format_options: FormatOptions::default(),
        },
    )
    .with_context(|| format!("Failed to cast Decimal to {:?}", target_type))
}

macro_rules! int_to_double {
    ($arr:expr, $array_type:ty, $divisor:expr) => {{
        let typed = $arr.as_any().downcast_ref::<$array_type>().unwrap();
        let result: Float64Array = typed.unary(|v| v as f64 / $divisor);
        Arc::new(result) as ArrayRef
    }};
}

pub fn int_to_double_array(source: &ArrayRef, scale: i32) -> Result<ArrayRef, anyhow::Error> {
    let divisor = fast_pow10(scale);
    match source.data_type() {
        DataType::Int8 => Ok(int_to_double!(source, Int8Array, divisor)),
        DataType::Int16 => Ok(int_to_double!(source, Int16Array, divisor)),
        DataType::Int32 => Ok(int_to_double!(source, Int32Array, divisor)),
        DataType::Int64 => Ok(int_to_double!(source, Int64Array, divisor)),
        _ => Err(anyhow::anyhow!("Expected integer array")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Varchar;
    use arrow_array::{
        ArrayRef, BinaryArray, BinaryViewArray, Decimal32Array, Decimal64Array, Decimal128Array,
        Int32Array, LargeBinaryArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use tracing::debug;
    use uuid::Uuid;

    #[test]
    fn is_uuid_reads_the_extension_not_the_storage() {
        let plain = Field::new("a", DataType::FixedSizeBinary(16), true);
        let uuid = plain
            .clone()
            .with_extension_type(arrow_schema::extension::Uuid);
        assert!(!is_uuid(&plain));
        assert!(is_uuid(&uuid));
    }

    const UUID_STR: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

    fn uuid_bytes() -> ArrayRef {
        let uuid = Uuid::parse_str(UUID_STR).unwrap();
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some(uuid.as_bytes().as_slice()), None].into_iter(),
                16,
            )
            .unwrap(),
        )
    }

    #[test]
    fn int_to_decimal_accepts_values_above_the_intermediate_precision() {
        // 10 digits in an Int32: past Decimal32's 9, as a scaled int can carry
        let col: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MAX), None]));
        let target = DataType::Decimal64(12, 2);
        let result = int_to_decimal_arrow_cast(&col, 2, &target).unwrap();
        let expected =
            Decimal64Array::from(vec![Some(i32::MAX as i64), None]).with_data_type(target);
        assert_eq!(result.as_ref(), &expected as &dyn Array);
    }

    #[test]
    fn int_to_decimal_widens_int64_to_decimal128() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MAX), None]));
        let target = DataType::Decimal128(38, 5);
        let result = int_to_decimal_arrow_cast(&col, 5, &target).unwrap();
        let expected =
            Decimal128Array::from(vec![Some(i64::MAX as i128), None]).with_data_type(target);
        assert_eq!(result.as_ref(), &expected as &dyn Array);
    }

    fn uuid_field() -> Field {
        Field::new("a", DataType::FixedSizeBinary(16), true)
            .with_extension_type(arrow_schema::extension::Uuid)
    }

    fn scaled_field(data_type: DataType, precision: u8, scale: i8) -> Field {
        Field::new("a", data_type, true).with_extension_type(ScaledInt { precision, scale })
    }

    fn field(data_type: DataType) -> Field {
        Field::new("a", data_type, true)
    }

    fn assert_transform(
        source: Field,
        target: Field,
        source_col: ArrayRef,
        expected_col: ArrayRef,
    ) {
        let strategy = build_arrow_transform_strategy(&source, &target).unwrap();
        debug!("Strategy {:?}", strategy);

        let source_schema = Arc::new(Schema::new(vec![source]));
        let target_schema = Arc::new(Schema::new(vec![target]));

        let batch = RecordBatch::try_new(source_schema, vec![source_col]).unwrap();
        let result = transform_batch(&batch, &[strategy], target_schema).unwrap();
        assert_eq!(result.column(0).as_ref(), expected_col.as_ref());
    }

    #[test]
    fn test_transform_identity_int32() {
        assert_transform(
            field(DataType::Int32),
            field(DataType::Int32),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
        );
    }

    #[test]
    fn test_transform_custom_uuid_strategy() {
        let uuid1 = Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").unwrap();
        let uuid2 = Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12").unwrap();
        let bytes1 = uuid1.as_bytes();
        let bytes2 = uuid2.as_bytes();
        assert_transform(
            field(DataType::Utf8),
            uuid_field(),
            Arc::new(StringArray::from(vec![
                Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12"),
                None,
            ])),
            Arc::new(
                FixedSizeBinaryArray::try_from(vec![
                    Some(bytes1.as_slice()),
                    Some(bytes2.as_slice()),
                    None,
                ])
                .unwrap(),
            ),
        );
    }

    #[test]
    fn test_transform_uuid_to_string() {
        let uuid1 = Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").unwrap();
        let uuid2 = Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12").unwrap();
        let bytes1 = uuid1.as_bytes();
        let bytes2 = uuid2.as_bytes();
        assert_transform(
            uuid_field(),
            field(DataType::Utf8),
            Arc::new(
                FixedSizeBinaryArray::try_from(vec![
                    Some(bytes1.as_slice()),
                    Some(bytes2.as_slice()),
                    None,
                ])
                .unwrap(),
            ),
            Arc::new(StringArray::from(vec![
                Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12"),
                None,
            ])),
        );
    }

    #[test]
    fn planner_parses_strings_and_binary_into_uuid() {
        let uuid = Uuid::parse_str(UUID_STR).unwrap();
        let bytes = uuid.as_bytes().as_slice();
        let sources: [ArrayRef; 6] = [
            Arc::new(StringArray::from(vec![Some(UUID_STR), None])),
            Arc::new(LargeStringArray::from(vec![Some(UUID_STR), None])),
            Arc::new(StringViewArray::from(vec![Some(UUID_STR), None])),
            Arc::new(BinaryArray::from(vec![Some(bytes), None])),
            Arc::new(LargeBinaryArray::from(vec![Some(bytes), None])),
            Arc::new(BinaryViewArray::from(vec![Some(bytes), None])),
        ];
        for col in sources {
            assert_transform(
                field(col.data_type().clone()),
                uuid_field(),
                col,
                uuid_bytes(),
            );
        }
    }

    #[test]
    fn planner_rejects_binary_that_is_not_16_bytes() {
        let col: ArrayRef = Arc::new(BinaryArray::from(vec![Some([1u8, 2, 3].as_slice())]));
        let strategy = build_arrow_transform_strategy(&field(DataType::Binary), &uuid_field())
            .unwrap()
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field(DataType::Binary)])),
            vec![col],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![uuid_field()]));
        assert!(transform_batch(&batch, &[Some(strategy)], target).is_err());
    }

    #[test]
    fn planner_relabels_unmarked_fixed_size_binary_as_uuid() {
        let strategy =
            build_arrow_transform_strategy(&field(DataType::FixedSizeBinary(16)), &uuid_field());
        assert_eq!(strategy.unwrap(), None);
    }

    #[test]
    fn planner_rejects_other_types_into_uuid() {
        for dt in [DataType::FixedSizeBinary(8), DataType::Int64] {
            assert!(
                build_arrow_transform_strategy(&field(dt.clone()), &uuid_field()).is_err(),
                "{dt}"
            );
        }
    }

    #[test]
    fn planner_formats_uuid_into_every_string_type() {
        let expected: [ArrayRef; 3] = [
            Arc::new(StringArray::from(vec![Some(UUID_STR), None])),
            Arc::new(LargeStringArray::from(vec![Some(UUID_STR), None])),
            Arc::new(StringViewArray::from(vec![Some(UUID_STR), None])),
        ];
        for expected in expected {
            assert_transform(
                uuid_field(),
                field(expected.data_type().clone()),
                uuid_bytes(),
                expected,
            );
        }
    }

    #[test]
    fn planner_rejects_unmarked_fixed_size_binary_into_string() {
        let source = field(DataType::FixedSizeBinary(16));
        assert!(build_arrow_transform_strategy(&source, &field(DataType::Utf8)).is_err());
    }

    #[test]
    fn test_transform_bigint_to_float() {
        assert_transform(
            scaled_field(DataType::Int64, 18, 2),
            field(DataType::Float64),
            Arc::new(Int64Array::from(vec![
                Some(100),
                Some(200),
                Some(300),
                None,
            ])),
            Arc::new(Float64Array::from(vec![
                Some(1.00),
                Some(2.00),
                Some(3.00),
                None,
            ])),
        );
    }

    #[test]
    fn test_transform_arrow_string() {
        assert_transform(
            field(DataType::Utf8),
            field(DataType::Int32),
            Arc::new(StringArray::from(vec![Some("1"), Some("2"), None])),
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None])),
        );
    }

    #[test]
    fn test_transform_arrow_cast_numeric() {
        // this should widen the bits as the precision increases, but not the scale
        assert_transform(
            scaled_field(DataType::Int32, 9, 2),
            field(DataType::Decimal64(18, 2)),
            Arc::new(Int32Array::from(vec![
                Some(100),
                Some(200),
                Some(300),
                None,
            ])),
            Arc::new(
                Decimal64Array::from(vec![Some(100), Some(200), Some(300), None])
                    .with_data_type(DataType::Decimal64(18, 2)),
            ),
        );

        // this should compact the bits as the precision decreases, but not the scale
        assert_transform(
            scaled_field(DataType::Int64, 18, 2),
            field(DataType::Decimal32(9, 2)),
            Arc::new(Int64Array::from(vec![
                Some(100),
                Some(200),
                Some(300),
                None,
            ])),
            Arc::new(
                Decimal32Array::from(vec![Some(100), Some(200), Some(300), None])
                    .with_data_type(DataType::Decimal32(9, 2)),
            ),
        );
    }

    #[test]
    fn test_transform_arrow_rescale_numeric() {
        // rescale is used to go from numeric to pretty much any other type
        // we let the arrow cast do the transform
        assert_transform(
            scaled_field(DataType::Int32, 9, 2),
            field(DataType::Utf8),
            Arc::new(Int32Array::from(vec![
                Some(100),
                Some(200),
                Some(300),
                None,
            ])),
            Arc::new(StringArray::from(vec![
                Some("1.00"),
                Some("2.00"),
                Some("3.00"),
                None,
            ])),
        );
    }

    #[test_log::test]
    fn test_decimal_to_decimal_int_source() {
        assert_transform(
            scaled_field(DataType::Int64, 38, 5),
            field(DataType::Decimal128(38, 5)),
            Arc::new(Int64Array::from(vec![
                Some(1234500000),
                Some(6789000000),
                None,
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(1234500000), Some(6789000000), None])
                    .with_data_type(DataType::Decimal128(38, 5)),
            ),
        )
    }

    #[test_log::test]
    fn test_decimal_to_decimal_int_diff_scale() {
        assert_transform(
            scaled_field(DataType::Int64, 38, 5),
            field(DataType::Decimal128(38, 2)),
            Arc::new(Int64Array::from(vec![
                Some(1234500000),
                Some(6789000000),
                None,
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(1234500), Some(6789000), None])
                    .with_data_type(DataType::Decimal128(38, 2)),
            ),
        );
        // now try a different precision
        assert_transform(
            scaled_field(DataType::Int64, 38, 5),
            field(DataType::Decimal64(18, 2)),
            Arc::new(Int64Array::from(vec![
                Some(1234500000),
                Some(6789000000),
                None,
            ])),
            Arc::new(
                Decimal64Array::from(vec![Some(1234500), Some(6789000), None])
                    .with_data_type(DataType::Decimal64(18, 2)),
            ),
        )
    }

    #[test]
    fn planner_relabels_scaled_int_into_matching_decimal() {
        assert_transform(
            scaled_field(DataType::Int32, 9, 2),
            field(DataType::Decimal32(9, 2)),
            Arc::new(Int32Array::from(vec![Some(12345), None])),
            Arc::new(
                Decimal32Array::from(vec![Some(12345), None])
                    .with_data_type(DataType::Decimal32(9, 2)),
            ),
        );
    }

    #[test]
    fn default_target_is_the_decimal_a_scaled_int_declares() {
        let target = default_target(&scaled_field(DataType::Int16, 5, 0));
        assert_eq!(target.data_type(), &DataType::Decimal32(5, 0));
        assert_eq!(target.extension_type_name(), None);

        let target = default_target(&scaled_field(DataType::Int64, 38, 2));
        assert_eq!(target.data_type(), &DataType::Decimal128(38, 2));
    }

    #[test]
    fn default_target_is_the_utc_timestamp_a_utc_extension_declares() {
        let source = Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            true,
        )
        .with_extension_type(UtcTimestamp);
        let target = default_target(&source);
        assert_eq!(
            target.data_type(),
            &DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, Some("UTC".into()))
        );
        assert_eq!(target.extension_type_name(), None);
    }

    #[test]
    fn default_target_keeps_metadata_besides_the_extension() {
        let source = scaled_field(DataType::Int64, 12, 5);
        let mut metadata = source.metadata().clone();
        metadata.insert("logicalType", "FIXED");
        let target = default_target(&source.with_metadata(metadata));
        assert_eq!(
            target.metadata(),
            &arrow_schema::Metadata::from([("logicalType", "FIXED")])
        );
    }

    #[test]
    fn default_target_leaves_an_undeclared_field_unchanged() {
        let sources = [
            field(DataType::Decimal128(5, 2)),
            field(DataType::Utf8).with_extension_type(Varchar { length: 50 }),
            field(DataType::FixedSizeBinary(16)).with_extension_type(arrow_schema::extension::Uuid),
            field(DataType::Int8),
        ];
        for source in sources {
            assert_eq!(default_target(&source), source);
        }
    }

    #[test]
    fn decimal_datatype_picks_the_narrowest_storage() {
        assert_eq!(decimal_datatype(9, 0), DataType::Decimal32(9, 0));
        assert_eq!(decimal_datatype(10, 0), DataType::Decimal64(10, 0));
        assert_eq!(decimal_datatype(18, 2), DataType::Decimal64(18, 2));
        assert_eq!(decimal_datatype(19, 2), DataType::Decimal128(19, 2));
        assert_eq!(decimal_datatype(38, 2), DataType::Decimal128(38, 2));
        assert_eq!(decimal_datatype(39, 2), DataType::Decimal256(39, 2));
    }

    #[test]
    fn planner_truncates_scaled_int_into_integer() {
        assert_transform(
            scaled_field(DataType::Int64, 12, 5),
            field(DataType::Int32),
            Arc::new(Int64Array::from(vec![Some(1234567), None])),
            Arc::new(Int32Array::from(vec![Some(12), None])),
        );
    }

    #[test]
    fn planner_truncates_scaled_int_into_its_own_storage_type() {
        assert_transform(
            scaled_field(DataType::Int32, 9, 2),
            field(DataType::Int32),
            Arc::new(Int32Array::from(vec![Some(12345), None])),
            Arc::new(Int32Array::from(vec![Some(123), None])),
        );
    }

    // 12.34567, -12.34567, 12.34500
    fn scale5_values() -> Vec<Option<i64>> {
        vec![Some(1234567), Some(-1234567), Some(1234500), None]
    }

    #[test]
    fn planner_truncates_toward_zero_into_integer() {
        let expected: ArrayRef =
            Arc::new(Int32Array::from(vec![Some(12), Some(-12), Some(12), None]));
        assert_transform(
            scaled_field(DataType::Int64, 12, 5),
            field(DataType::Int32),
            Arc::new(Int64Array::from(scale5_values())),
            expected.clone(),
        );
        assert_transform(
            field(DataType::Decimal128(12, 5)),
            field(DataType::Int32),
            Arc::new(
                Decimal128Array::from_iter(scale5_values().into_iter().map(|v| v.map(i128::from)))
                    .with_data_type(DataType::Decimal128(12, 5)),
            ),
            expected,
        );
    }

    #[test]
    fn planner_rounds_half_away_from_zero_into_smaller_scale_decimal() {
        let expected: ArrayRef = Arc::new(
            Decimal64Array::from(vec![Some(1235), Some(-1235), Some(1235), None])
                .with_data_type(DataType::Decimal64(10, 2)),
        );
        assert_transform(
            scaled_field(DataType::Int64, 12, 5),
            field(DataType::Decimal64(10, 2)),
            Arc::new(Int64Array::from(scale5_values())),
            expected.clone(),
        );
        assert_transform(
            field(DataType::Decimal128(12, 5)),
            field(DataType::Decimal64(10, 2)),
            Arc::new(
                Decimal128Array::from_iter(scale5_values().into_iter().map(|v| v.map(i128::from)))
                    .with_data_type(DataType::Decimal128(12, 5)),
            ),
            expected,
        );
    }

    #[test_log::test]
    fn test_numeric_precision1_scale0_int8_no_transform() {
        assert_transform(
            scaled_field(DataType::Int8, 1, 0),
            field(DataType::Int8),
            Arc::new(Int8Array::from(vec![Some(1), Some(0), None])),
            Arc::new(Int8Array::from(vec![Some(1), Some(0), None])),
        );
    }

    #[test_log::test]
    fn test_numeric_precision4_scale0_int8_widens() {
        assert_transform(
            scaled_field(DataType::Int8, 4, 0),
            field(DataType::Int16),
            Arc::new(Int8Array::from(vec![Some(1), Some(0), None])),
            Arc::new(Int16Array::from(vec![Some(1), Some(0), None])),
        );
    }
}
