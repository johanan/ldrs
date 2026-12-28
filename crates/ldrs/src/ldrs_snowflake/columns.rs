use std::str::FromStr;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Metadata, Schema, SchemaRef};
use ldrs_arrow::{ScaledInt, UtcTimestamp, Varchar};

/// Snowflake's declared length for a VARCHAR with no length.
const SF_UNBOUNDED_TEXT: i32 = 16_777_216;

/// The schema with Snowflake's column metadata restated as ldrs extensions.
pub fn source_schema(schema: &Schema) -> Result<SchemaRef, anyhow::Error> {
    let fields = schema
        .fields()
        .iter()
        .map(|f| annotate(f))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

fn annotate(field: &Field) -> Result<Field, anyhow::Error> {
    let md = field.metadata();
    let mut out = field.clone();
    match (md.get("logicalType").map(String::as_str), field.data_type()) {
        (Some("FIXED"), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => {
            if let (Some(precision), Some(scale)) = (key(md, "precision"), key(md, "scale")) {
                out.try_with_extension_type(ScaledInt { precision, scale })?;
            }
        }
        (Some("TEXT"), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            match key::<i32>(md, "charLength") {
                Some(SF_UNBOUNDED_TEXT) | None => {}
                Some(length) => out.try_with_extension_type(Varchar { length })?,
            }
        }
        (Some("TIMESTAMP_TZ"), DataType::Timestamp(_, None)) => {
            out.try_with_extension_type(UtcTimestamp)?
        }
        _ => {}
    }
    Ok(out)
}

fn key<T: FromStr>(md: &Metadata, name: &str) -> Option<T> {
    md.get(name).and_then(|v| v.parse().ok())
}

#[cfg(test)]
mod tests {
    use arrow_schema::{TimeUnit, extension::ExtensionType};

    use super::*;

    fn sf_field(data_type: DataType, keys: &[(&str, &str)]) -> Field {
        Field::new("c", data_type, true).with_metadata(keys.iter().copied().collect::<Metadata>())
    }

    fn annotated(data_type: DataType, keys: &[(&str, &str)]) -> Field {
        annotate(&sf_field(data_type, keys)).unwrap()
    }

    #[test]
    fn fixed_integer_becomes_a_scaled_int() {
        let field = annotated(
            DataType::Int64,
            &[
                ("logicalType", "FIXED"),
                ("precision", "12"),
                ("scale", "5"),
            ],
        );
        assert_eq!(
            field.try_extension_type::<ScaledInt>().unwrap(),
            ScaledInt {
                precision: 12,
                scale: 5
            }
        );
        assert_eq!(field.metadata().get("logicalType").unwrap(), "FIXED");
    }

    #[test]
    fn fixed_decimal_is_left_alone() {
        let keys = [
            ("logicalType", "FIXED"),
            ("precision", "38"),
            ("scale", "5"),
        ];
        let field = annotated(DataType::Decimal128(38, 5), &keys);
        assert_eq!(field, sf_field(DataType::Decimal128(38, 5), &keys));
    }

    #[test]
    fn text_with_a_length_becomes_a_varchar() {
        let field = annotated(
            DataType::Utf8,
            &[("logicalType", "TEXT"), ("charLength", "100")],
        );
        assert_eq!(
            field.try_extension_type::<Varchar>().unwrap(),
            Varchar { length: 100 }
        );
    }

    #[test]
    fn unbounded_text_is_left_alone() {
        let keys = [("logicalType", "TEXT"), ("charLength", "16777216")];
        assert_eq!(
            annotated(DataType::Utf8, &keys),
            sf_field(DataType::Utf8, &keys)
        );
    }

    #[test]
    fn timestamp_tz_becomes_a_utc_timestamp() {
        let field = annotated(
            DataType::Timestamp(TimeUnit::Millisecond, None),
            &[("logicalType", "TIMESTAMP_TZ")],
        );
        assert_eq!(field.extension_type_name(), Some(UtcTimestamp::NAME));
    }

    #[test]
    fn timestamp_ntz_and_ltz_are_left_alone() {
        for (logical, tz) in [
            ("TIMESTAMP_NTZ", None),
            ("TIMESTAMP_LTZ", Some("UTC".into())),
        ] {
            let data_type = DataType::Timestamp(TimeUnit::Millisecond, tz);
            let keys = [("logicalType", logical)];
            assert_eq!(
                annotated(data_type.clone(), &keys),
                sf_field(data_type, &keys),
                "{logical}"
            );
        }
    }

    #[test]
    fn unmarked_fields_are_left_alone() {
        assert_eq!(
            annotated(DataType::Int64, &[]),
            sf_field(DataType::Int64, &[])
        );
    }

    #[test]
    fn source_schema_keeps_the_schema_metadata() {
        let schema = Schema::new_with_metadata(
            vec![sf_field(DataType::Int64, &[])],
            Metadata::from([("k", "v")]),
        );
        assert_eq!(
            source_schema(&schema).unwrap().metadata(),
            schema.metadata()
        );
    }
}
