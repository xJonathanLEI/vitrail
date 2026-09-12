use std::error::Error as _;
use std::fmt;
use std::str::FromStr;
use std::sync::OnceLock;

use serde_json::json;

use crate::delete::compile_delete_statement;
use crate::query::compile_query_statement;
use crate::row::D1RowMetadata;
use crate::update::compile_update_statement;
use crate::{
    Attribute, Bookmark, D1Row, Error, Field, FieldType, Insert, InsertModel, InsertValue,
    InsertValues, Model, Query, QueryFilter, QueryFilterValue, QueryModel, QuerySelection,
    QueryValue, QueryVariableValue, QueryVariables, Schema, SchemaAccess, UpdateValue,
    UpdateValues, decode_error, json_as_bool, json_as_bytes, json_as_i64,
};
use vitrail_sqlite_dialect::BindingValue;

struct TestSchema;

impl SchemaAccess for TestSchema {
    fn schema() -> &'static Schema {
        static SCHEMA: OnceLock<Schema> = OnceLock::new();

        SCHEMA.get_or_init(|| {
            Schema::builder()
                .with_d1_platform_limits()
                .model(
                    Model::builder("number")
                        .fields(vec![
                            Field::builder("id", FieldType::int())
                                .attribute(Attribute::Id)
                                .build()
                                .expect("id field should build"),
                            Field::builder("big", FieldType::big_int())
                                .build()
                                .expect("big integer field should build"),
                        ])
                        .build()
                        .expect("number model should build"),
                )
                .build()
                .expect("test schema should build")
        })
    }
}

struct NumberRow;

impl QueryValue for NumberRow {
    fn from_json(_value: &serde_json::Value) -> Result<Self, Error> {
        unreachable!("JSON decoding is not used by these compilation tests")
    }
}

impl QueryModel for NumberRow {
    type Schema = TestSchema;
    type Variables = ();

    fn model_name() -> &'static str {
        "number"
    }

    fn selection() -> QuerySelection {
        QuerySelection {
            model: "number",
            scalar_fields: vec!["id", "big"],
            relations: Vec::new(),
            filter: Some(QueryFilter::eq("id", i64::MAX)),
            order_by: Vec::new(),
            skip: None,
            limit: None,
        }
    }

    fn from_row(_row: &D1Row, _prefix: &str) -> Result<Self, Error> {
        unreachable!("row decoding is not used by these compilation tests")
    }
}

struct InsertedNumber;

impl InsertModel for InsertedNumber {
    type Schema = TestSchema;
    type Values = InsertValues;

    fn model_name() -> &'static str {
        "number"
    }

    fn returning_fields() -> &'static [&'static str] {
        &["id", "big"]
    }

    fn from_row(_row: &D1Row, _prefix: &str) -> Result<Self, Error> {
        unreachable!("row decoding is not used by these compilation tests")
    }
}

#[test]
fn query_compilation_uses_d1_integer_transport_rules() {
    let query = Query::<TestSchema, NumberRow>::new();
    let sql = query.to_sql().expect("D1 query should compile");

    assert_eq!(
        sql,
        r#"SELECT CAST("t0"."id" AS TEXT) AS "number__id", CAST("t0"."big" AS TEXT) AS "number__big" FROM "number" AS "t0" WHERE "t0"."id" = CAST(?1 AS INTEGER)"#,
    );
}

#[test]
fn ordered_filter_adapter_preserves_operators_and_exact_integer_bindings() {
    let schema = TestSchema::schema();
    let bound = 9_007_199_254_740_993_i64;
    let variables = QueryVariables::from_values(vec![("bound", bound.into())]);
    let values = UpdateValues::from_values(vec![("big", UpdateValue::Int(i64::MAX))]);
    for value in [
        QueryFilterValue::value(bound),
        QueryFilterValue::variable("bound"),
    ] {
        for (filter, operator) in [
            (QueryFilter::lt("id", value.clone()), "<"),
            (QueryFilter::lte("id", value.clone()), "<="),
            (QueryFilter::gt("id", value.clone()), ">"),
            (QueryFilter::gte("id", value), ">="),
        ] {
            let selection = QuerySelection {
                filter: Some(filter.clone()),
                ..NumberRow::selection()
            };
            let query = compile_query_statement(schema, &selection, &variables).unwrap();
            assert_eq!(
                query.sql(),
                format!(
                    r#"SELECT CAST("t0"."id" AS TEXT) AS "number__id", CAST("t0"."big" AS TEXT) AS "number__big" FROM "number" AS "t0" WHERE "t0"."id" {operator} CAST(?1 AS INTEGER)"#
                )
            );
            assert_eq!(query.bindings(), &[BindingValue::Int(bound)]);

            let update =
                compile_update_statement(schema, "number", &values, Some(&filter), &variables)
                    .unwrap();
            assert_eq!(
                update.sql(),
                format!(
                    r#"UPDATE "number" AS "t0" SET "big" = CAST(?1 AS INTEGER) WHERE "t0"."id" {operator} CAST(?2 AS INTEGER)"#
                )
            );
            assert_eq!(
                update.bindings(),
                &[BindingValue::Int(i64::MAX), BindingValue::Int(bound)]
            );

            let delete =
                compile_delete_statement(schema, "number", Some(&filter), &variables).unwrap();
            assert_eq!(
                delete.sql(),
                format!(
                    r#"DELETE FROM "number" AS "t0" WHERE "t0"."id" {operator} CAST(?1 AS INTEGER)"#
                )
            );
            assert_eq!(delete.bindings(), &[BindingValue::Int(bound)]);
        }
    }
}

#[test]
fn ordered_filter_adapter_preserves_ranges_and_mutation_placeholder_offsets() {
    let variables = QueryVariables::from_values(vec![("min", 9_007_199_254_740_993_i64.into())]);
    let filter = QueryFilter::And(vec![
        QueryFilter::gte("id", QueryFilterValue::variable("min")),
        QueryFilter::lt("id", 9_007_199_254_740_994_i64),
    ]);
    let selection = QuerySelection {
        filter: Some(filter.clone()),
        ..NumberRow::selection()
    };
    let query = compile_query_statement(TestSchema::schema(), &selection, &variables).unwrap();
    assert_eq!(
        query.sql(),
        r#"SELECT CAST("t0"."id" AS TEXT) AS "number__id", CAST("t0"."big" AS TEXT) AS "number__big" FROM "number" AS "t0" WHERE ("t0"."id" >= CAST(?1 AS INTEGER) AND "t0"."id" < CAST(?2 AS INTEGER))"#
    );
    assert_eq!(
        query.bindings(),
        &[
            BindingValue::Int(9_007_199_254_740_993),
            BindingValue::Int(9_007_199_254_740_994)
        ]
    );

    let update = compile_update_statement(
        TestSchema::schema(),
        "number",
        &UpdateValues::from_values(vec![("big", UpdateValue::Int(i64::MAX))]),
        Some(&filter),
        &variables,
    )
    .unwrap();
    assert_eq!(
        update.sql(),
        r#"UPDATE "number" AS "t0" SET "big" = CAST(?1 AS INTEGER) WHERE ("t0"."id" >= CAST(?2 AS INTEGER) AND "t0"."id" < CAST(?3 AS INTEGER))"#
    );
    assert_eq!(
        update.bindings(),
        &[
            BindingValue::Int(i64::MAX),
            BindingValue::Int(9_007_199_254_740_993),
            BindingValue::Int(9_007_199_254_740_994)
        ]
    );

    let delete =
        compile_delete_statement(TestSchema::schema(), "number", Some(&filter), &variables)
            .unwrap();
    assert_eq!(
        delete.sql(),
        r#"DELETE FROM "number" AS "t0" WHERE ("t0"."id" >= CAST(?1 AS INTEGER) AND "t0"."id" < CAST(?2 AS INTEGER))"#
    );
    assert_eq!(delete.bindings(), query.bindings());
}

#[test]
fn ordered_filter_adapter_retains_runtime_operand_validation() {
    for value in [
        QueryFilterValue::value(None::<i64>),
        QueryFilterValue::value("wrong"),
        QueryFilterValue::value(vec![18_i64]),
        QueryFilterValue::variable("missing"),
    ] {
        for filter in [
            QueryFilter::lt("id", value.clone()),
            QueryFilter::lte("id", value.clone()),
            QueryFilter::gt("id", value.clone()),
            QueryFilter::gte("id", value.clone()),
        ] {
            let selection = QuerySelection {
                filter: Some(filter),
                ..NumberRow::selection()
            };
            let error =
                compile_query_statement(TestSchema::schema(), &selection, &QueryVariables::new())
                    .unwrap_err();
            assert!(matches!(error, Error::Compile(_)));
            let message = match value {
                QueryFilterValue::Value(QueryVariableValue::Null) => {
                    "requires a non-null scalar value"
                }
                QueryFilterValue::Variable(_) => "missing query variable `missing`",
                _ => "incompatible with schema type `Int`",
            };
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}

#[test]
fn duplicate_result_aliases_are_rejected_before_row_decoding() {
    let selection = QuerySelection {
        model: "number",
        scalar_fields: vec!["id", "id"],
        relations: Vec::new(),
        filter: None,
        order_by: Vec::new(),
        skip: None,
        limit: None,
    };
    let statement =
        compile_query_statement(TestSchema::schema(), &selection, &QueryVariables::new())
            .expect("query with duplicate selections should compile");

    let error = D1RowMetadata::new(statement.result_columns())
        .expect_err("duplicate result aliases should be rejected");

    assert!(matches!(error, Error::Decode(_)));
    assert!(error.to_string().contains("duplicate alias `number__id`"));
}

#[test]
fn insert_compilation_casts_integer_bindings_and_returning_columns() {
    let insert =
        Insert::<TestSchema, InsertedNumber>::with_values(InsertValues::from_values(vec![
            ("id", InsertValue::Int(i64::MIN)),
            ("big", InsertValue::Int(i64::MAX)),
        ]));
    let sql = insert.to_sql().expect("D1 insert should compile");

    assert_eq!(
        sql,
        r#"INSERT INTO "number" ("id", "big") VALUES (CAST(?1 AS INTEGER), CAST(?2 AS INTEGER)) RETURNING CAST("number"."id" AS TEXT) AS "number__id", CAST("number"."big" AS TEXT) AS "number__big""#,
    );
}

#[test]
fn nested_integer_decoder_requires_exact_decimal_strings() {
    assert_eq!(
        json_as_i64(&json!("-9223372036854775808")).expect("i64::MIN text should decode"),
        i64::MIN,
    );
    assert_eq!(
        json_as_i64(&json!("9223372036854775807")).expect("i64::MAX text should decode"),
        i64::MAX,
    );

    let error = json_as_i64(&json!(9_007_199_254_740_991_i64))
        .expect_err("numeric JSON must not be accepted for exact i64 decoding");

    assert!(matches!(error, Error::Decode(_)));
    assert!(
        error
            .to_string()
            .contains("expected decimal integer string")
    );
}

#[test]
fn boolean_decoder_accepts_boolean_and_numeric_d1_transports() {
    assert!(json_as_bool(&json!(true)).expect("boolean true should decode"));
    assert!(!json_as_bool(&json!(false)).expect("boolean false should decode"));
    assert!(!json_as_bool(&json!(0)).expect("numeric zero should decode as false"));
    assert!(json_as_bool(&json!(1)).expect("numeric one should decode as true"));
    assert!(json_as_bool(&json!(-7)).expect("numeric nonzero should decode as true"));
}

#[test]
fn nested_blob_decoder_accepts_hex_and_byte_arrays() {
    assert_eq!(
        json_as_bytes(&json!("00017F80FEFF")).expect("hex BLOB should decode"),
        vec![0, 1, 127, 128, 254, 255],
    );
    assert_eq!(
        json_as_bytes(&json!([0, 1, 127, 128, 254, 255])).expect("byte-array BLOB should decode"),
        vec![0, 1, 127, 128, 254, 255],
    );

    let error = json_as_bytes(&json!([256])).expect_err("out-of-range byte should be rejected");

    assert!(matches!(error, Error::Decode(_)));
}

#[derive(Debug)]
struct CustomStringDecodeError;

impl fmt::Display for CustomStringDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid custom string")
    }
}

impl std::error::Error for CustomStringDecodeError {}

#[test]
fn custom_decode_error_preserves_its_source() {
    let error = decode_error(CustomStringDecodeError);

    assert!(matches!(error, Error::Decode(_)));
    assert_eq!(
        error.source().map(ToString::to_string).as_deref(),
        Some("invalid custom string"),
    );
}

#[test]
fn bookmark_parsing_preserves_opaque_non_empty_values() {
    let bookmark =
        Bookmark::from_str("opaque-bookmark-value").expect("non-empty bookmark should be accepted");

    assert_eq!(bookmark.as_str(), "opaque-bookmark-value");
    assert_eq!(bookmark.to_string(), "opaque-bookmark-value");
    assert_eq!(
        Bookmark::try_from("opaque-bookmark-value".to_owned())
            .expect("owned bookmark should be accepted"),
        bookmark,
    );

    let whitespace = Bookmark::try_from(" ")
        .expect("bookmark contents must remain opaque rather than being trimmed");
    assert_eq!(whitespace.as_str(), " ");
}

#[test]
fn bookmark_parsing_rejects_empty_values() {
    for error in [
        Bookmark::from_str("").expect_err("empty parsed bookmark should be rejected"),
        Bookmark::try_from(String::new()).expect_err("empty owned bookmark should be rejected"),
        Bookmark::try_from("").expect_err("empty borrowed bookmark should be rejected"),
    ] {
        assert!(matches!(error, Error::InvalidBookmark(_)));
        assert!(error.to_string().contains("bookmark must not be empty"));
    }
}

#[test]
fn bookmark_serde_representation_is_a_validated_string() {
    let bookmark =
        Bookmark::try_from("bookmark-json").expect("non-empty bookmark should be accepted");
    let serialized = serde_json::to_string(&bookmark).expect("bookmark should serialize");

    assert_eq!(serialized, r#""bookmark-json""#);
    assert_eq!(
        serde_json::from_str::<Bookmark>(&serialized).expect("bookmark should deserialize"),
        bookmark,
    );

    let error = serde_json::from_str::<Bookmark>(r#""""#)
        .expect_err("empty serialized bookmark should be rejected");
    assert!(error.to_string().contains("bookmark must not be empty"));
}
