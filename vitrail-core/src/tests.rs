use crate::migrations::{
    EmbeddedMigrations, MIGRATION_SQL_FILE_NAME, MigrationDirectory, MigrationSource as _,
    MigrationSourceError,
};
use crate::schema::{
    Attribute, DefaultFunction, DialectMarker, DialectPolicy, Field, FieldType, Model,
    ModelAttribute, ModelIndexAttribute, ModelPrimaryKeyAttribute, ModelUniqueAttribute,
    NativeAttribute, RelationAttribute, RustTypeAttribute, ScalarType, Schema,
};
use crate::validation::{ValidationError, ValidationLocation};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct TestDialectPolicy;

impl DialectPolicy for TestDialectPolicy {
    fn validate_scalar_type(_scalar: ScalarType) -> Result<(), String> {
        Ok(())
    }

    fn validate_native_attribute(
        _attribute: NativeAttribute,
        _field_type: &FieldType,
    ) -> Result<(), String> {
        Ok(())
    }

    fn validate_default(
        _field_type: &FieldType,
        _function: &DefaultFunction,
    ) -> Result<(), String> {
        Ok(())
    }

    fn normalize_external_table_name(table: &str) -> Result<String, String> {
        if table.is_empty() {
            Err("external table name must not be empty".to_owned())
        } else {
            Ok(table.to_owned())
        }
    }
}

type TestDialect = DialectMarker<TestDialectPolicy>;
type TestSchema = Schema<TestDialect>;
type TestModel = Model<TestDialect>;
type TestField = Field<TestDialect>;
type TestAttribute = Attribute<TestDialect>;
type TestModelAttribute = ModelAttribute<TestDialect>;
type TestModelIndexAttribute = ModelIndexAttribute<TestDialect>;
type TestModelUniqueAttribute = ModelUniqueAttribute<TestDialect>;
type TestRelationAttribute = RelationAttribute<TestDialect>;
type TestRustTypeAttribute = RustTypeAttribute<TestDialect>;
type TestEmbeddedMigrations = EmbeddedMigrations<TestDialect>;
type TestMigrationDirectory = MigrationDirectory<TestDialect>;

#[test]
fn embedded_migrations_are_sorted_by_name() {
    let migrations = TestEmbeddedMigrations::new([
        ("20240102000000_second", "SELECT 2;"),
        ("20240101000000_first", "SELECT 1;"),
    ]);

    let migrations = migrations
        .read_all()
        .expect("embedded migrations should be readable");

    assert_eq!(migrations[0].name(), "20240101000000_first");
    assert_eq!(migrations[0].sql(), "SELECT 1;");
    assert!(migrations[0].directory().is_none());
    assert!(migrations[0].sql_path().is_none());
    assert_eq!(migrations[1].name(), "20240102000000_second");
    assert_eq!(migrations[1].sql(), "SELECT 2;");
}

#[test]
fn migration_directories_are_sorted_and_preserve_file_metadata() {
    let root = temporary_path("sorted_migrations");

    for (name, sql) in [
        ("20240102000000_second", "SELECT 2;"),
        ("20240101000000_first", "SELECT 1;"),
    ] {
        let migration_directory = root.join(name);
        std::fs::create_dir_all(&migration_directory)
            .expect("migration directory should be creatable");
        std::fs::write(migration_directory.join(MIGRATION_SQL_FILE_NAME), sql)
            .expect("migration script should be writable");
    }

    let directory = TestMigrationDirectory::new(&root);
    let migrations = directory
        .read_all()
        .expect("migration directory should be readable");

    assert_eq!(migrations[0].name(), "20240101000000_first");
    assert_eq!(migrations[0].sql(), "SELECT 1;");
    assert_eq!(
        migrations[0].directory(),
        Some(root.join("20240101000000_first").as_path())
    );
    assert_eq!(
        migrations[0].sql_path(),
        Some(
            root.join("20240101000000_first")
                .join(MIGRATION_SQL_FILE_NAME)
                .as_path()
        )
    );
    assert_eq!(migrations[1].name(), "20240102000000_second");

    std::fs::remove_dir_all(root).expect("temporary migration directory should be removable");
}

#[test]
fn migration_directories_require_a_migration_script() {
    let root = temporary_path("missing_migration_script");
    let missing_directory = root.join("20240101000000_missing");
    std::fs::create_dir_all(&missing_directory).expect("migration directory should be creatable");

    let error = TestMigrationDirectory::new(&root)
        .read_all()
        .expect_err("missing migration script should be rejected");

    assert!(matches!(
        error,
        MigrationSourceError::MissingMigrationScript { directory }
            if directory == missing_directory
    ));

    std::fs::remove_dir_all(root).expect("temporary migration directory should be removable");
}

#[test]
fn creates_timestamped_migration_directories_with_slugified_names() {
    let root = temporary_path("create_migration");
    let directory = TestMigrationDirectory::new(&root);

    let migration = directory
        .create_migration("Add Users!", "SELECT 1;")
        .expect("migration should be created");

    let (timestamp, slug) = migration
        .name()
        .split_once('_')
        .expect("migration name should contain a timestamp and slug");
    assert_eq!(timestamp.len(), 14);
    assert!(
        timestamp
            .chars()
            .all(|character| character.is_ascii_digit())
    );
    assert_eq!(slug, "add_users");
    assert_eq!(migration.sql(), "SELECT 1;");

    let migration_directory = migration
        .directory()
        .expect("created migration should have a directory");
    let sql_path = migration_directory.join(MIGRATION_SQL_FILE_NAME);

    assert_eq!(migration_directory.parent(), Some(root.as_path()));
    assert_eq!(migration.sql_path(), Some(sql_path.as_path()));
    assert_eq!(
        std::fs::read_to_string(sql_path).expect("migration script should be readable"),
        "SELECT 1;"
    );

    std::fs::remove_dir_all(root).expect("temporary migration directory should be removable");
}

#[test]
fn invalid_migration_names_are_reported_by_shared_directory_logic() {
    let root = temporary_path("invalid_migration_name");
    let directory = TestMigrationDirectory::new(&root);

    let error = directory
        .create_migration("---", "SELECT 1;")
        .expect_err("migration name should be rejected");

    assert!(matches!(
        error,
        MigrationSourceError::InvalidMigrationName(name) if name == "---"
    ));

    if root.exists() {
        std::fs::remove_dir_all(root).expect("temporary migration directory should be removable");
    }
}

#[test]
fn validates_backend_neutral_schema_rules() {
    let schema = TestSchema::builder()
        .models(vec![
            TestModel::builder("user")
                .fields(vec![
                    TestField::builder("id", FieldType::int())
                        .attribute(TestAttribute::Id)
                        .build()
                        .expect("field should build"),
                    TestField::builder("posts", FieldType::relation_many("post"))
                        .build()
                        .expect("field should build"),
                ])
                .build()
                .expect("model should build"),
            TestModel::builder("post")
                .fields(vec![
                    TestField::builder("id", FieldType::int())
                        .attributes(vec![TestAttribute::Id])
                        .build()
                        .expect("field should build"),
                    TestField::builder("author_id", FieldType::int())
                        .build()
                        .expect("field should build"),
                    TestField::builder("author", FieldType::relation("user", false, false))
                        .attribute(TestAttribute::Relation(
                            TestRelationAttribute::builder()
                                .field("author_id")
                                .reference("id")
                                .build()
                                .expect("relation should build"),
                        ))
                        .build()
                        .expect("field should build"),
                ])
                .build()
                .expect("model should build"),
        ])
        .build();

    assert!(schema.is_ok());
}

#[test]
fn rejects_ambiguous_graph_backlinks_in_either_relation_order() {
    for (relations, candidate_names) in [
        (
            [("source", "source_id"), ("target", "target_id")],
            "`edge.source`, `edge.target`",
        ),
        (
            [("target", "target_id"), ("source", "source_id")],
            "`edge.target`, `edge.source`",
        ),
    ] {
        for backlinks in [&["outgoing", "incoming"][..], &["outgoing"], &["source"]] {
            let node = model_with_id(
                "node",
                backlinks
                    .iter()
                    .map(|name| {
                        TestField::builder(*name, FieldType::relation_many("edge"))
                            .build()
                            .expect("backlink should build")
                    })
                    .collect(),
            );
            let errors = TestSchema::builder()
                .models(vec![node, graph_edge_model(&relations, false)])
                .build()
                .expect_err("ambiguous backlinks should be rejected");

            let expected = backlinks
                .iter()
                .map(|name| {
                    ValidationError::new(
                        ValidationLocation::FieldType {
                            model: "node".into(),
                            field: (*name).into(),
                            ty: "edge".into(),
                        },
                        format!(
                            "ambiguous relation back-link field `node.{name}`; multiple relations on `edge` reference `node`: {candidate_names}; inference requires exactly one matching relation"
                        ),
                    )
                })
                .collect::<Vec<_>>();

            assert_eq!(errors.into_vec(), expected);
        }
    }
}

#[test]
fn rejects_ambiguous_backlinks_regardless_of_cardinality() {
    for (relations, candidate_names) in [
        (
            [("source", "source_id"), ("target", "target_id")],
            "`edge.source`, `edge.target`",
        ),
        (
            [("target", "target_id"), ("source", "source_id")],
            "`edge.target`, `edge.source`",
        ),
    ] {
        for ty in [
            FieldType::relation_many("edge"),
            FieldType::relation("edge", false, false),
            FieldType::relation("edge", true, false),
        ] {
            let node = model_with_id(
                "node",
                vec![
                    TestField::builder("outgoing", ty)
                        .build()
                        .expect("backlink should build"),
                ],
            );
            let errors = TestSchema::builder()
                .models(vec![node, graph_edge_model(&relations, true)])
                .build()
                .expect_err("a unique FK must not disambiguate backlinks");

            assert_eq!(
                errors.into_vec(),
                vec![ValidationError::new(
                    ValidationLocation::FieldType {
                        model: "node".into(),
                        field: "outgoing".into(),
                        ty: "edge".into(),
                    },
                    format!(
                        "ambiguous relation back-link field `node.outgoing`; multiple relations on `edge` reference `node`: {candidate_names}; inference requires exactly one matching relation"
                    ),
                )]
            );
        }
    }
}

#[test]
fn rejects_multiple_reverse_declarations_even_with_identical_foreign_keys() {
    let node = model_with_id(
        "node",
        vec![
            TestField::builder("outgoing", FieldType::relation_many("edge"))
                .build()
                .expect("backlink should build"),
        ],
    );
    let edge = graph_edge_model(
        &[
            ("source", "source_id"),
            ("target", "source_id"),
            ("alternate", "source_id"),
        ],
        false,
    );
    let errors = TestSchema::builder()
        .models(vec![node, edge])
        .build()
        .expect_err("distinct relation declarations must remain ambiguous");

    assert_eq!(
        errors.into_vec(),
        vec![ValidationError::new(
            ValidationLocation::FieldType {
                model: "node".into(),
                field: "outgoing".into(),
                ty: "edge".into(),
            },
            "ambiguous relation back-link field `node.outgoing`; multiple relations on `edge` reference `node`: `edge.source`, `edge.target`, `edge.alternate`; inference requires exactly one matching relation",
        )]
    );
}

#[test]
fn allows_inferred_relations_without_explicit_reverse_candidates() {
    let node = model_with_id(
        "node",
        vec![
            TestField::builder("edges", FieldType::relation_many("edge"))
                .build()
                .expect("backlink should build"),
            TestField::builder("edge", FieldType::relation("edge", false, false))
                .build()
                .expect("backlink should build"),
            TestField::builder("optional_edge", FieldType::relation("edge", true, false))
                .build()
                .expect("backlink should build"),
        ],
    );
    let edge = model_with_id(
        "edge",
        vec![
            TestField::builder("other_id", FieldType::int())
                .build()
                .expect("field should build"),
            TestField::builder("inferred_node", FieldType::relation_many("node"))
                .build()
                .expect("backlink should build"),
            forward_relation("other", "other", "other_id"),
        ],
    );

    for name in ["edges", "edge", "optional_edge"] {
        assert!(
            node.infer_reverse_relation(node.field_named(name).expect("backlink exists"), &edge)
                .expect("inference should not be ambiguous")
                .is_none()
        );
    }

    TestSchema::builder()
        .models(vec![node, edge, model_with_id("other", vec![])])
        .build()
        .expect("missing reverse metadata should remain valid");
}

#[test]
fn infers_only_matching_explicit_reverse_relations_case_insensitively() {
    let node = model_with_id(
        "node",
        vec![
            TestField::builder("outgoing", FieldType::relation_many("edge"))
                .build()
                .expect("backlink should build"),
        ],
    );
    let backlink = node.field_named("outgoing").expect("backlink exists");

    for target in ["node", "Node", "nOdE"] {
        let edge = model_with_id(
            "edge",
            vec![
                TestField::builder("source_id", FieldType::int())
                    .build()
                    .expect("field should build"),
                TestField::builder("inferred_node", FieldType::relation_many("node"))
                    .build()
                    .expect("backlink should build"),
                forward_relation("other", "other", "source_id"),
                forward_relation("source", target, "source_id"),
            ],
        );
        let reverse = node
            .infer_reverse_relation(backlink, &edge)
            .expect("inference should not be ambiguous")
            .expect("one explicit reverse relation should be inferred");

        assert!(std::ptr::eq(
            reverse,
            edge.field_named("source").expect("reverse relation exists")
        ));
        let relation = reverse.relation().expect("reverse relation is explicit");
        assert_eq!(relation.fields(), ["source_id"]);
        assert_eq!(relation.references(), ["id"]);
    }
}

#[test]
fn allows_multiple_forward_relations_without_backlinks() {
    TestSchema::builder()
        .models(vec![
            model_with_id("node", vec![]),
            graph_edge_model(&[("source", "source_id"), ("target", "target_id")], false),
        ])
        .build()
        .expect("multiple explicit forward relations should remain valid");
}

#[test]
fn requires_optional_backlink_for_a_single_unique_reverse_relation() {
    for (ty, should_pass) in [
        (FieldType::relation_many("edge"), false),
        (FieldType::relation("edge", false, false), false),
        (FieldType::relation("edge", true, false), true),
    ] {
        let node = model_with_id(
            "node",
            vec![
                TestField::builder("edge", ty)
                    .build()
                    .expect("backlink should build"),
            ],
        );
        let schema = TestSchema::builder()
            .models(vec![
                node,
                graph_edge_model(&[("source", "source_id")], true),
            ])
            .build();

        if should_pass {
            schema.expect("optional one-to-one backlink should remain valid");
        } else {
            assert_eq!(
                schema
                    .expect_err("a unique reverse relation requires an optional backlink")
                    .into_vec(),
                vec![ValidationError::new(
                    ValidationLocation::FieldType {
                        model: "node".into(),
                        field: "edge".into(),
                        ty: "edge".into(),
                    },
                    "relation back-link field `node.edge` must be optional because `edge.source` references it through unique relation fields; use `edge?`",
                )]
            );
        }
    }
}

#[test]
fn self_relation_inference_requires_a_single_explicit_candidate() {
    for forward_names in [&["parent"][..], &["parent", "guardian"]] {
        let mut fields = vec![
            TestField::builder("parent_id", FieldType::int())
                .build()
                .expect("field should build"),
            TestField::builder("children", FieldType::relation_many("node"))
                .build()
                .expect("backlink should build"),
        ];
        fields.extend(
            forward_names
                .iter()
                .map(|name| forward_relation(name, "node", "parent_id")),
        );
        let node = model_with_id("node", fields);
        let inferred = node.infer_reverse_relation(
            node.field_named("children").expect("backlink exists"),
            &node,
        );

        if forward_names.len() == 1 {
            assert_eq!(
                inferred
                    .expect("inference should not be ambiguous")
                    .expect("one explicit self-relation should be inferred")
                    .name(),
                "parent"
            );
            TestSchema::builder()
                .model(node)
                .build()
                .expect("a single explicit self-relation should remain valid");
        } else {
            let message = "ambiguous relation back-link field `node.children`; multiple relations on `node` reference `node`: `node.parent`, `node.guardian`; inference requires exactly one matching relation";
            assert_eq!(
                inferred.expect_err("two explicit self-relations must be ambiguous"),
                message
            );
            assert_eq!(
                TestSchema::builder()
                    .model(node)
                    .build()
                    .expect_err("ambiguous self-relation backlink should be rejected")
                    .into_vec(),
                vec![ValidationError::new(
                    ValidationLocation::FieldType {
                        model: "node".into(),
                        field: "children".into(),
                        ty: "node".into(),
                    },
                    message,
                )]
            );
        }
    }
}

#[test]
fn rejects_duplicate_fields() {
    let error = TestModel::builder("user")
        .fields(vec![
            TestField::builder("id", FieldType::int())
                .attribute(TestAttribute::Id)
                .build()
                .expect("field should build"),
            TestField::builder("id", FieldType::string())
                .build()
                .expect("field should build"),
        ])
        .build()
        .expect_err("duplicate field should be rejected");

    assert!(error.to_string().contains("duplicate field `id`"));
}

#[test]
fn rejects_unknown_relation_targets() {
    let schema = TestSchema::builder()
        .model(
            TestModel::builder("post")
                .fields(vec![
                    TestField::builder("id", FieldType::int())
                        .attribute(TestAttribute::Id)
                        .build()
                        .expect("field should build"),
                    TestField::builder("author", FieldType::relation("Missing", true, false))
                        .build()
                        .expect("field should build"),
                ])
                .build()
                .expect("model should build"),
        )
        .build()
        .expect_err("unknown relation target should be rejected");

    assert!(
        schema
            .to_string()
            .contains("unknown relation target model `Missing`")
    );
}

#[test]
fn accepts_compound_unique_constraints_and_indexes() {
    let model = TestModel::builder("post_locale")
        .fields(vec![
            TestField::builder("id", FieldType::int())
                .attribute(TestAttribute::Id)
                .build()
                .expect("field should build"),
            TestField::builder("post_id", FieldType::int())
                .build()
                .expect("field should build"),
            TestField::builder("locale", FieldType::string())
                .build()
                .expect("field should build"),
        ])
        .attributes(vec![
            TestModelAttribute::Unique(
                TestModelUniqueAttribute::builder()
                    .fields(vec!["post_id".into(), "locale".into()])
                    .build()
                    .expect("unique attribute should build"),
            ),
            TestModelAttribute::Index(
                TestModelIndexAttribute::builder()
                    .fields(vec!["locale".into(), "post_id".into()])
                    .build()
                    .expect("index attribute should build"),
            ),
        ])
        .build();

    assert!(model.is_ok());
}

#[test]
fn rejects_relation_fields_in_compound_constraints() {
    let unique_error = TestModel::builder("post_locale")
        .fields(vec![
            TestField::builder("id", FieldType::int())
                .attribute(TestAttribute::Id)
                .build()
                .expect("field should build"),
            TestField::builder("post", FieldType::relation("post", true, false))
                .build()
                .expect("field should build"),
        ])
        .attribute(TestModelAttribute::Unique(
            TestModelUniqueAttribute::builder()
                .field("post")
                .build()
                .expect("unique attribute should build"),
        ))
        .build()
        .expect_err("relation field should not be usable in a unique constraint");

    assert!(
        unique_error
            .to_string()
            .contains("unique field `post` must be scalar")
    );

    let index_error = TestModel::builder("post_locale")
        .fields(vec![
            TestField::builder("id", FieldType::int())
                .attribute(TestAttribute::Id)
                .build()
                .expect("field should build"),
            TestField::builder("post", FieldType::relation("post", true, false))
                .build()
                .expect("field should build"),
        ])
        .attribute(TestModelAttribute::Index(
            TestModelIndexAttribute::builder()
                .field("post")
                .build()
                .expect("index attribute should build"),
        ))
        .build()
        .expect_err("relation field should not be usable in an index");

    assert!(
        index_error
            .to_string()
            .contains("index field `post` must be scalar")
    );
}

#[test]
fn rejects_mixed_field_and_model_primary_keys() {
    let error = TestModel::builder("like")
        .fields(vec![
            TestField::builder("post_id", FieldType::int())
                .attribute(TestAttribute::Id)
                .build()
                .expect("field should build"),
            TestField::builder("user_id", FieldType::int())
                .build()
                .expect("field should build"),
        ])
        .attribute(TestModelAttribute::Id(
            ModelPrimaryKeyAttribute::<TestDialect>::builder()
                .fields(vec!["post_id".into(), "user_id".into()])
                .build()
                .expect("primary key should build"),
        ))
        .build()
        .expect_err("model should fail");

    assert!(
        error
            .to_string()
            .contains("cannot mix field-level `@id` with model-level `@@id`")
    );
}

#[test]
fn rust_type_overrides_remain_limited_to_strings() {
    let valid = TestField::builder("postal_code", FieldType::string())
        .attribute(TestAttribute::RustType(TestRustTypeAttribute::new(
            "PostalCode",
        )))
        .build();

    assert!(valid.is_ok());

    let error = TestField::builder("user_id", FieldType::int())
        .attribute(TestAttribute::RustType(TestRustTypeAttribute::new(
            "UserId",
        )))
        .build()
        .expect_err("non-string override should fail");

    assert!(
        error
            .to_string()
            .contains("only supported on `String` fields")
    );
}

fn model_with_id(name: &str, fields: Vec<TestField>) -> TestModel {
    let mut model = TestModel::builder(name).field(
        TestField::builder("id", FieldType::int())
            .attribute(TestAttribute::Id)
            .build()
            .expect("id field should build"),
    );
    for field in fields {
        model = model.field(field);
    }
    model.build().expect("model should build")
}

fn forward_relation(name: &str, target: &str, foreign_key: &str) -> TestField {
    TestField::builder(name, FieldType::relation(target, false, false))
        .attribute(TestAttribute::Relation(
            TestRelationAttribute::builder()
                .field(foreign_key)
                .reference("id")
                .build()
                .expect("relation should build"),
        ))
        .build()
        .expect("relation field should build")
}

fn graph_edge_model(relations: &[(&str, &str)], unique_source: bool) -> TestModel {
    let mut source_id = TestField::builder("source_id", FieldType::int());
    if unique_source {
        source_id = source_id.attribute(TestAttribute::Unique);
    }
    let mut fields = vec![
        source_id.build().expect("field should build"),
        TestField::builder("target_id", FieldType::int())
            .build()
            .expect("field should build"),
    ];
    fields.extend(
        relations
            .iter()
            .map(|(name, foreign_key)| forward_relation(name, "node", foreign_key)),
    );
    model_with_id("edge", fields)
}

fn temporary_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "vitrail_core_{label}_{}_{}",
        std::process::id(),
        unique_suffix()
    ))
}

fn unique_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock should be after unix epoch")
        .as_nanos()
}
