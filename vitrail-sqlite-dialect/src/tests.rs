use crate::{
    Attribute, BindingValue, DefaultAttribute, Field, FieldType, InsertValue, InsertValues, Model,
    ModelAttribute, ModelPrimaryKeyAttribute, OperationKind, QueryFilter, QueryFilterValue,
    QueryRelationSelection, QuerySelection, QueryVariableValue, QueryVariables, RelationAttribute,
    ResultColumn, ScalarType, Schema, SqliteFamilyFlavor, SqliteSchema, UpdateValue, UpdateValues,
    compile_delete_many, compile_delete_many_with_flavor, compile_insert, compile_query,
    compile_query_with_flavor, compile_update_many, compile_update_many_with_flavor,
};

pub(crate) fn compound_relation_models(
    backlinks: &[&str],
    forward_relations: &[&str],
) -> (Model, Model) {
    let mut node = Model::builder("node")
        .fields(
            ["id", "tenant_id"]
                .into_iter()
                .map(|name| {
                    Field::builder(name, FieldType::int())
                        .build()
                        .expect("node key field should build")
                })
                .collect(),
        )
        .attribute(ModelAttribute::Id(
            ModelPrimaryKeyAttribute::builder()
                .fields(vec!["tenant_id".into(), "id".into()])
                .build()
                .expect("compound primary key should build"),
        ));
    for name in backlinks {
        node = node.field(
            Field::builder(*name, FieldType::relation_many("edge"))
                .build()
                .expect("backlink should build"),
        );
    }

    let mut edge = Model::builder("edge").field(
        Field::builder("id", FieldType::int())
            .attribute(Attribute::Id)
            .build()
            .expect("edge id should build"),
    );
    for name in forward_relations {
        // Column declaration order intentionally differs from relation metadata order.
        for column in [format!("{name}_id"), format!("{name}_tenant_id")] {
            edge = edge.field(
                Field::builder(column, FieldType::int())
                    .build()
                    .expect("foreign key field should build"),
            );
        }
        edge = edge.field(
            Field::builder(*name, FieldType::relation("node", false, false))
                .attribute(Attribute::Relation(
                    RelationAttribute::builder()
                        .fields(vec![format!("{name}_tenant_id"), format!("{name}_id")])
                        .references(vec!["tenant_id".into(), "id".into()])
                        .build()
                        .expect("relation metadata should build"),
                ))
                .build()
                .expect("forward relation should build"),
        );
    }

    (
        node.build().expect("node model should build"),
        edge.build().expect("edge model should build"),
    )
}

fn test_schema() -> Schema {
    Schema::builder()
        .model(
            Model::builder("user")
                .fields(vec![
                    Field::builder("id", FieldType::int())
                        .attributes(vec![
                            Attribute::Id,
                            Attribute::Default(DefaultAttribute::autoincrement()),
                        ])
                        .build()
                        .expect("id field should build"),
                    Field::builder("email", FieldType::string())
                        .build()
                        .expect("email field should build"),
                    Field::builder("active", FieldType::scalar(ScalarType::Boolean, false))
                        .build()
                        .expect("active field should build"),
                ])
                .build()
                .expect("user model should build"),
        )
        .build()
        .expect("test schema should build")
}

fn relation_schema() -> Schema {
    Schema::builder()
        .models(vec![
            Model::builder("user")
                .fields(vec![
                    Field::builder("id", FieldType::int())
                        .attribute(Attribute::Id)
                        .build()
                        .expect("user id field should build"),
                    Field::builder("posts", FieldType::relation("post", false, true))
                        .build()
                        .expect("posts relation should build"),
                ])
                .build()
                .expect("user model should build"),
            Model::builder("post")
                .fields(vec![
                    Field::builder("id", FieldType::int())
                        .attribute(Attribute::Id)
                        .build()
                        .expect("post id field should build"),
                    Field::builder("author_id", FieldType::int())
                        .build()
                        .expect("author id field should build"),
                    Field::builder("author", FieldType::relation("user", false, false))
                        .attribute(Attribute::Relation(
                            RelationAttribute::builder()
                                .field("author_id")
                                .reference("id")
                                .build()
                                .expect("author relation metadata should build"),
                        ))
                        .build()
                        .expect("author relation should build"),
                ])
                .build()
                .expect("post model should build"),
        ])
        .build()
        .expect("relation schema should build")
}

fn id_selection(model: &'static str) -> QuerySelection {
    QuerySelection {
        model,
        scalar_fields: vec!["id"],
        relations: Vec::new(),
        filter: None,
        order_by: Vec::new(),
        skip: None,
        limit: None,
    }
}

#[test]
fn compiles_inferred_compound_relation_includes_and_mutation_filters_for_both_flavors() {
    let (node, edge) = compound_relation_models(&["outgoing"], &["source"]);
    let schema = Schema::builder()
        .models(vec![node, edge])
        .build()
        .expect("single reverse relation schema should build");
    let filter = QueryFilter::relation(
        "outgoing",
        QueryFilter::eq("id", QueryFilterValue::value(10_i64)),
    );
    let selection = QuerySelection {
        relations: vec![QueryRelationSelection {
            field: "outgoing",
            selection: id_selection("edge"),
        }],
        filter: Some(filter.clone()),
        ..id_selection("node")
    };
    let variables = QueryVariables::new();

    for (flavor, first, second) in [
        (SqliteFamilyFlavor::Native, "?1", "?2"),
        (
            SqliteFamilyFlavor::D1,
            "CAST(?1 AS INTEGER)",
            "CAST(?2 AS INTEGER)",
        ),
    ] {
        let query = compile_query_with_flavor(&schema, &selection, &variables, flavor)
            .expect("inferred relation query should compile");
        let sql = query.sql();
        for predicate in [
            r#"FROM "edge" AS "t1" WHERE "t1"."source_tenant_id" = "t0"."tenant_id" AND "t1"."source_id" = "t0"."id""#.to_owned(),
            format!(r#"EXISTS (SELECT 1 FROM "edge" AS "t2" WHERE "t2"."source_tenant_id" = "t0"."tenant_id" AND "t2"."source_id" = "t0"."id" AND "t2"."id" = {first})"#),
        ] {
            assert!(
                sql.contains(&predicate),
                "{flavor:?}: missing {predicate} in {sql}"
            );
        }
        assert_eq!(query.bindings(), &[BindingValue::Int(10)]);

        let update = compile_update_many_with_flavor(
            &schema,
            "node",
            &UpdateValues::from_values(vec![("id", UpdateValue::from(3_i64))]),
            Some(&filter),
            &variables,
            flavor,
        )
        .expect("inferred relation update filter should compile");
        assert_eq!(
            update.sql(),
            format!(
                r#"UPDATE "node" AS "t0" SET "id" = {first} WHERE EXISTS (SELECT 1 FROM "edge" AS "t1" WHERE "t1"."source_tenant_id" = "t0"."tenant_id" AND "t1"."source_id" = "t0"."id" AND "t1"."id" = {second})"#
            ),
            "{flavor:?}"
        );
        assert_eq!(
            update.bindings(),
            &[BindingValue::Int(3), BindingValue::Int(10)]
        );

        let delete =
            compile_delete_many_with_flavor(&schema, "node", Some(&filter), &variables, flavor)
                .expect("inferred relation delete filter should compile");
        assert_eq!(
            delete.sql(),
            format!(
                r#"DELETE FROM "node" AS "t0" WHERE EXISTS (SELECT 1 FROM "edge" AS "t1" WHERE "t1"."source_tenant_id" = "t0"."tenant_id" AND "t1"."source_id" = "t0"."id" AND "t1"."id" = {first})"#
            ),
            "{flavor:?}"
        );
        assert_eq!(delete.bindings(), &[BindingValue::Int(10)]);
    }
}

#[test]
fn compiles_multiple_explicit_forward_relations_for_both_flavors() {
    let (node, edge) = compound_relation_models(&[], &["source", "target"]);
    let schema = Schema::builder()
        .models(vec![node, edge])
        .build()
        .expect("multiple forward relations without backlinks should build");
    let selection = QuerySelection {
        relations: ["source", "target"]
            .into_iter()
            .map(|field| QueryRelationSelection {
                field,
                selection: id_selection("node"),
            })
            .collect(),
        filter: Some(QueryFilter::And(vec![
            QueryFilter::relation(
                "source",
                QueryFilter::eq("id", QueryFilterValue::value(1_i64)),
            ),
            QueryFilter::relation(
                "target",
                QueryFilter::eq("id", QueryFilterValue::value(2_i64)),
            ),
        ])),
        ..id_selection("edge")
    };

    for (flavor, first, second) in [
        (SqliteFamilyFlavor::Native, "?1", "?2"),
        (
            SqliteFamilyFlavor::D1,
            "CAST(?1 AS INTEGER)",
            "CAST(?2 AS INTEGER)",
        ),
    ] {
        let query = compile_query_with_flavor(&schema, &selection, &QueryVariables::new(), flavor)
            .expect("explicit relation query should compile");
        let sql = query.sql();
        for predicate in [
            r#"FROM "node" AS "t1" WHERE "t1"."tenant_id" = "t0"."source_tenant_id" AND "t1"."id" = "t0"."source_id" LIMIT 1"#.to_owned(),
            r#"FROM "node" AS "t2" WHERE "t2"."tenant_id" = "t0"."target_tenant_id" AND "t2"."id" = "t0"."target_id" LIMIT 1"#.to_owned(),
            format!(r#"EXISTS (SELECT 1 FROM "node" AS "t3" WHERE "t3"."tenant_id" = "t0"."source_tenant_id" AND "t3"."id" = "t0"."source_id" AND "t3"."id" = {first})"#),
            format!(r#"EXISTS (SELECT 1 FROM "node" AS "t4" WHERE "t4"."tenant_id" = "t0"."target_tenant_id" AND "t4"."id" = "t0"."target_id" AND "t4"."id" = {second})"#),
        ] {
            assert!(
                sql.contains(&predicate),
                "{flavor:?}: missing {predicate} in {sql}"
            );
        }
        assert_eq!(
            query.bindings(),
            &[BindingValue::Int(1), BindingValue::Int(2)]
        );
    }
}

#[test]
fn query_compilation_returns_normalized_bindings_and_result_metadata() {
    let schema = test_schema();
    let selection = QuerySelection {
        model: "user",
        scalar_fields: vec!["id", "email"],
        relations: Vec::new(),
        filter: Some(QueryFilter::eq("id", QueryFilterValue::variable("user_id"))),
        order_by: Vec::new(),
        skip: None,
        limit: None,
    };
    let variables = QueryVariables::from_values(vec![("user_id", QueryVariableValue::Int(7))]);

    let statement = compile_query(&schema, &selection, &variables).expect("query should compile");

    assert_eq!(
        statement.sql(),
        r#"SELECT "t0"."id" AS "user__id", "t0"."email" AS "user__email" FROM "user" AS "t0" WHERE "t0"."id" = ?1"#
    );
    assert_eq!(statement.operation(), OperationKind::Query);
    assert_eq!(statement.bindings(), &[BindingValue::Int(7)]);
    assert_eq!(
        statement.result_columns(),
        &[
            ResultColumn::scalar("user__id", ScalarType::Int, false),
            ResultColumn::scalar("user__email", ScalarType::String, false),
        ]
    );
}

#[test]
fn query_compilation_describes_root_relation_result_columns() {
    let schema = relation_schema();
    let selection = QuerySelection {
        model: "user",
        scalar_fields: vec!["id"],
        relations: vec![QueryRelationSelection {
            field: "posts",
            selection: QuerySelection {
                model: "post",
                scalar_fields: vec!["id"],
                relations: Vec::new(),
                filter: None,
                order_by: Vec::new(),
                skip: None,
                limit: None,
            },
        }],
        filter: None,
        order_by: Vec::new(),
        skip: None,
        limit: None,
    };

    let statement = compile_query(&schema, &selection, &QueryVariables::new())
        .expect("relation query should compile");

    assert_eq!(
        statement.result_columns(),
        &[
            ResultColumn::scalar("user__id", ScalarType::Int, false),
            ResultColumn::relation("user__posts", true, false),
        ]
    );
}

#[test]
fn write_compilers_preserve_binding_order_and_operation_kinds() {
    let schema = test_schema();

    let insert = compile_insert(
        &schema,
        "user",
        &InsertValues::from_values(vec![
            ("email", InsertValue::from("alice@example.com")),
            ("active", InsertValue::from(true)),
        ]),
        &["id", "email"],
    )
    .expect("insert should compile");

    assert_eq!(
        insert.sql(),
        r#"INSERT INTO "user" ("email", "active") VALUES (?1, ?2) RETURNING "user"."id" AS "user__id", "user"."email" AS "user__email""#
    );
    assert_eq!(insert.operation(), OperationKind::Insert);
    assert_eq!(
        insert.bindings(),
        &[
            BindingValue::String("alice@example.com".to_owned()),
            BindingValue::Bool(true),
        ]
    );
    assert_eq!(
        insert.result_columns(),
        &[
            ResultColumn::scalar("user__id", ScalarType::Int, false),
            ResultColumn::scalar("user__email", ScalarType::String, false),
        ]
    );

    let variables = QueryVariables::from_values(vec![(
        "email",
        QueryVariableValue::String("alice@example.com".to_owned()),
    )]);
    let filter = QueryFilter::eq("email", QueryFilterValue::variable("email"));
    let update = compile_update_many(
        &schema,
        "user",
        &UpdateValues::from_values(vec![("active", UpdateValue::from(false))]),
        Some(&filter),
        &variables,
    )
    .expect("update should compile");

    assert_eq!(
        update.sql(),
        r#"UPDATE "user" AS "t0" SET "active" = ?1 WHERE "t0"."email" = ?2"#
    );
    assert_eq!(update.operation(), OperationKind::UpdateMany);
    assert_eq!(
        update.bindings(),
        &[
            BindingValue::Bool(false),
            BindingValue::String("alice@example.com".to_owned()),
        ]
    );
    assert!(update.result_columns().is_empty());

    let delete = compile_delete_many(&schema, "user", Some(&filter), &variables)
        .expect("delete should compile");

    assert_eq!(
        delete.sql(),
        r#"DELETE FROM "user" AS "t0" WHERE "t0"."email" = ?1"#
    );
    assert_eq!(delete.operation(), OperationKind::DeleteMany);
    assert_eq!(
        delete.bindings(),
        &[BindingValue::String("alice@example.com".to_owned())]
    );
    assert!(delete.result_columns().is_empty());
}

#[test]
fn collection_validation_uses_backend_neutral_compile_errors() {
    let mut variables = QueryVariables::new();
    variables
        .push("id", QueryVariableValue::Int(1))
        .expect("first variable should be accepted");

    let error = variables
        .push("id", QueryVariableValue::Int(2))
        .expect_err("duplicate variable should be rejected");

    assert_eq!(error.message(), "duplicate query variable `id`");
    assert_eq!(error.to_string(), "duplicate query variable `id`");
}

#[test]
fn native_migration_rendering_is_available_without_a_runtime() {
    let migration = SqliteSchema::from_schema(&test_schema())
        .migrate_from(&SqliteSchema::empty())
        .to_sql();

    assert_eq!(
        migration,
        concat!(
            "-- CreateTable\n",
            "CREATE TABLE \"user\" (\n",
            "    \"id\" INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,\n",
            "    \"email\" TEXT NOT NULL,\n",
            "    \"active\" BOOLEAN NOT NULL\n",
            ");\n\n",
        )
    );
}
