use crate::support::{TestDatabase, apply_schema};
use sqlx::postgres::PgPoolOptions;
use vitrail_pg::{
    DeleteMany, PostgresSchema, Query, QueryFilter, QueryFilterValue, QueryModel, QueryResult,
    QueryVariables, UpdateData, UpdateMany, VitrailClient, delete, query, schema, update,
};

schema! {
    name ordered_schema

    model team {
        id    Int    @id
        users user[]
    }

    model user {
        id      Int     @id
        age     Int
        marked  Boolean
        team_id Int
        team    team    @relation(fields: [team_id], references: [id])
    }
}

pub(crate) use self::ordered_schema as pg_ordered_schema;

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = user,
    variables = QueryVariables,
    order_by(age = asc)
)]
struct UserAge {
    age: i64,
}

#[derive(QueryVariables)]
struct Bounds {
    min_age: i64,
    max_age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = user,
    variables = Bounds,
    where(age = gte(min_age)),
    where(age = lt(max_age)),
    order_by(age = asc)
)]
struct UserInRange {
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = user,
    variables = Bounds,
    where(age = lt(max_age)),
    order_by(age = asc)
)]
struct UserWithFieldBound {
    #[vitrail(where(gte = min_age))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = team,
    variables = Bounds,
    order_by(id = asc)
)]
struct TeamWithRangeUsers {
    id: i64,
    #[vitrail(include)]
    users: Vec<UserInRange>,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_schema::Schema, model = user)]
struct MarkData {
    marked: bool,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = user,
    data = MarkData,
    variables = Bounds,
    where(age = gte(min_age)),
    where(age = lt(max_age))
)]
struct MarkRange;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::ordered_schema::Schema,
    model = user,
    variables = Bounds,
    where(age = gt(min_age)),
    where(age = lte(max_age))
)]
struct DeleteRange;

async fn setup() -> (TestDatabase, VitrailClient) {
    let database = TestDatabase::new().await;
    apply_schema(
        database.url(),
        &PostgresSchema::from_schema_access::<crate::ordered_schema::Schema>(),
    )
    .await;
    let pool = PgPoolOptions::new()
        .connect(database.url())
        .await
        .expect("connect for ordered-filter seed");
    // Team 1 satisfies each bound on different users, but not on any one user.
    sqlx::raw_sql(
        r#"INSERT INTO "team" ("id") VALUES (1), (2), (3);
INSERT INTO "user" ("id", "age", "marked", "team_id") VALUES
(17, 17, false, 1), (18, 18, false, 2), (64, 64, false, 2), (65, 65, false, 1);"#,
    )
    .execute(&pool)
    .await
    .expect("seed ordered-filter boundaries");
    pool.close().await;
    let client = VitrailClient::new(database.url())
        .await
        .expect("create ordered-filter client");
    (database, client)
}

async fn runtime_ages(
    client: &VitrailClient,
    filter: QueryFilter,
    variables: QueryVariables,
) -> Vec<i64> {
    let mut selection = UserAge::selection();
    selection.filter = Some(filter);
    client
        .find_many(
            Query::<crate::ordered_schema::Schema, UserAge>::with_selection_and_variables(
                selection, variables,
            ),
        )
        .await
        .expect("execute runtime ordered filter")
        .into_iter()
        .map(|user| user.age)
        .collect()
}

async fn user_states(client: &VitrailClient) -> Vec<(i64, bool)> {
    client
        .find_many(query! {
            crate::ordered_schema,
            user { select: { age: true, marked: true }, order_by: [{ age: asc }] }
        })
        .await
        .expect("read mutation effects")
        .into_iter()
        .map(|user| (user.age, user.marked))
        .collect()
}

#[tokio::test]
async fn runtime_boundaries_variables_and_boolean_composition() {
    let (database, client) = setup().await;
    for (operator, bound, expected) in [
        (
            QueryFilter::lt as fn(&'static str, QueryFilterValue) -> QueryFilter,
            18_i64,
            vec![17],
        ),
        (QueryFilter::lte, 18, vec![17, 18]),
        (QueryFilter::gt, 64, vec![65]),
        (QueryFilter::gte, 64, vec![64, 65]),
    ] {
        for (operand, variables) in [
            (QueryFilterValue::value(bound), QueryVariables::new()),
            (
                QueryFilterValue::variable("bound"),
                QueryVariables::from_values(vec![("bound", bound.into())]),
            ),
        ] {
            assert_eq!(
                runtime_ages(&client, operator("age", operand), variables).await,
                expected
            );
        }
    }
    assert_eq!(
        runtime_ages(
            &client,
            QueryFilter::And(vec![
                QueryFilter::gte("age", 18_i64),
                QueryFilter::lt("age", 65_i64),
            ]),
            QueryVariables::new(),
        )
        .await,
        [18, 64]
    );
    assert_eq!(
        runtime_ages(
            &client,
            QueryFilter::And(vec![
                QueryFilter::Or(vec![
                    QueryFilter::lt("age", 18_i64),
                    QueryFilter::gte("age", 64_i64),
                ]),
                QueryFilter::Not(Box::new(QueryFilter::eq("age", 65_i64))),
            ]),
            QueryVariables::new(),
        )
        .await,
        [17, 64]
    );
    client.close().await;
    database.cleanup().await;
}

#[tokio::test]
async fn helper_and_derive_boundaries_and_keyset() {
    let (database, client) = setup().await;
    macro_rules! check {
        ($filter:tt, $expected:expr) => {
            let users = client
                .find_many(query! {
                    crate::ordered_schema,
                    user {
                        select: { age: true },
                        where: { age: $filter },
                        order_by: [{ age: asc }],
                    }
                })
                .await
                .expect("execute helper ordered filter");
            assert_eq!(
                users.iter().map(|user| user.age).collect::<Vec<_>>(),
                $expected
            );
        };
    }
    check!({ lt: 18_i64 }, [17]);
    check!({ lte: 18_i64 }, [17, 18]);
    check!({ gt: 64_i64 }, [65]);
    check!({ gte: 64_i64 }, [64, 65]);
    check!({ gte: 18_i64, lt: 65_i64 }, [18, 64]);
    check!({ gt: 17_i64, lte: 64_i64 }, [18, 64]);

    let root = client
        .find_many(crate::ordered_schema::query_with_variables::<UserInRange>(
            Bounds {
                min_age: 18,
                max_age: 65,
            },
        ))
        .await
        .expect("execute repeated container bounds");
    assert_eq!(
        root.iter().map(|user| user.age).collect::<Vec<_>>(),
        [18, 64]
    );
    let field = client
        .find_many(crate::ordered_schema::query_with_variables::<
            UserWithFieldBound,
        >(Bounds {
            min_age: 18,
            max_age: 65,
        }))
        .await
        .expect("execute field and container bounds together");
    assert_eq!(
        field.iter().map(|user| user.age).collect::<Vec<_>>(),
        [18, 64]
    );

    let cursor = 18_i64;
    let page = client
        .find_many(query! {
            crate::ordered_schema,
            user {
                select: { age: true },
                where: { age: { gt: cursor } },
                order_by: [{ age: asc }],
                limit: 1_i64,
            }
        })
        .await
        .expect("execute keyset page");
    assert_eq!(page.iter().map(|user| user.age).collect::<Vec<_>>(), [64]);
    client.close().await;
    database.cleanup().await;
}

#[tokio::test]
async fn relation_ranges_require_one_matching_row_and_preserve_nested_selection() {
    let (database, client) = setup().await;
    let min_age = 18_i64;
    let max_age = 65_i64;
    let teams = client
        .find_many(query! {
            crate::ordered_schema,
            team {
                select: { id: true },
                where: { users: { age: { gte: min_age, lt: max_age } } },
                order_by: [{ id: asc }],
            }
        })
        .await
        .expect("execute same-row relation range");
    assert_eq!(teams.iter().map(|team| team.id).collect::<Vec<_>>(), [2]);

    assert_eq!(
        runtime_ages(
            &client,
            QueryFilter::relation(
                "team",
                QueryFilter::relation(
                    "users",
                    QueryFilter::And(vec![
                        QueryFilter::gte("age", min_age),
                        QueryFilter::lt("age", max_age),
                    ])
                )
            ),
            QueryVariables::new(),
        )
        .await,
        [18, 64]
    );

    let teams = client
        .find_many(query! {
            crate::ordered_schema,
            team {
                select: { id: true },
                include: {
                    users: {
                        select: { age: true },
                        where: { age: { gte: min_age, lt: max_age } },
                        order_by: [{ age: asc }],
                    },
                },
                order_by: [{ id: asc }],
            }
        })
        .await
        .expect("execute nested helper range");
    let expected = vec![(1, vec![]), (2, vec![18, 64]), (3, vec![])];
    assert_eq!(
        teams
            .iter()
            .map(|team| (
                team.id,
                team.users.iter().map(|user| user.age).collect::<Vec<_>>()
            ))
            .collect::<Vec<_>>(),
        expected
    );
    let derived = client
        .find_many(crate::ordered_schema::query_with_variables::<
            TeamWithRangeUsers,
        >(Bounds { min_age, max_age }))
        .await
        .expect("execute nested derive range");
    assert_eq!(
        derived
            .iter()
            .map(|team| (
                team.id,
                team.users.iter().map(|user| user.age).collect::<Vec<_>>()
            ))
            .collect::<Vec<_>>(),
        expected
    );
    client.close().await;
    database.cleanup().await;
}

#[tokio::test]
async fn helper_mutations_bind_set_before_bounds_and_capture_nested_ranges() {
    let (database, client) = setup().await;
    let min_age = 18_i64;
    let max_age = 65_i64;
    let mark = update! {
        crate::ordered_schema,
        user {
            data: { marked: true },
            where: { age: { gte: min_age, lt: max_age } },
        }
    };
    assert_eq!(
        mark.to_sql().unwrap(),
        r#"UPDATE "user" AS "t0" SET "marked" = $1 WHERE (("t0"."age")::bigint >= $2 AND ("t0"."age")::bigint < $3)"#
    );
    assert_eq!(client.update_many(mark).await.unwrap(), 2);
    assert_eq!(
        user_states(&client).await,
        [(17, false), (18, true), (64, true), (65, false)]
    );

    let unmark = update! {
        crate::ordered_schema,
        user {
            data: { marked: false },
            where: { team: { users: { age: { gte: min_age, lt: max_age } } } },
        }
    };
    let sql = unmark.to_sql().unwrap();
    assert_eq!(sql.matches("EXISTS").count(), 2, "{sql}");
    assert!(sql.contains(r#"SET "marked" = $1"#), "{sql}");
    assert!(
        sql.contains(r#"(("t2"."age")::bigint >= $2 AND ("t2"."age")::bigint < $3)"#),
        "{sql}"
    );
    assert_eq!(client.update_many(unmark).await.unwrap(), 2);
    assert_eq!(
        user_states(&client).await,
        [(17, false), (18, false), (64, false), (65, false)]
    );

    let remove = delete! {
        crate::ordered_schema,
        user { where: { team: { users: { age: { gte: min_age, lt: max_age } } } } }
    };
    let sql = remove.to_sql().unwrap();
    assert_eq!(sql.matches("EXISTS").count(), 2, "{sql}");
    assert!(
        sql.contains(r#"(("t2"."age")::bigint >= $1 AND ("t2"."age")::bigint < $2)"#),
        "{sql}"
    );
    assert_eq!(client.delete_many(remove).await.unwrap(), 2);
    assert_eq!(user_states(&client).await, [(17, false), (65, false)]);
    client.close().await;
    database.cleanup().await;
}

#[tokio::test]
async fn derive_mutations_respect_inclusive_and_exclusive_bounds() {
    let (database, client) = setup().await;
    let mark = crate::ordered_schema::update_many_with_variables::<MarkRange>(
        Bounds {
            min_age: 18,
            max_age: 65,
        },
        MarkData { marked: true },
    );
    assert_eq!(client.update_many(mark).await.unwrap(), 2);
    assert_eq!(
        user_states(&client).await,
        [(17, false), (18, true), (64, true), (65, false)]
    );
    let remove = crate::ordered_schema::delete_many_with_variables::<DeleteRange>(Bounds {
        min_age: 17,
        max_age: 64,
    });
    assert_eq!(client.delete_many(remove).await.unwrap(), 2);
    assert_eq!(user_states(&client).await, [(17, false), (65, false)]);
    client.close().await;
    database.cleanup().await;
}
