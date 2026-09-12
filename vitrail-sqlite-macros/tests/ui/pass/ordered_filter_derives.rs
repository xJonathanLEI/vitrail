pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, QueryVariables, UpdateData, UpdateMany, schema,
};
extern crate self as vitrail_sqlite;

schema! {
    name ordered_filter_schema

    model user {
        id    Int    @id
        age   Int
        posts post[]
    }

    model post {
        id        Int  @id
        author_id Int
        author    user @relation(fields: [author_id], references: [id])
    }
}

#[derive(QueryVariables)]
struct Bound {
    bound: i64,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct AgeData {
    age: i64,
}

macro_rules! check_operator {
    ($operator:ident, $sql:literal) => {
        mod $operator {
            use super::*;

            #[derive(QueryResult)]
            #[vitrail(
                schema = crate::ordered_filter_schema::Schema,
                model = user,
                variables = Bound,
                where(age = $operator(bound))
            )]
            struct RootQuery {
                id: i64,
            }

            #[derive(QueryResult)]
            #[vitrail(
                schema = crate::ordered_filter_schema::Schema,
                model = user,
                variables = Bound
            )]
            struct FieldQuery {
                #[vitrail(field = "age", where($operator = bound))]
                selected_age: i64,
            }

            #[derive(UpdateMany)]
            #[vitrail(
                schema = crate::ordered_filter_schema::Schema,
                model = user,
                data = AgeData,
                variables = Bound,
                where(age = $operator(bound))
            )]
            struct Update;

            #[derive(DeleteMany)]
            #[vitrail(
                schema = crate::ordered_filter_schema::Schema,
                model = user,
                variables = Bound,
                where(age = $operator(bound))
            )]
            struct Delete;

            pub fn check() {
                let variables = Bound { bound: 18 }.into_query_variables();
                let expected = Some(QueryFilter::$operator(
                    "age",
                    QueryFilterValue::variable("bound"),
                ));
                assert_eq!(RootQuery::selection().filter, None);
                assert_eq!(FieldQuery::selection().filter, None);
                assert_eq!(
                    RootQuery::selection_with_variables(&variables).filter,
                    expected,
                );
                assert_eq!(
                    FieldQuery::selection_with_variables(&variables).filter,
                    expected,
                );
                assert_eq!(Update::filter_with_variables(&variables), expected);
                assert_eq!(Delete::filter_with_variables(&variables), expected);

                let statements = [
                    ordered_filter_schema::query_with_variables::<RootQuery>(
                        Bound { bound: 18 },
                    ).to_sql().unwrap(),
                    ordered_filter_schema::query_with_variables::<FieldQuery>(
                        Bound { bound: 18 },
                    ).to_sql().unwrap(),
                    ordered_filter_schema::update_many_with_variables::<Update>(
                        Bound { bound: 18 }, AgeData { age: 19 },
                    ).to_sql().unwrap(),
                    ordered_filter_schema::delete_many_with_variables::<Delete>(
                        Bound { bound: 18 },
                    ).to_sql().unwrap(),
                ];
                for sql in statements {
                    assert!(sql.contains(concat!(" ", $sql, " ")), "{sql}");
                    assert!(!sql.contains("18"), "{sql}");
                }
            }
        }
    };
}

check_operator!(lt, "<");
check_operator!(lte, "<=");
check_operator!(gt, ">");
check_operator!(gte, ">=");

#[derive(QueryVariables)]
struct Bounds {
    min_age: i64,
    max_age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = user,
    variables = Bounds
)]
#[vitrail(where(age = gte(min_age)))]
#[vitrail(where(age = lt(max_age)))]
struct RangeQuery {
    id: i64,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = user,
    data = AgeData,
    variables = Bounds
)]
#[vitrail(where(age = gte(min_age)))]
#[vitrail(where(age = lt(max_age)))]
struct RangeUpdate;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = user,
    variables = Bounds
)]
#[vitrail(where(age = gte(min_age)))]
#[vitrail(where(age = lt(max_age)))]
struct RangeDelete;

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = post,
    variables = Bounds,
    where(author.age = gt(min_age))
)]
struct NestedQuery {
    id: i64,
    #[vitrail(include)]
    author: RangeQuery,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = post)]
struct AuthorData {
    author_id: i64,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = post,
    data = AuthorData,
    variables = Bounds,
    where(author.age = lte(max_age))
)]
struct RelationUpdate;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema,
    model = post,
    variables = Bounds,
    where(author.age = gte(min_age))
)]
struct RelationDelete;

fn bounds() -> Bounds {
    Bounds { min_age: 18, max_age: 65 }
}

fn main() {
    lt::check();
    lte::check();
    gt::check();
    gte::check();

    let variables = bounds().into_query_variables();
    let expected = Some(QueryFilter::And(vec![
        QueryFilter::gte("age", QueryFilterValue::variable("min_age")),
        QueryFilter::lt("age", QueryFilterValue::variable("max_age")),
    ]));
    assert_eq!(RangeQuery::selection().filter, None);
    assert_eq!(RangeQuery::selection_with_variables(&variables).filter, expected);
    assert_eq!(RangeUpdate::filter_with_variables(&variables), expected);
    assert_eq!(RangeDelete::filter_with_variables(&variables), expected);
    let nested = NestedQuery::selection_with_variables(&variables);
    assert_eq!(nested.relations[0].selection.filter, expected);
    assert_eq!(nested.filter, Some(QueryFilter::relation(
        "author", QueryFilter::gt("age", QueryFilterValue::variable("min_age")),
    )));
    assert_eq!(RelationUpdate::filter_with_variables(&variables), Some(QueryFilter::relation(
        "author", QueryFilter::lte("age", QueryFilterValue::variable("max_age")),
    )));
    assert_eq!(RelationDelete::filter_with_variables(&variables), Some(QueryFilter::relation(
        "author", QueryFilter::gte("age", QueryFilterValue::variable("min_age")),
    )));

    for sql in [
        ordered_filter_schema::query_with_variables::<RangeQuery>(bounds()).to_sql().unwrap(),
        ordered_filter_schema::update_many_with_variables::<RangeUpdate>(
            bounds(), AgeData { age: 21 },
        ).to_sql().unwrap(),
        ordered_filter_schema::delete_many_with_variables::<RangeDelete>(bounds()).to_sql().unwrap(),
        ordered_filter_schema::query_with_variables::<NestedQuery>(bounds()).to_sql().unwrap(),
    ] {
        assert!(sql.contains(" >= "), "{sql}");
        assert!(sql.contains(" < "), "{sql}");
        assert!(sql.contains(" AND "), "{sql}");
        assert!(!sql.contains("18") && !sql.contains("65"), "{sql}");
    }
    ordered_filter_schema::update_many_with_variables::<RelationUpdate>(
        bounds(), AuthorData { author_id: 1 },
    ).to_sql().unwrap();
    ordered_filter_schema::delete_many_with_variables::<RelationDelete>(bounds()).to_sql().unwrap();
}
