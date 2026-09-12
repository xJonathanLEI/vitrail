pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{QueryResult, QueryVariables, schema};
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
struct Bounds {
    min_age: i64,
    max_age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds,
    where(age = between(min_age))
)]
struct UnsupportedRoot {
    id: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds)]
struct UnsupportedField {
    #[vitrail(where(between = min_age))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds,
    where(age = lt(min_age, max_age))
)]
struct MultipleVariables {
    id: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds)]
struct ExpressionOperand {
    #[vitrail(where(gte = min_age + 1))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds)]
struct User {
    id: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = post, variables = Bounds)]
struct RelationField {
    #[vitrail(include, where(gte = min_age))]
    author: User,
}

fn main() {}
