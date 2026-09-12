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
struct Bounds {
    min_age: i64,
    max_age: String,
    ages: Vec<i64>,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = post)]
struct AuthorData {
    author_id: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = post, variables = Bounds,
    where(author.age = gte(min_age)),
    where(author.age = lt(max_age))
)]
struct RelationQuery {
    id: i64,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = post,
    data = AuthorData, variables = Bounds, where(author.age = lte(max_age))
)]
struct RelationUpdate;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = post, variables = Bounds,
    where(author.age = gt(max_age))
)]
struct RelationDelete;

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds,
    where(age = gte(ages))
)]
struct ListOperand {
    id: i64,
}

fn main() {}
