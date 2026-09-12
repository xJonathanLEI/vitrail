pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, QueryVariables, UpdateData, UpdateMany, schema,
};
extern crate self as vitrail_sqlite;

schema! {
    name ordered_filter_schema
    model user {
        id  Int @id
        age Int
    }
}

#[derive(QueryVariables)]
struct Bounds {
    min_age: i64,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct AgeData {
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds,
    where(age = lt(max_age))
)]
struct RootQuery {
    id: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds)]
struct FieldQuery {
    #[vitrail(where(lte = max_age))]
    age: i64,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user,
    data = AgeData, variables = Bounds, where(age = gt(max_age))
)]
struct Update;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user, variables = Bounds,
    where(age = gte(max_age))
)]
struct Delete;

fn main() {}
