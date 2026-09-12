pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{DeleteMany, QueryResult, UpdateData, UpdateMany, schema};
extern crate self as vitrail_sqlite;

schema! {
    name ordered_filter_schema
    model user {
        id  Int @id
        age Int
    }
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct AgeData {
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, where(age = lt(bound)))]
struct RootQuery {
    id: i64,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::ordered_filter_schema::Schema, model = user,
    data = AgeData, where(age = lte(bound))
)]
struct Update;

#[derive(DeleteMany)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user, where(age = gt(bound)))]
struct Delete;

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct FieldLt {
    #[vitrail(where(lt = bound))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct FieldLte {
    #[vitrail(where(lte = bound))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct FieldGt {
    #[vitrail(where(gt = bound))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct FieldGte {
    #[vitrail(where(gte = bound))]
    age: i64,
}

#[derive(QueryResult)]
#[vitrail(schema = crate::ordered_filter_schema::Schema, model = user)]
struct FieldIn {
    #[vitrail(where(in = bounds))]
    age: i64,
}

fn main() {}
