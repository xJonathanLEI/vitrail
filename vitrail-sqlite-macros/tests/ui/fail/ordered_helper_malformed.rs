pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_sqlite;

schema! {
    name helper_syntax_error_schema
    model user {
        id  Int @id
        age Int
    }
}

fn main() {
    let _ = query! {
        crate::helper_syntax_error_schema,
        user { select: { id: true }, where: { age: {} } }
    };
    let _ = update! {
        crate::helper_syntax_error_schema,
        user { data: { age: 21_i64 }, where: { age: { gte: 18_i64, lt: } } }
    };
    let _ = delete! {
        crate::helper_syntax_error_schema,
        user { where: { age: { gte: 18_i64,, lt: 65_i64 } } }
    };
    let _ = query! {
        crate::helper_syntax_error_schema,
        user { select: { id: true }, where: { age: 18_i64 } }
    };
    let _ = update! {
        crate::helper_syntax_error_schema,
        user { data: { age: 21_i64 }, where: { age: { gte: 18_i64, between: [18_i64, 65] } } }
    };
    let _ = delete! {
        crate::helper_syntax_error_schema,
        user { where: { age: { lt: 65_i64, contains: 10_i64 + 8 } } }
    };
}
