pub use vitrail_pg_core::*;
pub use vitrail_pg_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_pg;

schema! {
    name helper_type_error_schema
    model user {
        id  Int @id
        age Int
    }
}

fn main() {
    let _ = query! {
        crate::helper_type_error_schema,
        user { select: { id: true }, where: { age: { gte: "wrong" } } }
    };
    let _ = update! {
        crate::helper_type_error_schema,
        user { data: { age: 21_i64 }, where: { age: { gte: "wrong" } } }
    };
    let _ = delete! {
        crate::helper_type_error_schema,
        user { where: { age: { gte: "wrong" } } }
    };
}
