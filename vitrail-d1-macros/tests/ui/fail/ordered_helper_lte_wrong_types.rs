pub use vitrail_d1_core::*;
pub use vitrail_d1_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_d1;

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
        user { select: { id: true }, where: { age: { lte: "wrong" } } }
    };
    let _ = update! {
        crate::helper_type_error_schema,
        user { data: { age: 21_i64 }, where: { age: { lte: "wrong" } } }
    };
    let _ = delete! {
        crate::helper_type_error_schema,
        user { where: { age: { lte: "wrong" } } }
    };
}
