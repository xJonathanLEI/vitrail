pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_sqlite;

schema! {
    name helper_range_error_schema
    model user {
        id    Int @id
        age   Int
        posts post[]
    }
    model post {
        id        Int @id
        author_id Int
        author    user @relation(fields: [author_id], references: [id])
    }
}

fn main() {
    let min_age = 18_i64;
    let wrong = "65";
    let _ = query! {
        crate::helper_range_error_schema,
        user { select: { id: true }, where: { age: { gte: min_age, lt: wrong } } }
    };
    let _ = update! {
        crate::helper_range_error_schema,
        user { data: { age: 21_i64 }, where: { age: { gte: min_age, lt: wrong } } }
    };
    let _ = delete! {
        crate::helper_range_error_schema,
        user { where: { age: { gte: min_age, lt: wrong } } }
    };

    // Relation traversal must validate the second bound against the target.
    let _ = query! {
        crate::helper_range_error_schema,
        post {
            select: { id: true },
            where: { author: { age: { gt: min_age, lte: vec![65_i64] } } },
        }
    };
    let _ = update! {
        crate::helper_range_error_schema,
        post {
            data: { author_id: 1_i64 },
            where: { author: { age: { gt: min_age, lte: vec![65_i64] } } },
        }
    };
    let _ = delete! {
        crate::helper_range_error_schema,
        post { where: { author: { age: { gt: min_age, lte: vec![65_i64] } } } }
    };
}
