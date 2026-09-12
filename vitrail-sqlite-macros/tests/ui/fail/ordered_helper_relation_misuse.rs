pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_sqlite;

schema! {
    name helper_relation_error_schema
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
    let bound = 18_i64;
    let _ = query! {
        crate::helper_relation_error_schema,
        post { select: { id: true }, where: { author: { lt: bound } } }
    };
    let _ = update! {
        crate::helper_relation_error_schema,
        post { data: { author_id: 1_i64 }, where: { author: { lte: bound } } }
    };
    let _ = delete! {
        crate::helper_relation_error_schema,
        post { where: { author: { gt: bound } } }
    };
    let _ = query! {
        crate::helper_relation_error_schema,
        user { select: { id: true }, where: { posts: { gte: bound, lt: 65_i64 } } }
    };
}
