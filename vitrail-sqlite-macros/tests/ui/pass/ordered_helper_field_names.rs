pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_sqlite;

schema! {
    name helper_field_names_schema

    model user {
        id    Int @id
        lt    Int?
        lte   Int?
        gt    Int?
        gte   Int?
        eq    Int?
        not   Int?
        posts post[]
    }

    model post {
        id        Int @id
        author_id Int
        author    user @relation(fields: [author_id], references: [id])
    }
}

macro_rules! statements {
    ($($filters:tt)+) => {
        [
            query! {
                crate::helper_field_names_schema,
                post { select: { id: true }, where: { author: { $($filters)+ } } }
            }.to_sql().unwrap(),
            update! {
                crate::helper_field_names_schema,
                post { data: { author_id: 1_i64 }, where: { author: { $($filters)+ } } }
            }.to_sql().unwrap(),
            delete! {
                crate::helper_field_names_schema,
                post { where: { author: { $($filters)+ } } }
            }.to_sql().unwrap(),
        ]
    };
}

macro_rules! check_field {
    ($field:ident) => {{
        let min = 18_i64;
        let max = 65_i64;
        for sql in statements!($field: { gte: min, lt: max }) {
            assert_eq!(sql.matches("EXISTS").count(), 1, "{sql}");
            assert!(sql.contains(concat!("\"", stringify!($field), "\"")), "{sql}");
            assert!(sql.contains(" >= ") && sql.contains(" < "), "{sql}");
            assert!(!sql.contains("18") && !sql.contains("65"), "{sql}");
        }
        for sql in statements!($field: null) {
            assert!(sql.contains(" IS NULL"), "{sql}");
        }
    }};
}

fn main() {
    check_field!(lt);
    check_field!(lte);
    check_field!(gt);
    check_field!(gte);
    check_field!(eq);
    check_field!(not);
}
