pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_sqlite;

// Ordered operands keep custom mappings without imposing Rust ordering traits.
#[derive(Clone)]
struct Label(String);

impl StringValueType for Label {
    fn from_db_string(value: String) -> Result<Self, sqlx::Error> {
        Ok(Self(value))
    }

    fn into_db_string(self) -> String {
        self.0
    }
}

schema! {
    name helper_types_schema

    model user {
        id    Int      @id
        age   Int?
        name  String?
        label String   @rust_ty(crate::Label)
        date  DateTime
    }
}

macro_rules! check {
    ($operator:ident) => {{
        let date = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
            .unwrap().with_timezone(&chrono::Utc);
        let owned = "Alice".to_owned();
        let label = Label("lower".to_owned());
        query! {
            crate::helper_types_schema,
            user {
                select: { id: true },
                where: {
                    age: { $operator: Some(18_i64), not: 17_i64 },
                    name: { $operator: owned, not: null },
                    label: { $operator: label },
                    date: { $operator: date },
                },
            }
        }.to_sql().unwrap();
        let owned = "Alice".to_owned();
        let label = Label("lower".to_owned());
        update! {
            crate::helper_types_schema,
            user {
                data: { age: Some(21_i64) },
                where: {
                    age: { $operator: 18_i64, not: Some(17_i64) },
                    name: { $operator: Some(owned), not: null },
                    label: { $operator: label },
                    date: { $operator: date },
                },
            }
        }.to_sql().unwrap();
        let owned = "Alice".to_owned();
        let label = Label("lower".to_owned());
        delete! {
            crate::helper_types_schema,
            user {
                where: {
                    age: { $operator: Some(18_i64) },
                    name: { $operator: owned, in: ["Alice", "Bob"] },
                    label: { $operator: label },
                    date: { $operator: date },
                },
            }
        }.to_sql().unwrap();
    }};
}

fn main() {
    check!(lt);
    check!(lte);
    check!(gt);
    check!(gte);
}
