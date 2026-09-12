pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::schema;
extern crate self as vitrail_sqlite;

schema! {
    name my_schema

    model node {
        id       Int @id
        outgoing edge[]
        incoming edge[]
    }

    model edge {
        id        Int  @id
        source_id Int
        target_id Int
        source    node @relation(fields: [source_id], references: [id])
        target    node @relation(fields: [target_id], references: [id])
    }
}

fn main() {}
