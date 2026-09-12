pub use vitrail_d1_core::*;
pub use vitrail_d1_macros::schema;
extern crate self as vitrail_d1;

schema! {
    name multiple_forward_relations_schema

    model node {
        id Int @id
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
