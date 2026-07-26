use vitrail_sqlite::{SqliteSchema, schema};

schema! {
    name my_schema

    model post {
        id      Int           @id @default(autoincrement())
        title   String
        locales post_locale[]
    }

    model post_locale {
        id      Int    @id @default(autoincrement())
        post_id Int    @index
        locale  String
        title   String
        post    post   @relation(fields: [post_id], references: [id])

        // Each post can have at most one row for a given locale.
        @@unique([post_id, locale])
        // You can also declare regular, non-unique indexes.
        @@index([title, locale])
    }
}

fn main() {
    let sql = SqliteSchema::from_schema_access::<my_schema::Schema>()
        .migrate_from(&SqliteSchema::empty())
        .to_sql();

    println!("Generated migration SQL:");
    println!("{sql}");
}
