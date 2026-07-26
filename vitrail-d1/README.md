<p align="center">
  <h1 align="center">vitrail-d1</h1>
</p>

<p align="center">
  <a href="https://crates.io/crates/vitrail-d1"><img alt="vitrail-d1 crate" src="https://img.shields.io/crates/v/vitrail-d1.svg"></a>
</p>

<p align="center">
  <strong>The Cloudflare D1 backend for Vitrail on Rust Workers, a next-generation ORM for Rust inspired by <a href="https://github.com/prisma/prisma">Prisma</a> and <a href="https://github.com/drizzle-team/drizzle-orm">Drizzle</a>.</strong>
</p>

`vitrail-d1` provides Vitrail's Cloudflare D1 backend for Rust Workers: a schema-first ORM focused on generating efficient D1 queries while keeping the API explicit, ergonomic, and **type-safe end to end**.

> [!NOTE]
>
> `vitrail-d1` is under active development. Use it with appropriate care while its APIs evolve.

## Database support

This crate provides Vitrail's Cloudflare D1 backend for Rust Workers. Other supported backends are:

- PostgreSQL: [`vitrail-pg`](https://crates.io/crates/vitrail-pg)
- SQLite: [`vitrail-sqlite`](https://crates.io/crates/vitrail-sqlite)

## Core features

- Prisma-like syntax for running compile-time validated Cloudflare D1 queries and getting type-safe data
- Typed atomic batches backed by D1 `batch()` ([batch example](../examples/d1/batch/src/lib.rs))
- Session and bookmark workflows for sequentially consistent operations ([session example](../examples/d1/session/src/lib.rs))
- Local, schema-aware generation of Wrangler-compatible nested migration scripts ([migration CLI example](../examples/d1/migration_cli.rs)); Wrangler applies migrations and tracks their history
- [Custom Rust type mapping](../examples/d1/custom_string_types/src/lib.rs) with arbitrary mapping logic via trait implementation

## The API

This section only serves as a brief demonstration of the core API. For full runnable examples, see the [Cloudflare D1 examples](../examples/d1).

> [!TIP]
>
> The macros shown below (`query!`, `insert!`, `update!`, `delete!`) are only thin wrappers that define the relevant types and apply derive macros.
>
> It's always possible to manually define the relevant model types first and use the derived methods. See the [model-first example](../examples/d1/query_model_first/src/lib.rs).

### Schema DSL

Define your schema with a DSL that feels familiar if you have used Prisma. Schema validation happens at compile time:

```rust
schema! {
  name app_schema

  model user {
    id         Int      @id @default(autoincrement())
    email      String   @unique
    name       String   @index
    created_at DateTime @default(now())
    posts      post[]
  }

  model post {
    id         Int      @id @default(autoincrement())
    title      String
    published  Boolean  @default(false)
    author_id  Int
    author     user     @relation(fields: [author_id], references: [id])
    comments   comment[]

    @@index([author_id, published])
  }

  model comment {
    id      Int    @id @default(autoincrement())
    body    String
    post_id Int
    post    post   @relation(fields: [post_id], references: [id])
  }
}
```

### Nested queries

Selections, includes, filters, ordering, and pagination follow the relation graph directly:

```rust
query! {
  crate::app_schema,
  user {
    select: {
      id: true,
      email: true,
      name: true,
    },
    include: {
      posts: {
        select: {
          id: true,
          title: true,
          published: true,
        },
        include: {
          comments: {
            select: {
              body: true,
            },
            order_by: [
              { body: desc },
            ],
            limit: 3,
          },
        },
        where: {
          published: {
            eq: true,
          },
        },
        order_by: [
          { title: desc },
        ],
        skip: 5,
        limit: 10,
      },
    },
    order_by: [
      { created_at: desc },
    ],
    limit: 20,
  }
}
```

Again, query validation happens at compile time. The statement returns typed data:

```rust
let users = client.find_many(query! { ... }).await.unwrap();

// Everything in the entity fetched is typed
let latest_post_title: &str = &users[0].posts[0].title;
println!("Latest post on this page: {latest_post_title}");
```

### Writes

Reads and writes share the same vocabulary, so inserts, updates, and deletes feel consistent with queries:

```rust
insert! {
  crate::app_schema,
  post {
    data: {
      title: "Hello Vitrail".to_owned(),
      published: false,
      author_id: author.id,
    },
  }
}
```

```rust
update! {
  crate::app_schema,
  post {
    data: {
      published: true,
    },
    where: {
      author: {
        email: {
          eq: "alice@example.com".to_owned(),
        },
      },
    },
  }
}
```

```rust
delete! {
  crate::app_schema,
  comment {
    where: {
      post: {
        author: {
          email: {
            eq: "alice@example.com".to_owned(),
          },
        },
      },
    },
  }
}
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](../LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](../LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.
