mod support;

use support::in_memory_client;
use vitrail_sqlite::{delete, insert, query, schema, sqlx, update};

schema! {
    name my_schema

    model user {
        id         Int      @id @default(autoincrement())
        email      String   @unique
        name       String
        created_at DateTime @default(now())
        posts      post[]
    }

    model post {
        id         Int      @id @default(autoincrement())
        title      String
        body       String?
        published  Boolean
        author_id  Int
        created_at DateTime @default(now())
        author     user     @relation(fields: [author_id], references: [id])
    }
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let client = in_memory_client::<my_schema::Schema>().await?;

    let user = client
        .insert(insert! {
            crate::my_schema,
            user {
                data: {
                    email: "alice@example.com".to_owned(),
                    name: "Alice".to_owned(),
                },
            }
        })
        .await?;

    let hello_post = client
        .insert(insert! {
            crate::my_schema,
            post {
                data: {
                    title: "Hello Vitrail".to_owned(),
                    body: Some("Draft body".to_owned()),
                    published: false,
                    author_id: user.id,
                },
            }
        })
        .await?;

    let draft_post = client
        .insert(insert! {
            crate::my_schema,
            post {
                data: {
                    title: "Untitled draft".to_owned(),
                    body: None,
                    published: false,
                    author_id: user.id,
                },
            }
        })
        .await?;

    let updated_posts = client
        .update_many(update! {
            crate::my_schema,
            post {
                data: {
                    published: true,
                },
                where: {
                    body: {
                        not: null
                    },
                },
            }
        })
        .await?;

    let deleted_posts = client
        .delete_many(delete! {
            crate::my_schema,
            post {
                where: {
                    title: {
                        not: "Hello Vitrail"
                    },
                },
            }
        })
        .await?;

    let users = client
        .find_many(query! {
            crate::my_schema,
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
                        order_by: [
                            { title: desc },
                        ],
                        skip: 0,
                        limit: 1,
                    },
                },
                where: {
                    email: {
                        eq: "alice@example.com"
                    },
                },
                order_by: [
                    { created_at: desc },
                ],
            }
        })
        .await?;

    let posts = client
        .find_many(query! {
            crate::my_schema,
            post {
                select: {
                    id: true,
                    title: true,
                    published: true,
                },
                where: {
                    id: {
                        in: vec![hello_post.id, draft_post.id]
                    },
                },
                order_by: [
                    { title: desc },
                ],
                skip: 0,
                limit: 1,
            }
        })
        .await?;

    println!("inserted user {} ({})", user.email, user.id);
    println!("updated {updated_posts} posts");
    println!("deleted {deleted_posts} posts");
    println!("fetched {} users", users.len());

    if let Some(user) = users.first() {
        println!("first user: {} ({}, id {})", user.name, user.email, user.id);

        if let Some(post) = user.posts.first() {
            println!(
                "latest paginated user post: {} (id {}, published: {})",
                post.title, post.id, post.published
            );
        }
    }

    println!(
        "fetched {} paginated posts with an in(...) filter",
        posts.len()
    );

    if let Some(post) = posts.first() {
        println!(
            "first paginated ordered post: {} (id {}, published: {})",
            post.title, post.id, post.published
        );
    }

    client.close().await;

    Ok(())
}
