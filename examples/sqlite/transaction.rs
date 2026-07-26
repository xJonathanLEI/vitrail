mod support;

use support::in_memory_client;
use vitrail_sqlite::{
    TransactionMode, TransactionOptions, VitrailTransaction, insert, query, schema, sqlx,
};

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

async fn create_user(
    transaction: &VitrailTransaction,
    email: &str,
    name: &str,
) -> Result<i64, sqlx::Error> {
    let user = transaction
        .insert(insert! {
            crate::my_schema,
            user {
                data: {
                    email: email.to_owned(),
                    name: name.to_owned(),
                },
            }
        })
        .await?;

    Ok(user.id)
}

async fn create_draft_post(
    transaction: &VitrailTransaction,
    author_id: i64,
    title: &str,
) -> Result<(), sqlx::Error> {
    transaction
        .insert(insert! {
            crate::my_schema,
            post {
                data: {
                    title: title.to_owned(),
                    body: Some("Created inside an explicit transaction".to_owned()),
                    published: false,
                    author_id: author_id,
                },
            }
        })
        .await?;

    Ok(())
}

async fn create_user_with_welcome_post(
    transaction: &VitrailTransaction,
    email: &str,
    name: &str,
) -> Result<i64, sqlx::Error> {
    let user_id = create_user(transaction, email, name).await?;
    create_draft_post(transaction, user_id, "Welcome to Vitrail").await?;
    Ok(user_id)
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let client = in_memory_client::<my_schema::Schema>().await?;

    let transaction = client
        .begin_with_options(TransactionOptions::with_mode(TransactionMode::Immediate))
        .await?;

    let user_id = create_user_with_welcome_post(&transaction, "alice@example.com", "Alice").await?;

    let user = transaction
        .find_first(query! {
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
                    },
                },
                where: {
                    id: {
                        eq: user_id
                    },
                },
            }
        })
        .await?;

    println!(
        "created user {} with {} post(s) inside the immediate transaction",
        user.email,
        user.posts.len()
    );

    if let Some(post) = user.posts.first() {
        println!(
            "transaction can read post {} ({}, published: {}) before commit",
            post.title, post.id, post.published
        );
    }

    transaction.commit().await?;

    let persisted = client
        .find_first(query! {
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
                    },
                },
                where: {
                    id: {
                        eq: user_id
                    },
                },
            }
        })
        .await?;

    println!(
        "after commit, user {} ({}, id {}) still has {} post(s)",
        persisted.name,
        persisted.email,
        persisted.id,
        persisted.posts.len()
    );

    client.close().await;

    Ok(())
}
