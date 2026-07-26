mod support;

use support::in_memory_client;
use vitrail_sqlite::{
    DeleteMany, InsertInput, InsertResult, QueryResult, QueryVariables, UpdateData, UpdateMany,
    schema, sqlx,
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

#[derive(QueryResult)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = post,
    order_by(title = desc),
    skip = 0,
    limit = 1
)]
struct PostSummary {
    id: i64,
    title: String,
    published: bool,
}

#[derive(InsertInput)]
#[vitrail(schema = crate::my_schema::Schema, model = user)]
struct NewUser {
    email: String,
    name: String,
}

#[derive(InsertResult)]
#[vitrail(schema = crate::my_schema::Schema, model = user, input = NewUser)]
struct InsertedUser {
    id: i64,
    email: String,
}

#[derive(InsertInput)]
#[vitrail(schema = crate::my_schema::Schema, model = post)]
struct NewPost {
    title: String,
    body: Option<String>,
    published: bool,
    author_id: i64,
}

#[derive(InsertResult)]
#[vitrail(schema = crate::my_schema::Schema, model = post, input = NewPost)]
struct InsertedPost {
    id: i64,
}

#[derive(QueryVariables)]
struct UserByEmailVariables {
    user_email: String,
}

#[derive(QueryVariables)]
struct PostByExcludedTitleVariables {
    excluded_title: String,
}

#[derive(QueryVariables)]
struct PostByIdsVariables {
    post_ids: Vec<i64>,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::my_schema::Schema, model = post)]
struct PublishPostsData {
    published: bool,
}

#[derive(UpdateMany)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = post,
    data = PublishPostsData,
    where(body = not(null))
)]
struct PublishPostsWithNonNullBody;

#[derive(DeleteMany)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = post,
    variables = PostByExcludedTitleVariables,
    where(title = not(excluded_title))
)]
struct DeletePostsByExcludedTitle;

#[derive(QueryResult)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = user,
    variables = UserByEmailVariables,
    where(email = eq(user_email)),
    order_by(created_at = desc)
)]
struct UserWithPosts {
    id: i64,
    email: String,
    name: String,
    #[vitrail(include)]
    posts: Vec<PostSummary>,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = post,
    variables = PostByIdsVariables,
    where(id = in(post_ids)),
    order_by(title = desc),
    skip = 0,
    limit = 1
)]
struct PostByIds {
    id: i64,
    title: String,
    published: bool,
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let client = in_memory_client::<my_schema::Schema>().await?;

    let user = client
        .insert(my_schema::insert::<InsertedUser>(NewUser {
            email: "alice@example.com".to_owned(),
            name: "Alice".to_owned(),
        }))
        .await?;

    let hello_post = client
        .insert(my_schema::insert::<InsertedPost>(NewPost {
            title: "Hello Vitrail".to_owned(),
            body: Some("Draft body".to_owned()),
            published: false,
            author_id: user.id,
        }))
        .await?;

    let draft_post = client
        .insert(my_schema::insert::<InsertedPost>(NewPost {
            title: "Untitled draft".to_owned(),
            body: None,
            published: false,
            author_id: user.id,
        }))
        .await?;

    let updated_posts = client
        .update_many(my_schema::update_many::<PublishPostsWithNonNullBody>(
            PublishPostsData { published: true },
        ))
        .await?;

    let deleted_posts = client
        .delete_many(my_schema::delete_many_with_variables::<
            DeletePostsByExcludedTitle,
        >(PostByExcludedTitleVariables {
            excluded_title: "Hello Vitrail".to_owned(),
        }))
        .await?;

    let users = client
        .find_many(my_schema::query_with_variables::<UserWithPosts>(
            UserByEmailVariables {
                user_email: "alice@example.com".to_owned(),
            },
        ))
        .await?;

    let posts = client
        .find_many(my_schema::query_with_variables::<PostByIds>(
            PostByIdsVariables {
                post_ids: vec![hello_post.id, draft_post.id],
            },
        ))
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
