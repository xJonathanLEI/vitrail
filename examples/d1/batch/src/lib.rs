use serde_json::json;
use vitrail_d1::{Error as VitrailError, VitrailClient, delete, insert, query, schema, update};
use worker::{
    Context, Env, Error as WorkerError, Request, Response, Result as WorkerResult, event,
};

const TODO_TITLE: &str = "Learn atomic D1 batches";

schema! {
    name todo_schema

    model todo {
        id        Int     @id @default(autoincrement())
        title     String
        completed Boolean
    }
}

#[event(fetch)]
pub async fn fetch(_request: Request, env: Env, _context: Context) -> WorkerResult<Response> {
    let client = VitrailClient::new(env.d1("DB")?);

    // D1 executes this fixed queue atomically and in order; it is not an
    // interactive transaction.
    let (inserted, updated_count, todo, deleted_count) = client
        .batch(|batch| {
            (
                batch.insert(insert! {
                    crate::todo_schema,
                    todo {
                        data: {
                            title: TODO_TITLE.to_owned(),
                            completed: false,
                        },
                        select: {
                            id: true,
                        },
                    }
                }),
                batch.update_many(update! {
                    crate::todo_schema,
                    todo {
                        data: {
                            completed: true,
                        },
                        where: {
                            title: {
                                eq: TODO_TITLE.to_owned(),
                            },
                        },
                    }
                }),
                batch.find_first(query! {
                    crate::todo_schema,
                    todo {
                        select: {
                            id: true,
                            title: true,
                            completed: true,
                        },
                        where: {
                            title: {
                                eq: TODO_TITLE.to_owned(),
                            },
                        },
                        order_by: [
                            { id: desc },
                        ],
                    }
                }),
                batch.delete_many(delete! {
                    crate::todo_schema,
                    todo {
                        where: {
                            title: {
                                eq: TODO_TITLE.to_owned(),
                            },
                        },
                    }
                }),
            )
        })
        .await
        .map_err(worker_error)?;

    Response::from_json(&json!({
        "insertedId": inserted.id.to_string(),
        "readId": todo.id.to_string(),
        "title": todo.title,
        "completed": todo.completed,
        "updatedCount": updated_count,
        "deletedCount": deleted_count,
    }))
}

fn worker_error(error: VitrailError) -> WorkerError {
    WorkerError::RustError(error.to_string())
}
