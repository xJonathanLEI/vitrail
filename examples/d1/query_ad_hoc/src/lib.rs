use serde_json::json;
use vitrail_d1::{Error as VitrailError, VitrailClient, insert, query, schema};
use worker::{
    Context, Env, Error as WorkerError, Request, Response, Result as WorkerResult, event,
};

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

    let inserted = client
        .insert(insert! {
            crate::todo_schema,
            todo {
                data: {
                    title: "Learn Vitrail".to_owned(),
                    completed: false,
                },
                select: {
                    id: true,
                },
            }
        })
        .await
        .map_err(worker_error)?;

    let todo = client
        .find_first(query! {
            crate::todo_schema,
            todo {
                select: {
                    id: true,
                    title: true,
                    completed: true,
                },
                where: {
                    id: {
                        eq: inserted.id,
                    },
                },
            }
        })
        .await
        .map_err(worker_error)?;

    Response::from_json(&json!({
        "id": todo.id.to_string(),
        "title": todo.title,
        "completed": todo.completed,
    }))
}

fn worker_error(error: VitrailError) -> WorkerError {
    WorkerError::RustError(error.to_string())
}
