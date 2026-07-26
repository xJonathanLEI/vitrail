use serde_json::json;
use vitrail_d1::{
    Error as VitrailError, InsertInput, InsertResult, QueryResult, QueryVariables, VitrailClient,
    schema,
};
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

#[derive(InsertInput)]
#[vitrail(schema = crate::todo_schema::Schema, model = todo)]
struct NewTodo {
    title: String,
    completed: bool,
}

#[derive(InsertResult)]
#[vitrail(schema = crate::todo_schema::Schema, model = todo, input = NewTodo)]
struct InsertedTodo {
    id: i64,
}

#[derive(QueryVariables)]
struct TodoIdVariables {
    todo_id: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::todo_schema::Schema,
    model = todo,
    variables = TodoIdVariables,
    where(id = eq(todo_id))
)]
struct TodoById {
    id: i64,
    title: String,
    completed: bool,
}

#[event(fetch)]
pub async fn fetch(_request: Request, env: Env, _context: Context) -> WorkerResult<Response> {
    let client = VitrailClient::new(env.d1("DB")?);

    let inserted = client
        .insert(todo_schema::insert::<InsertedTodo>(NewTodo {
            title: "Learn Vitrail".to_owned(),
            completed: false,
        }))
        .await
        .map_err(worker_error)?;

    let todo = client
        .find_first(todo_schema::query_with_variables::<TodoById>(
            TodoIdVariables {
                todo_id: inserted.id,
            },
        ))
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
