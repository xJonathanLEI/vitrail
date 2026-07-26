use serde_json::json;
use vitrail_d1::{
    Bookmark, Error as VitrailError, SessionConstraint, VitrailClient, insert, query, schema,
};
use worker::{
    Context, Env, Error as WorkerError, Request, Response, Result as WorkerResult, event,
};

const BOOKMARK_HEADER: &str = "x-d1-bookmark";

schema! {
    name todo_schema

    model todo {
        id        Int     @id @default(autoincrement())
        title     String
        completed Boolean
    }
}

#[event(fetch)]
pub async fn fetch(request: Request, env: Env, _context: Context) -> WorkerResult<Response> {
    let prior_bookmark = request.headers().get(BOOKMARK_HEADER)?;
    let constraint = match prior_bookmark.as_deref() {
        Some(value) => {
            SessionConstraint::Bookmark(value.parse::<Bookmark>().map_err(worker_error)?)
        }
        None => SessionConstraint::FirstPrimary,
    };

    let client = VitrailClient::new(env.d1("DB")?);
    let session = client.with_session(constraint).map_err(worker_error)?;

    // Awaited operations through the same session observe one another sequentially.
    let inserted = session
        .insert(insert! {
            crate::todo_schema,
            todo {
                data: {
                    title: "Learn D1 sessions".to_owned(),
                    completed: false,
                },
                select: {
                    id: true,
                },
            }
        })
        .await
        .map_err(worker_error)?;

    let todo = session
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

    let latest_bookmark = session
        .latest_bookmark()
        .map_err(worker_error)?
        .ok_or_else(|| {
            WorkerError::RustError(
                "D1 session did not return a bookmark after the sequential workflow".to_owned(),
            )
        })?;

    let mut response = Response::from_json(&json!({
        "id": todo.id.to_string(),
        "title": todo.title,
        "completed": todo.completed,
        "continuedFromBookmark": prior_bookmark.is_some(),
        "bookmark": latest_bookmark.as_str(),
    }))?;

    response
        .headers_mut()
        .set(BOOKMARK_HEADER, latest_bookmark.as_str())?;

    Ok(response)
}

fn worker_error(error: VitrailError) -> WorkerError {
    WorkerError::RustError(error.to_string())
}
