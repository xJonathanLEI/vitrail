#![allow(clippy::crate_in_macro_def)]

use serde_json::json;
use vitrail_d1::{
    Error as VitrailError, InsertInput, InsertResult, QueryResult, QueryVariables, StringValueType,
    VitrailClient, decode_error, schema,
};
use worker::{
    Context, Env, Error as WorkerError, Request, Response, Result as WorkerResult, event,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct PostalCode(String);

impl PostalCode {
    fn parse(value: impl Into<String>) -> Result<Self, PostalCodeError> {
        let value = value.into();
        let is_valid =
            value.len() == 5 && value.chars().all(|character| character.is_ascii_digit());

        if is_valid {
            Ok(Self(value))
        } else {
            Err(PostalCodeError(value))
        }
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug)]
struct PostalCodeError(String);

impl std::fmt::Display for PostalCodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid postal code `{}`", self.0)
    }
}

impl std::error::Error for PostalCodeError {}

impl StringValueType for PostalCode {
    fn from_db_string(value: String) -> Result<Self, VitrailError> {
        Self::parse(value).map_err(decode_error)
    }

    fn into_db_string(self) -> String {
        self.0
    }
}

schema! {
    name address_schema

    model address {
        id          Int    @id @default(autoincrement())
        postal_code String @rust_ty(crate::PostalCode)
    }
}

#[derive(InsertInput)]
#[vitrail(schema = crate::address_schema::Schema, model = address)]
struct NewAddress {
    postal_code: PostalCode,
}

#[derive(InsertResult)]
#[vitrail(
    schema = crate::address_schema::Schema,
    model = address,
    input = NewAddress
)]
struct InsertedAddress {
    id: i64,
}

#[derive(QueryVariables)]
struct AddressIdVariables {
    address_id: i64,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::address_schema::Schema,
    model = address,
    variables = AddressIdVariables,
    where(id = eq(address_id))
)]
struct AddressById {
    id: i64,
    postal_code: PostalCode,
}

#[event(fetch)]
pub async fn fetch(_request: Request, env: Env, _context: Context) -> WorkerResult<Response> {
    let client = VitrailClient::new(env.d1("DB")?);
    let postal_code = PostalCode::parse("75001").map_err(postal_code_error)?;

    let inserted = client
        .insert(address_schema::insert::<InsertedAddress>(NewAddress {
            postal_code,
        }))
        .await
        .map_err(worker_error)?;

    let address = client
        .find_first(address_schema::query_with_variables::<AddressById>(
            AddressIdVariables {
                address_id: inserted.id,
            },
        ))
        .await
        .map_err(worker_error)?;

    Response::from_json(&json!({
        "id": address.id.to_string(),
        "postalCode": address.postal_code.as_str(),
    }))
}

fn worker_error(error: VitrailError) -> WorkerError {
    WorkerError::RustError(error.to_string())
}

fn postal_code_error(error: PostalCodeError) -> WorkerError {
    WorkerError::RustError(error.to_string())
}
