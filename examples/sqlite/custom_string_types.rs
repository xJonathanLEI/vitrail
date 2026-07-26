#![allow(clippy::crate_in_macro_def)]

mod support;

use support::in_memory_client;
use vitrail_sqlite::{QueryResult, QueryVariables, StringValueType, insert, query, schema, sqlx};

#[derive(Clone, Debug, Eq, PartialEq)]
struct PostalCode(String);

impl PostalCode {
    fn parse(value: impl Into<String>) -> Result<Self, PostalCodeError> {
        let value = value.into();
        let is_valid = value.len() == 5 && value.chars().all(|ch| ch.is_ascii_digit());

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
    fn from_db_string(value: String) -> Result<Self, sqlx::Error> {
        Self::parse(value).map_err(|error| sqlx::Error::Decode(Box::new(error)))
    }

    fn into_db_string(self) -> String {
        self.0
    }
}

schema! {
    name my_schema

    model country {
        id        Int       @id @default(autoincrement())
        name      String
        addresses address[]
    }

    model address {
        id          Int        @id @default(autoincrement())
        postal_code String     @rust_ty(crate::PostalCode)
        country_id  Int
        country     country    @relation(fields: [country_id], references: [id])
    }
}

#[derive(QueryVariables)]
struct AddressByPostalCodeVariables {
    postal_code: PostalCode,
}

#[derive(QueryResult)]
#[vitrail(
    schema = crate::my_schema::Schema,
    model = address,
    variables = AddressByPostalCodeVariables,
    where(postal_code = eq(postal_code))
)]
struct AddressSummary {
    id: i64,
    postal_code: PostalCode,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = in_memory_client::<my_schema::Schema>().await?;

    let country = client
        .insert(insert! {
            crate::my_schema,
            country {
                data: {
                    name: "France".to_owned(),
                },
                select: {
                    id: true,
                },
            }
        })
        .await?;

    let inserted = client
        .insert(insert! {
            crate::my_schema,
            address {
                data: {
                    postal_code: PostalCode::parse("75001")?,
                    country_id: country.id,
                },
                select: {
                    id: true,
                    postal_code: true,
                },
            }
        })
        .await?;

    let matches = client
        .find_many(my_schema::query_with_variables::<AddressSummary>(
            AddressByPostalCodeVariables {
                postal_code: PostalCode::parse("75001")?,
            },
        ))
        .await?;

    let countries = client
        .find_many(query! {
            crate::my_schema,
            country {
                select: {
                    name: true,
                },
                include: {
                    addresses: {
                        select: {
                            id: true,
                            postal_code: true,
                        },
                    },
                },
            }
        })
        .await?;

    println!(
        "inserted address {} with postal code {}",
        inserted.id,
        inserted.postal_code.as_str()
    );

    if let Some(address) = matches.first() {
        println!(
            "matched address {} with postal code {}",
            address.id,
            address.postal_code.as_str()
        );
    }

    if let Some(country) = countries.first() {
        println!(
            "loaded {} with {} address(es)",
            country.name,
            country.addresses.len()
        );

        if let Some(address) = country.addresses.first() {
            println!(
                "included address {} with postal code {}",
                address.id,
                address.postal_code.as_str()
            );
        }
    }

    client.close().await;

    Ok(())
}
