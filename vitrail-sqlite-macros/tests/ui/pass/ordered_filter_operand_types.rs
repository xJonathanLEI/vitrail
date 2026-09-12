pub use vitrail_sqlite_core::*;
pub use vitrail_sqlite_macros::{
    DeleteMany, QueryResult, QueryVariables, UpdateData, UpdateMany, schema,
};
extern crate self as vitrail_sqlite;

// Deliberately has neither Ord nor PartialOrd.
#[derive(Clone)]
struct Label(String);

impl StringValueType for Label {
    fn from_db_string(value: String) -> Result<Self, sqlx::Error> {
        Ok(Self(value))
    }

    fn into_db_string(self) -> String {
        self.0
    }
}

schema! {
    name ordered_types_schema

    model user {
        id    Int     @id
        age   Int?
        name  String?
        label String  @rust_ty(crate::Label)
    }
}

#[derive(QueryVariables)]
struct Operands {
    age: i64,
    optional_age: Option<i64>,
    name: String,
    optional_name: Option<String>,
    label: Label,
}

#[derive(UpdateData)]
#[vitrail(schema = crate::ordered_types_schema::Schema, model = user)]
struct AgeData {
    age: Option<i64>,
}

macro_rules! models {
    ($operator:ident) => {
        mod $operator {
            use super::*;

            #[derive(QueryResult)]
            #[vitrail(
                schema = crate::ordered_types_schema::Schema,
                model = user,
                variables = Operands,
                where(age = $operator(age)),
                where(age = $operator(optional_age)),
                where(name = $operator(name)),
                where(name = $operator(optional_name)),
                where(label = $operator(label))
            )]
            struct RootQuery {
                id: i64,
            }

            #[derive(QueryResult)]
            #[vitrail(
                schema = crate::ordered_types_schema::Schema,
                model = user,
                variables = Operands
            )]
            struct FieldQuery {
                #[vitrail(where($operator = optional_age))]
                age: Option<i64>,
                #[vitrail(where($operator = optional_name))]
                name: Option<String>,
                #[vitrail(where($operator = label))]
                label: Label,
            }

            #[derive(UpdateMany)]
            #[vitrail(
                schema = crate::ordered_types_schema::Schema,
                model = user,
                data = AgeData,
                variables = Operands,
                where(age = $operator(age)),
                where(age = $operator(optional_age)),
                where(name = $operator(name)),
                where(name = $operator(optional_name)),
                where(label = $operator(label))
            )]
            struct Update;

            #[derive(DeleteMany)]
            #[vitrail(
                schema = crate::ordered_types_schema::Schema,
                model = user,
                variables = Operands,
                where(age = $operator(age)),
                where(age = $operator(optional_age)),
                where(name = $operator(name)),
                where(name = $operator(optional_name)),
                where(label = $operator(label))
            )]
            struct Delete;

            pub fn check() {
                ordered_types_schema::query_with_variables::<RootQuery>(operands()).to_sql().unwrap();
                ordered_types_schema::query_with_variables::<FieldQuery>(operands()).to_sql().unwrap();
                ordered_types_schema::update_many_with_variables::<Update>(
                    operands(), AgeData { age: Some(21) },
                ).to_sql().unwrap();
                ordered_types_schema::delete_many_with_variables::<Delete>(operands()).to_sql().unwrap();
            }
        }
    };
}

models!(lt);
models!(lte);
models!(gt);
models!(gte);

fn operands() -> Operands {
    Operands {
        age: 18,
        optional_age: Some(65),
        name: "Alice".to_owned(),
        optional_name: Some("Zoe".to_owned()),
        label: Label("bound".to_owned()),
    }
}

fn main() {
    lt::check();
    lte::check();
    gt::check();
    gte::check();
}
