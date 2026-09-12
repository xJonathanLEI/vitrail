pub use vitrail_d1_core::*;
pub use vitrail_d1_macros::{
    DeleteMany, QueryResult, UpdateData, UpdateMany, delete, query, schema, update,
};
extern crate self as vitrail_d1;

use std::cell::Cell;

schema! {
    name ordered_helper_schema

    model user {
        id    Int     @id
        age   Int
        name  String?
        posts post[]
    }

    model post {
        id        Int       @id
        author_id Int
        author    user      @relation(fields: [author_id], references: [id])
        comments  comment[]
    }

    model comment {
        id      Int  @id
        post_id Int
        post    post @relation(fields: [post_id], references: [id])
    }
}

fn parameter(index: usize) -> String {
    format!("CAST(?{index} AS INTEGER)")
}

fn age_column(alias: &str) -> String {
    format!(r#""{alias}"."age""#)
}

macro_rules! statements {
    ($($filters:tt)+) => {
        [
            query! {
                crate::ordered_helper_schema,
                user { select: { id: true }, where: { $($filters)+ } }
            }.to_sql().unwrap(),
            update! {
                crate::ordered_helper_schema,
                user { data: { age: 21_i64 }, where: { $($filters)+ } }
            }.to_sql().unwrap(),
            delete! {
                crate::ordered_helper_schema,
                user { where: { $($filters)+ } }
            }.to_sql().unwrap(),
        ]
    };
}

fn check_range(statements: [String; 3], lower: &str, upper: &str) {
    for (operation, sql) in statements.into_iter().enumerate() {
        let first = if operation == 1 { 2 } else { 1 };
        let column = age_column("t0");
        assert!(sql.ends_with(&format!(
            "WHERE ({column} {lower} {} AND {column} {upper} {})",
            parameter(first), parameter(first + 1),
        )), "{sql}");
        assert!(!sql.contains("18") && !sql.contains("65"), "{sql}");
    }
}

fn all_operators() {
    macro_rules! check {
        ($operator:ident, $sql_operator:literal) => {
            for (operation, sql) in statements!(age: { $operator: 18_i64, })
                .into_iter().enumerate()
            {
                let first = if operation == 1 { 2 } else { 1 };
                // A single leaf must not gain parentheses around its predicate.
                assert!(sql.ends_with(&format!(
                    "WHERE {} {} {}", age_column("t0"), $sql_operator, parameter(first),
                )), "{sql}");
            }
        };
    }
    check!(lt, "<");
    check!(lte, "<=");
    check!(gt, ">");
    check!(gte, ">=");

    check_range(statements!(age: { gte: 18_i64, lt: 65_i64 }), ">=", "<");
    check_range(statements!(age: { gt: 18_i64, lte: 65_i64, }), ">", "<=");
    check_range(statements!(age: { lt: 65_i64, gte: 18_i64 }), "<", ">=");
}

fn mixed_filters() {
    for sql in statements!(
        age: { eq: 18_i64, in: vec![18_i64, 64], not: 17_i64, gte: 18_i64, lt: 65_i64 },
        name: { not: null, gte: "Alice", lt: "Zoe", },
    ) {
        for operator in [" = ", " IN ", " <> ", " >= ", " < ", " IS NOT NULL"] {
            assert!(sql.contains(operator), "{sql}");
        }
        assert!(!sql.contains("Alice") && !sql.contains("Zoe"), "{sql}");
    }
    for sql in statements!(
        name: null,
        age: { gte: 18_i64, lt: 65_i64 },
    ) {
        assert!(sql.contains(" IS NULL"), "{sql}");
    }
    // Null special forms remain recognizable in the middle and at the end.
    for sql in statements!(name: { gte: "Alice", not: null, lt: "Zoe" }) {
        assert!(sql.contains(" IS NOT NULL"), "{sql}");
    }
    for sql in statements!(name: { lt: "Zoe", not: null, }) {
        assert!(sql.contains(" IS NOT NULL"), "{sql}");
    }
}

fn nested_filters() {
    let min_age = 18_i64;
    let max_age = 65_i64;
    let statements = [
        query! {
            crate::ordered_helper_schema,
            comment {
                select: { id: true },
                where: { post: { author: { age: { gte: min_age, lt: max_age } } } },
            }
        }.to_sql().unwrap(),
        update! {
            crate::ordered_helper_schema,
            comment {
                data: { post_id: 9_i64 },
                where: { post: { author: { age: { gte: min_age, lt: max_age } } } },
            }
        }.to_sql().unwrap(),
        delete! {
            crate::ordered_helper_schema,
            comment { where: { post: { author: { age: { gte: min_age, lt: max_age } } } } }
        }.to_sql().unwrap(),
    ];
    for (operation, sql) in statements.into_iter().enumerate() {
        assert_eq!(sql.matches("EXISTS").count(), 2, "{sql}");
        let first = if operation == 1 { 2 } else { 1 };
        let column = age_column("t2");
        assert!(sql.contains(&format!(
            "({column} >= {} AND {column} < {})", parameter(first), parameter(first + 1),
        )), "{sql}");
    }

    // A to-many range stays inside one relation predicate.
    for sql in statements!(posts: { id: { gte: min_age, lt: max_age } }) {
        assert_eq!(sql.matches("EXISTS").count(), 1, "{sql}");
        assert!(sql.contains(" >= ") && sql.contains(" < "), "{sql}");
    }

    let sql = query! {
        crate::ordered_helper_schema,
        user {
            select: { id: true },
            include: {
                posts: {
                    select: { id: true },
                    where: { id: { gt: min_age, lte: max_age } },
                },
            },
            where: { age: { gte: min_age, lt: max_age } },
        }
    }.to_sql().unwrap();
    for operator in [" > ", " <= ", " >= ", " < "] {
        assert!(sql.contains(operator), "{sql}");
    }
    assert!(!sql.contains("18") && !sql.contains("65"), "{sql}");
}

fn operand_order_and_structure() {
    let min_age = 18_i64;
    let max_age = 65_i64;
    let direct = ordered_helper_schema::__vitrail_query_where_filter_ordered_helper_schema_comment!({
        id: { gt: 0_i64 },
        post: { author: { age: { gte: min_age, lt: max_age } } },
    });
    assert_eq!(direct, Some(QueryFilter::And(vec![
        QueryFilter::gt("id", QueryFilterValue::value(0_i64)),
        QueryFilter::relation("post", QueryFilter::relation("author", QueryFilter::And(vec![
            QueryFilter::gte("age", QueryFilterValue::value(18_i64)),
            QueryFilter::lt("age", QueryFilterValue::value(65_i64)),
        ]))),
    ])));

    let entries = ordered_helper_schema::__vitrail_update_where_variable_entries_ordered_helper_schema_comment!(
        @entries_block []
        {
            id: { gt: 0_i64 },
            post: { author: { age: { gte: min_age, lt: max_age } } },
        }
    );
    assert_eq!(entries, vec![
        ("id::gt".to_owned(), 0_i64.into()),
        (concat!(stringify!(post.author.age), "::gte").to_owned(), 18_i64.into()),
        (concat!(stringify!(post.author.age), "::lt").to_owned(), 65_i64.into()),
    ]);
    let named = ordered_helper_schema::__vitrail_update_where_variable_filter_ordered_helper_schema_comment!({
        id: { gt: 0_i64 },
        post: { author: { age: { gte: min_age, lt: max_age } } },
    });
    assert_eq!(named, Some(QueryFilter::And(vec![
        QueryFilter::gt("id", QueryFilterValue::variable(&entries[0].0)),
        QueryFilter::relation("post", QueryFilter::relation("author", QueryFilter::And(vec![
            QueryFilter::gte("age", QueryFilterValue::variable(&entries[1].0)),
            QueryFilter::lt("age", QueryFilterValue::variable(&entries[2].0)),
        ]))),
    ])));
}

fn evaluated_once() {
    fn tick(counter: &Cell<i64>, expected: i64, value: i64) -> i64 {
        assert_eq!(counter.get(), expected);
        counter.set(expected + 1);
        value
    }
    const MAX: i64 = 65;
    let counter = Cell::new(0);
    // Full expressions, including negative literals, paths, calls, arithmetic,
    // blocks and list expressions, must be consumed once in source order.
    for sql in statements!(
        age: {
            eq: tick(&counter, 0, 18),
            in: [tick(&counter, 1, 18), 64_i64],
            not: tick(&counter, 2, 17),
            gt: -1_i64,
            gte: tick(&counter, 3, 17) + 1,
            lt: { tick(&counter, 4, MAX) },
            lte: i64::MAX,
        },
        id: { gte: { assert_eq!(counter.replace(0), 5); 0_i64 } },
    ) {
        assert!(sql.contains(" >= "), "{sql}");
    }
    assert_eq!(counter.get(), 0);

    // Nested mutation captures must not be evaluated by their generated items
    // or when SQL generation asks the model for its filter.
    let update = update! {
        crate::ordered_helper_schema,
        comment {
            data: { post_id: 1_i64 },
            where: {
                post: { author: { age: {
                    gte: tick(&counter, 0, 18),
                    lt: tick(&counter, 1, 65),
                } } },
            },
        }
    };
    assert_eq!(counter.get(), 2);
    update.to_sql().unwrap();
    update.to_sql().unwrap();
    assert_eq!(counter.replace(0), 2);
    let delete = delete! {
        crate::ordered_helper_schema,
        comment {
            where: { post: { author: { age: {
                gt: tick(&counter, 0, 17),
                lte: tick(&counter, 1, 64),
            } } } },
        }
    };
    assert_eq!(counter.get(), 2);
    delete.to_sql().unwrap();
    delete.to_sql().unwrap();
    assert_eq!(counter.get(), 2);
}

fn main() {
    all_operators();
    mixed_filters();
    nested_filters();
    operand_order_and_structure();
    evaluated_once();
}
