use proc_macro2::{Ident, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{LitStr, Result};

use vitrail_core::schema::Dialect;

use super::{ParsedModel, ParsedSchema, SchemaMacroConfig, rust_field_type_tokens, to_pascal_case};

pub(super) struct FilterHelperIdents<'a> {
    pub(super) where_path_assert_ident: &'a Ident,
    pub(super) where_filter_macro_ident: &'a Ident,
    pub(super) where_field_filter_macro_ident: &'a Ident,
}

pub(super) fn generate_filter_helper_items<D: Dialect>(
    schema: &ParsedSchema,
    module_name: &Ident,
    model: &ParsedModel,
    operation: &str,
    idents: FilterHelperIdents<'_>,
    config: &SchemaMacroConfig<D>,
) -> Result<TokenStream2> {
    let FilterHelperIdents {
        where_path_assert_ident,
        where_filter_macro_ident,
        where_field_filter_macro_ident,
    } = idents;
    let runtime_path = config.runtime_path();
    let model_name = LitStr::new(&model.name.to_string(), model.name.span());
    let scalar_fields = model.scalar_fields();
    let relation_fields = model.relation_fields();
    let operation_display = LitStr::new(operation, model.name.span());
    let operation_type_prefix = to_pascal_case(operation);
    let filter_trait_module_ident = format_ident!(
        "__vitrail_{}_filter_traits_{}_{}",
        operation,
        module_name,
        model.name
    );
    let where_filter_value_assert_ident = format_ident!(
        "__vitrail_assert_{}_filter_value_type_{}_{}",
        operation,
        module_name,
        model.name
    );
    let where_variable_filter_macro_ident = format_ident!(
        "__vitrail_{}_where_variable_filter_{}_{}",
        operation,
        module_name,
        model.name
    );
    let where_field_variable_filter_macro_ident = format_ident!(
        "__vitrail_{}_where_field_variable_filter_{}_{}",
        operation,
        module_name,
        model.name
    );
    let where_variable_entries_macro_ident = format_ident!(
        "__vitrail_{}_where_variable_entries_{}_{}",
        operation,
        module_name,
        model.name
    );
    let where_variables_macro_ident = format_ident!(
        "__vitrail_{}_where_variables_{}_{}",
        operation,
        module_name,
        model.name
    );

    let scalar_where_path_arms = scalar_fields.iter().map(|field| {
        let ident = &field.name;
        quote! {
            (#ident) => {};
            (#ident . $($rest:ident).+) => {
                compile_error!(concat!(
                    "scalar field `",
                    ::core::stringify!(#ident),
                    "` cannot be traversed in ",
                    #operation_display,
                    " `where(...)` for model `",
                    #model_name,
                    "`"
                ));
            };
        }
    });

    let relation_where_path_arms = relation_fields
        .iter()
        .map(|field| {
            let ident = &field.name;
            let target = schema
                .models
                .iter()
                .find(|candidate| {
                    candidate.name == field.ty.name
                        || field.ty.name == to_pascal_case(&candidate.name.to_string())
                })
                .expect("validated relation target");
            let target_where_path_assert_ident = format_ident!(
                "__vitrail_assert_{}_where_path_{}_{}",
                operation,
                module_name,
                target.name
            );

            Ok(quote! {
                (#ident) => {
                    compile_error!(concat!(
                        "relation field `",
                        ::core::stringify!(#ident),
                        "` cannot terminate a ",
                        #operation_display,
                        " `where(...)` path for model `",
                        #model_name,
                        "`"
                    ));
                };
                (#ident . $($rest:ident).+) => {
                    #module_name::#target_where_path_assert_ident!($($rest).+);
                };
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let scalar_filter_type_traits = scalar_fields
        .iter()
        .map(|field| {
            let ident = &field.name;
            let eq_trait_ident = format_ident!(
                "__Vitrail{}FilterEqType_{}_{}_{}",
                operation_type_prefix,
                module_name,
                model.name,
                ident
            );
            let in_trait_ident = format_ident!(
                "__Vitrail{}FilterInType_{}_{}_{}",
                operation_type_prefix,
                module_name,
                model.name,
                ident
            );
            let eq_ty = rust_field_type_tokens(field, config)?;
            let in_element_ty = if let Some(rust_ty) = field.rust_type() {
                quote! { #rust_ty }
            } else if field.has_db_uuid(config) {
                quote! { #runtime_path::uuid::Uuid }
            } else {
                match field.ty.name.to_string().as_str() {
                    "Int" => quote! { i64 },
                    "BigInt" => quote! { i64 },
                    "String" => quote! { String },
                    "Boolean" => quote! { bool },
                    "DateTime" => quote! { ::chrono::DateTime<::chrono::Utc> },
                    "Float" => quote! { f64 },
                    "Decimal" => quote! { #runtime_path::rust_decimal::Decimal },
                    "Bytes" => quote! { Vec<u8> },
                    "Json" => quote! { #runtime_path::serde_json::Value },
                    other => unreachable!("unsupported scalar field type `{other}`"),
                }
            };
            let is_plain_string_field = field.rust_type().is_none()
                && !field.has_db_uuid(config)
                && field.ty.name == "String";

            let eq_impls = if is_plain_string_field {
                if field.ty.optional {
                    quote! {
                        impl #eq_trait_ident for Option<String> {}
                        impl #eq_trait_ident for &Option<String> {}
                        impl #eq_trait_ident for String {}
                        impl #eq_trait_ident for &String {}
                        impl #eq_trait_ident for &str {}
                        impl #eq_trait_ident for Option<&str> {}
                    }
                } else {
                    quote! {
                        impl #eq_trait_ident for String {}
                        impl #eq_trait_ident for &String {}
                        impl #eq_trait_ident for &str {}
                    }
                }
            } else {
                let eq_optional_impls = if field.ty.optional {
                    quote! {
                        impl #eq_trait_ident for #in_element_ty {}
                        impl #eq_trait_ident for &#in_element_ty {}
                    }
                } else {
                    quote! {}
                };

                quote! {
                    impl #eq_trait_ident for #eq_ty {}
                    impl #eq_trait_ident for &#eq_ty {}
                    #eq_optional_impls
                }
            };

            let in_impls = if is_plain_string_field {
                quote! {
                    impl #in_trait_ident for Vec<String> {}
                    impl #in_trait_ident for &Vec<String> {}
                    impl #in_trait_ident for Vec<&str> {}
                    impl #in_trait_ident for &Vec<&str> {}
                    impl<const N: usize> #in_trait_ident for [String; N] {}
                    impl<const N: usize> #in_trait_ident for &[String; N] {}
                    impl<const N: usize> #in_trait_ident for [&str; N] {}
                    impl<const N: usize> #in_trait_ident for &[&str; N] {}
                }
            } else {
                quote! {
                    impl #in_trait_ident for Vec<#in_element_ty> {}
                    impl #in_trait_ident for &Vec<#in_element_ty> {}
                    impl<const N: usize> #in_trait_ident for [#in_element_ty; N] {}
                    impl<const N: usize> #in_trait_ident for &[#in_element_ty; N] {}
                }
            };

            Ok(quote! {
                #[allow(non_camel_case_types)]
                #[doc(hidden)]
                pub trait #eq_trait_ident {}

                #eq_impls

                #[allow(non_camel_case_types)]
                #[doc(hidden)]
                pub trait #in_trait_ident {}

                #in_impls
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let scalar_filter_value_assert_arms = scalar_fields
        .iter()
        .map(|field| {
            let ident = &field.name;
            let eq_trait_ident = format_ident!(
                "__Vitrail{}FilterEqType_{}_{}_{}",
                operation_type_prefix,
                module_name,
                model.name,
                ident
            );
            let in_trait_ident = format_ident!(
                "__Vitrail{}FilterInType_{}_{}_{}",
                operation_type_prefix,
                module_name,
                model.name,
                ident
            );

            let scalar_operators =
                ["eq", "not", "lt", "lte", "gt", "gte"].map(|operator| format_ident!("{operator}"));

            Ok(quote! {
                #(
                (#ident, #scalar_operators, $value:expr) => {{
                    fn __vitrail_assert_filter_value_type<
                        T: #module_name::#filter_trait_module_ident::#eq_trait_ident,
                    >(_: &T) {}
                    __vitrail_assert_filter_value_type(&$value);
                }};
                )*
                (#ident, in, $value:expr) => {{
                    fn __vitrail_assert_filter_value_type<
                        T: #module_name::#filter_trait_module_ident::#in_trait_ident,
                    >(_: &T) {}
                    __vitrail_assert_filter_value_type(&$value);
                }};
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let relation_filter_value_assert_arms = relation_fields
        .iter()
        .map(|field| {
            let ident = &field.name;
            let target = schema
                .models
                .iter()
                .find(|candidate| {
                    candidate.name == field.ty.name
                        || field.ty.name == to_pascal_case(&candidate.name.to_string())
                })
                .expect("validated relation target");
            let target_where_filter_value_assert_ident = format_ident!(
                "__vitrail_assert_{}_filter_value_type_{}_{}",
                operation,
                module_name,
                target.name
            );

            Ok(quote! {
                (#ident . $next:ident $(. $rest:ident)*, $operator:ident, $value:expr) => {
                    #module_name::#target_where_filter_value_assert_ident!($next $(. $rest)*, $operator, $value)
                };
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let scalar_where_field_arms = scalar_fields.iter().map(|field| {
        let ident = &field.name;

        quote! {
            (#ident : $value:tt) => {
                #module_name::#where_field_filter_macro_ident!(
                    @field direct [] #ident : $value
                )
            };
            (@filter [ $($path:tt)* ] #ident : $value:tt) => {
                #module_name::#where_field_filter_macro_ident!(
                    @field filter [ $($path)* ] #ident : $value
                )
            };
            (@entries [ $($path:tt)* ] #ident : $value:tt) => {
                #module_name::#where_field_filter_macro_ident!(
                    @field entries [ $($path)* ] #ident : $value
                )
            };
        }
    });

    let operators =
        ["eq", "in", "not", "lt", "lte", "gt", "gte"].map(|operator| format_ident!("{operator}"));
    let scalar_leaf_arms = operators.iter().map(|operator| {
        let constructor = match operator.to_string().as_str() {
            "in" => Ident::new_raw("in", operator.span()),
            "not" => format_ident!("ne"),
            _ => operator.clone(),
        };
        let (value_type, conversion) = if operator == "in" {
            (quote! { QueryFilterValues }, quote! { from })
        } else {
            (quote! { QueryFilterValue }, quote! { value })
        };

        quote! {
            (@leaf direct [ $($path:tt)* ] $field:ident #operator : $value:expr) => {{
                let __vitrail_value = $value;
                #module_name::#where_filter_value_assert_ident!($field, #operator, __vitrail_value);
                #runtime_path::QueryFilter::#constructor(
                    ::core::stringify!($field),
                    #runtime_path::#value_type::#conversion(__vitrail_value),
                )
            }};
            (@leaf filter [ $($path:tt)* ] $field:ident #operator : $value:expr) => {
                #runtime_path::QueryFilter::#constructor(
                    ::core::stringify!($field),
                    #runtime_path::#value_type::variable(
                        ::std::string::String::from(::core::concat!(
                            ::core::stringify!($($path)* $field), "::", ::core::stringify!(#operator),
                        )),
                    ),
                )
            };
            (@leaf entries [ $($path:tt)* ] $field:ident #operator : $value:expr) => {{
                let __vitrail_value = $value;
                #module_name::#where_filter_value_assert_ident!($field, #operator, __vitrail_value);
                ::std::vec![(
                    ::std::string::String::from(::core::concat!(
                        ::core::stringify!($($path)* $field), "::", ::core::stringify!(#operator),
                    )),
                    #runtime_path::QueryScalar::into_query_variable_value(__vitrail_value),
                )]
            }};
        }
    });

    let relation_where_field_arms = relation_fields
        .iter()
        .map(|field| {
            let ident = &field.name;
            let target = schema
                .models
                .iter()
                .find(|candidate| {
                    candidate.name == field.ty.name
                        || field.ty.name == to_pascal_case(&candidate.name.to_string())
                })
                .expect("validated relation target");
            let target_where_filter_macro_ident = format_ident!(
                "__vitrail_{}_where_filter_{}_{}",
                operation,
                module_name,
                target.name
            );
            let target_where_variable_filter_macro_ident = format_ident!(
                "__vitrail_{}_where_variable_filter_{}_{}",
                operation,
                module_name,
                target.name
            );
            let target_where_variable_entries_macro_ident = format_ident!(
                "__vitrail_{}_where_variable_entries_{}_{}",
                operation,
                module_name,
                target.name
            );
            // Operator names remain valid fields in the relation's target model.
            let relation_operators = operators
                .iter()
                .filter(|operator| !target.fields.iter().any(|field| field.name == **operator));
            let relation_not_null_arm =
                (!target.fields.iter().any(|field| field.name == "not")).then(|| {
                    quote! {
                        (@relation $mode:ident [ $($path:tt)* ] #ident : { not : null $(, $($rest:tt)*)? }) => {
                            #module_name::#where_field_filter_macro_ident!(
                                @relation $mode [ $($path)* ] #ident : null
                            )
                        };
                    }
                });

            Ok(quote! {
                (#ident : $value:tt) => {
                    #module_name::#where_field_filter_macro_ident!(
                        @relation direct [] #ident : $value
                    )
                };
                (@filter [ $($path:tt)* ] #ident : $value:tt) => {
                    #module_name::#where_field_filter_macro_ident!(
                        @relation filter [ $($path)* ] #ident : $value
                    )
                };
                (@entries [ $($path:tt)* ] #ident : $value:tt) => {
                    #module_name::#where_field_filter_macro_ident!(
                        @relation entries [ $($path)* ] #ident : $value
                    )
                };
                (@relation $mode:ident [ $($path:tt)* ] #ident : { }) => {{
                    compile_error!(concat!(
                        "relation field `",
                        ::core::stringify!(#ident),
                        "` in ",
                        #operation_display,
                        " helper for model `",
                        #model_name,
                        "` requires a nested filter object"
                    ))
                }};
                (@relation $mode:ident [ $($path:tt)* ] #ident : null) => {{
                    compile_error!(concat!(
                        "relation field `",
                        ::core::stringify!(#ident),
                        "` in ",
                        #operation_display,
                        " helper for model `",
                        #model_name,
                        "` cannot use scalar null filter; provide a nested filter object instead"
                    ))
                }};
                #relation_not_null_arm
                #(
                (@relation $mode:ident [ $($path:tt)* ] #ident : { #relation_operators : $value:expr $(, $($rest:tt)*)? }) => {{
                    compile_error!(concat!(
                        "relation field `",
                        ::core::stringify!(#ident),
                        "` in ",
                        #operation_display,
                        " helper for model `",
                        #model_name,
                        "` cannot use scalar operator `",
                        ::core::stringify!(#relation_operators),
                        "`; provide a nested filter object instead"
                    ))
                }};
                )*
                (@relation direct [ $($path:tt)* ] #ident : { $($nested_field:ident : $nested_value:tt),+ $(,)? }) => {
                    #runtime_path::QueryFilter::relation(
                        ::core::stringify!(#ident),
                        #module_name::#target_where_filter_macro_ident!({
                            $($nested_field : $nested_value),+
                        })
                        .expect("nested relation filter should contain at least one predicate"),
                    )
                };
                (@relation filter [ $($path:tt)* ] #ident : { $($nested_field:ident : $nested_value:tt),+ $(,)? }) => {
                    #runtime_path::QueryFilter::relation(
                        ::core::stringify!(#ident),
                        #module_name::#target_where_variable_filter_macro_ident!(
                            @filter_block
                            [ $($path)* #ident . ]
                            { $($nested_field : $nested_value),+ }
                        )
                        .expect("nested relation filter should contain at least one predicate"),
                    )
                };
                (@relation entries [ $($path:tt)* ] #ident : { $($nested_field:ident : $nested_value:tt),+ $(,)? }) => {
                    #module_name::#target_where_variable_entries_macro_ident!(
                        @entries_block
                        [ $($path)* #ident . ]
                        { $($nested_field : $nested_value),+ }
                    )
                };
                (@relation $mode:ident [ $($path:tt)* ] #ident : $value:tt) => {{
                    compile_error!(concat!(
                        "malformed filter for relation field `",
                        ::core::stringify!(#ident),
                        "` in ",
                        #operation_display,
                        " helper for model `",
                        #model_name,
                        "`; expected a nested object like `{ nested_field: null }`, `{ nested_field: { eq: ... } }`, or `{ nested_field: { not: ... } }`"
                    ))
                }};
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(quote! {
        #[doc(hidden)]
        pub mod #filter_trait_module_ident {
            #(#scalar_filter_type_traits)*
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_filter_value_assert_ident {
            #(#scalar_filter_value_assert_arms)*
            #(#relation_filter_value_assert_arms)*
            ($other:ident $(. $rest:ident)*, $operator:ident, $value:expr) => {{
                let _ = &$value;
            }};
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_path_assert_ident {
            #(#scalar_where_path_arms)*
            #(#relation_where_path_arms)*
            ($other:ident $(. $rest:ident)*) => {
                compile_error!(concat!(
                    "unknown field `",
                    ::core::stringify!($other),
                    "` in ",
                    #operation_display,
                    " `where(...)` path for model `",
                    #model_name,
                    "`"
                ));
            };
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_field_filter_macro_ident {
            #(#scalar_where_field_arms)*
            #(#relation_where_field_arms)*
            (@field $mode:ident [ $($path:tt)* ] $field:ident : null) => {
                #module_name::#where_field_filter_macro_ident!(@null $mode $field is_null)
            };
            (@field $mode:ident [ $($path:tt)* ] $field:ident : { $($tokens:tt)* }) => {
                #module_name::#where_field_filter_macro_ident!(
                    @scalar $mode [ $($path)* ] $field [] $($tokens)*
                )
            };
            (@field $mode:ident [ $($path:tt)* ] $field:ident : $value:tt) => {
                #module_name::#where_field_filter_macro_ident!(@malformed $field)
            };
            // Match null before forwarding an opaque expression to the leaf dispatch.
            (@scalar $mode:ident [ $($path:tt)* ] $field:ident [ $($leaves:expr,)* ]
                not : null $(, $($rest:tt)*)?
            ) => {
                #module_name::#where_field_filter_macro_ident!(
                    @scalar $mode [ $($path)* ] $field [
                        $($leaves,)*
                        #module_name::#where_field_filter_macro_ident!(@null $mode $field is_not_null),
                    ] $($($rest)*)?
                )
            };
            (@scalar $mode:ident [ $($path:tt)* ] $field:ident [ $($leaves:expr,)* ]
                $operator:ident : $value:expr $(, $($rest:tt)*)?
            ) => {
                #module_name::#where_field_filter_macro_ident!(
                    @scalar $mode [ $($path)* ] $field [
                        $($leaves,)*
                        #module_name::#where_field_filter_macro_ident!(
                            @leaf $mode [ $($path)* ] $field $operator : $value
                        ),
                    ] $($($rest)*)?
                )
            };
            (@scalar $mode:ident [ $($path:tt)* ] $field:ident [ $($leaves:expr,)+ ]) => {
                #module_name::#where_field_filter_macro_ident!(@finish $mode [ $($leaves,)+ ])
            };
            (@scalar $mode:ident [ $($path:tt)* ] $field:ident [ $($leaves:expr,)* ] $($other:tt)*) => {
                #module_name::#where_field_filter_macro_ident!(@malformed $field)
            };
            (@finish direct [ $leaf:expr, ]) => { $leaf };
            (@finish direct [ $($leaves:expr,)+ ]) => {
                #runtime_path::QueryFilter::And(::std::vec![$($leaves),+])
            };
            (@finish filter [ $($leaves:expr,)+ ]) => {
                #module_name::#where_field_filter_macro_ident!(@finish direct [ $($leaves,)+ ])
            };
            (@finish entries [ $($leaves:expr,)+ ]) => {{
                let mut __vitrail_entries =
                    ::std::vec::Vec::<(::std::string::String, #runtime_path::QueryVariableValue)>::new();
                $(__vitrail_entries.extend($leaves);)+
                __vitrail_entries
            }};
            (@null entries $field:ident $constructor:ident) => {
                ::std::vec::Vec::<(::std::string::String, #runtime_path::QueryVariableValue)>::new()
            };
            (@null $mode:ident $field:ident $constructor:ident) => {
                #runtime_path::QueryFilter::$constructor(::core::stringify!($field))
            };
            #(#scalar_leaf_arms)*
            (@leaf $mode:ident [ $($path:tt)* ] $field:ident $operator:ident : $value:expr) => {{
                compile_error!(concat!(
                    "unsupported `where` operator `",
                    ::core::stringify!($operator),
                    "` for scalar field `",
                    ::core::stringify!($field),
                    "` in ",
                    #operation_display,
                    " helper for model `",
                    #model_name,
                    "`; supported operators are `eq`, `in`, `not`, `lt`, `lte`, `gt`, and `gte`"
                ))
            }};
            (@malformed $field:ident) => {{
                compile_error!(concat!(
                    "malformed filter for scalar field `",
                    ::core::stringify!($field),
                    "` in ",
                    #operation_display,
                    " helper for model `",
                    #model_name,
                    "`; expected `null` or a non-empty object of `eq`, `in`, `not`, `lt`, `lte`, `gt`, or `gte` operands"
                ))
            }};
            (@filter [ $($path:tt)* ] $other:ident : $value:tt) => {
                #module_name::#where_field_filter_macro_ident!($other : $value)
            };
            (@entries [ $($path:tt)* ] $other:ident : $value:tt) => {{
                #module_name::#where_field_filter_macro_ident!($other : $value);
                ::std::vec::Vec::<(::std::string::String, #runtime_path::QueryVariableValue)>::new()
            }};
            ($other:ident : $value:tt) => {{
                compile_error!(concat!(
                    "unknown field `",
                    ::core::stringify!($other),
                    "` in ",
                    #operation_display,
                    " helper `where` for model `",
                    #model_name,
                    "`"
                ))
            }};
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_filter_macro_ident {
            ({}) => {{
                compile_error!(concat!(
                    "empty `where` blocks are not supported in ",
                    #operation_display,
                    " helper for model `",
                    #model_name,
                    "`"
                ))
            }};
            ({ $($where_field:ident : $where_value:tt),+ $(,)? }) => {{
                let __vitrail_filters = ::std::vec![
                    $(
                        #module_name::#where_field_filter_macro_ident!($where_field : $where_value)
                    ),+
                ];

                if __vitrail_filters.len() == 1 {
                    Some(
                        __vitrail_filters
                            .into_iter()
                            .next()
                            .expect("single filter should exist"),
                    )
                } else {
                    Some(#runtime_path::QueryFilter::And(__vitrail_filters))
                }
            }};
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_field_variable_filter_macro_ident {
            (@filter [ $($path:tt)* ] $other:ident : $value:tt) => {{
                #module_name::#where_field_filter_macro_ident!(@filter [ $($path)* ] $other : $value)
            }};
            ($other:tt $($rest:tt)*) => {{
                compile_error!(concat!(
                    "unsupported ",
                    #operation_display,
                    " helper variable filter shape for model `",
                    #model_name,
                    "`"
                ))
            }};
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_variable_filter_macro_ident {
            (@filter_block $path:tt { $($where_field:ident : $where_value:tt),+ $(,)? }) => {{
                let __vitrail_filters = ::std::vec![
                    $(
                    #module_name::#where_field_variable_filter_macro_ident!(
                        @filter
                        $path
                        $where_field : $where_value
                    )
                    ),+
                ];

                Some(if __vitrail_filters.len() == 1 {
                    __vitrail_filters
                        .into_iter()
                        .next()
                        .expect("single filter should exist")
                } else {
                    #runtime_path::QueryFilter::And(__vitrail_filters)
                })
            }};
            ({}) => {{
                compile_error!(concat!(
                    "empty `where` blocks are not supported in ",
                    #operation_display,
                    " helper for model `",
                    #model_name,
                    "`"
                ))
            }};
            ({ $($where_tokens:tt)+ }) => {
                #module_name::#where_variable_filter_macro_ident!(
                    @filter_block
                    [ ]
                    { $($where_tokens)+ }
                )
            };
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_variable_entries_macro_ident {
            (@entries_block [ $($path:tt)* ] { $where_field:ident : $where_value:tt, $($rest:tt)+ }) => {{
                let mut __vitrail_entries = #module_name::#where_variable_entries_macro_ident!(
                    @entries
                    [ $($path)* ]
                    $where_field : $where_value
                );
                __vitrail_entries.extend(
                    #module_name::#where_variable_entries_macro_ident!(
                        @entries_block
                        [ $($path)* ]
                        { $($rest)+ }
                    )
                );
                __vitrail_entries
            }};
            (@entries_block [ $($path:tt)* ] { $where_field:ident : $where_value:tt $(,)? }) => {
                #module_name::#where_variable_entries_macro_ident!(
                    @entries
                    [ $($path)* ]
                    $where_field : $where_value
                )
            };
            (@entries [ $($path:tt)* ] $other:ident : $value:tt) => {{
                #module_name::#where_field_filter_macro_ident!(@entries [ $($path)* ] $other : $value)
            }};
            ($other:tt $($rest:tt)*) => {{
                compile_error!(concat!(
                    "unsupported ",
                    #operation_display,
                    " helper variable binding shape for model `",
                    #model_name,
                    "`"
                ))
            }};
        }

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #where_variables_macro_ident {
            ({}) => {{
                compile_error!(concat!(
                    "empty `where` blocks are not supported in ",
                    #operation_display,
                    " helper for model `",
                    #model_name,
                    "`"
                ))
            }};
            ({ $($where_field:ident : $where_value:tt),+ $(,)? }) => {{
                #runtime_path::QueryVariables::from_values(
                    #module_name::#where_variable_entries_macro_ident!(
                        @entries_block
                        [ ]
                        { $($where_field : $where_value),+ }
                    )
                )
            }};
        }
    })
}
