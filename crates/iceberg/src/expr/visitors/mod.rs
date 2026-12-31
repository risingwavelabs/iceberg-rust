// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

pub(crate) mod bound_predicate_visitor;
pub(crate) mod expression_evaluator;
pub(crate) mod inclusive_metrics_evaluator;
pub(crate) mod inclusive_projection;
pub(crate) mod manifest_evaluator;
pub(crate) mod page_index_evaluator;
pub(crate) mod predicate_visitor;
pub(crate) mod rewrite_not;
pub(crate) mod row_group_metrics_evaluator;
pub(crate) mod strict_metrics_evaluator;
pub(crate) mod strict_projection;

/// Shared cases for files that were written before the type of a column was promoted.
#[cfg(test)]
pub(crate) mod promotion_cases {
    use std::sync::Arc;

    use crate::expr::{Bind, BoundPredicate, Predicate, Reference};
    use crate::spec::{
        Datum, NestedField, PrimitiveLiteral, PrimitiveType, Schema, SchemaRef, Type,
    };

    /// The column `a` with the field id 1. Its values in the file are between 10 and 20.
    pub(crate) struct PromotedColumn {
        pub(crate) file_type: PrimitiveType,
        /// Creates a value with the type in the file.
        pub(crate) file_value: fn(i32) -> Datum,
        /// Has the promoted type.
        pub(crate) schema: SchemaRef,
        /// Creates a value with the promoted type.
        pub(crate) value: fn(i32) -> Datum,
    }

    impl PromotedColumn {
        fn new(file_value: fn(i32) -> Datum, value: fn(i32) -> Datum) -> Self {
            let field =
                NestedField::optional(1, "a", Type::Primitive(value(0).data_type().clone()));
            Self {
                file_type: file_value(0).data_type().clone(),
                file_value,
                schema: Arc::new(
                    Schema::builder()
                        .with_fields([Arc::new(field)])
                        .build()
                        .unwrap(),
                ),
                value,
            }
        }

        /// All type promotions of the Iceberg spec that keep the unit of the value.
        pub(crate) fn all() -> Vec<Self> {
            fn decimal(value: i32, precision: u32) -> Datum {
                Datum::new(
                    PrimitiveType::Decimal {
                        precision,
                        scale: 2,
                    },
                    PrimitiveLiteral::Int128(i128::from(value) * 100),
                )
            }
            vec![
                Self::new(Datum::int, |v| Datum::long(v)),
                Self::new(|v| Datum::float(v as f32), |v| Datum::double(v)),
                Self::new(|v| decimal(v, 9), |v| decimal(v, 18)),
            ]
        }

        pub(crate) fn bind(&self, predicate: Predicate) -> BoundPredicate {
            predicate.bind(self.schema.clone(), true).unwrap()
        }

        /// Filters, and whether a file with the values can have matching rows.
        pub(crate) fn filters(&self) -> Vec<(BoundPredicate, bool)> {
            let a = || Reference::new("a");
            let v = self.value;
            [
                (a().less_than(v(15)), true),
                (a().less_than(v(10)), false),
                (a().less_than_or_equal_to(v(10)), true),
                (a().less_than_or_equal_to(v(5)), false),
                (a().greater_than(v(15)), true),
                (a().greater_than(v(20)), false),
                (a().greater_than_or_equal_to(v(20)), true),
                (a().greater_than_or_equal_to(v(25)), false),
                (a().equal_to(v(15)), true),
                (a().equal_to(v(25)), false),
                (a().not_equal_to(v(15)), true),
                (a().is_in([v(5), v(15)]), true),
                (a().is_in([v(25), v(26)]), false),
                (a().is_not_in([v(15), v(16)]), true),
            ]
            .into_iter()
            .map(|(predicate, matches)| (self.bind(predicate), matches))
            .collect()
        }
    }
}
