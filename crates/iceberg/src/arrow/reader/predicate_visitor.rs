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

//! Visitors that translate Iceberg bound predicates into the pieces needed for
//! Arrow-level evaluation: collecting referenced field IDs and producing
//! per-record-batch predicate closures.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_arith::boolean::{and, and_kleene, is_not_null, is_null, not, or, or_kleene};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, Datum as ArrowDatum, RecordBatch, Scalar};
use arrow_buffer::BooleanBuffer;
use arrow_cast::cast::{CastOptions, cast_with_options};
use arrow_ord::cmp::{eq, gt, gt_eq, lt, lt_eq, neq};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use arrow_string::like::starts_with;
use fnv::FnvHashSet;
use parquet::schema::types::SchemaDescriptor;

use crate::arrow::value::create_primitive_array_repeated;
use crate::arrow::{get_arrow_datum, type_to_arrow_type};
use crate::error::Result;
use crate::expr::visitors::bound_predicate_visitor::BoundPredicateVisitor;
use crate::expr::{BoundPredicate, BoundReference};
use crate::spec::{Datum, Literal, PrimitiveLiteral};
use crate::{Error, ErrorKind};

/// A visitor to collect field ids from bound predicates.
pub(super) struct CollectFieldIdVisitor {
    pub(super) field_ids: HashSet<i32>,
}

impl CollectFieldIdVisitor {
    pub(super) fn field_ids(self) -> HashSet<i32> {
        self.field_ids
    }
}

impl BoundPredicateVisitor for CollectFieldIdVisitor {
    type T = ();

    fn always_true(&mut self) -> Result<()> {
        Ok(())
    }

    fn always_false(&mut self) -> Result<()> {
        Ok(())
    }

    fn and(&mut self, _lhs: (), _rhs: ()) -> Result<()> {
        Ok(())
    }

    fn or(&mut self, _lhs: (), _rhs: ()) -> Result<()> {
        Ok(())
    }

    fn not(&mut self, _inner: ()) -> Result<()> {
        Ok(())
    }

    fn is_null(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_null(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn is_nan(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_nan(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }
}

/// A visitor to convert Iceberg bound predicates to Arrow predicates.
pub(super) struct PredicateConverter<'a> {
    /// The Parquet schema descriptor.
    pub(super) parquet_schema: &'a SchemaDescriptor,
    /// The map between field id and leaf column index in Parquet schema.
    pub(super) column_map: &'a HashMap<i32, usize>,
    /// The required column indices in Parquet schema for the predicates.
    pub(super) column_indices: &'a Vec<usize>,
}

/// Where a predicate reads its column: a projected batch column, or a per-row
/// constant for a field the file does not carry.
enum ColumnSource {
    Batch {
        index: usize,
        /// The current type of the column. The file can have the type before a promotion.
        data_type: DataType,
    },
    Constant {
        data_type: DataType,
        value: Option<PrimitiveLiteral>,
    },
}

impl ColumnSource {
    fn column(&self, batch: &RecordBatch) -> std::result::Result<ArrayRef, ArrowError> {
        match self {
            Self::Batch { index, data_type } => {
                let column = project_column(batch, *index)?;
                if is_narrower(column.data_type(), data_type) {
                    cast_exact(&column, data_type)
                } else {
                    Ok(column)
                }
            }
            Self::Constant { data_type, value } => {
                create_primitive_array_repeated(data_type, value, batch.num_rows())
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))
            }
        }
    }
}

impl PredicateConverter<'_> {
    /// A field the file does not carry evaluates against its initial default, else
    /// null: the value the projected batch carries for it.
    fn bound_reference(&mut self, reference: &BoundReference) -> Result<ColumnSource> {
        let field = reference.field();
        let Some(column_idx) = self.column_map.get(&field.id) else {
            let value = match &field.initial_default {
                Some(Literal::Primitive(value)) => Some(value.clone()),
                Some(_) => {
                    return Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        format!(
                            "Predicate on missing column `{}` with a non-primitive initial default",
                            field.name
                        ),
                    ));
                }
                None if field.required => {
                    return Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Missing required field: {}", field.name),
                    ));
                }
                None => None,
            };
            return Ok(ColumnSource::Constant {
                data_type: type_to_arrow_type(&field.field_type)?,
                value,
            });
        };

        if self.parquet_schema.get_column_root(*column_idx).is_group() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Leaf column `{}` in predicates isn't a root column in Parquet schema.",
                    field.name
                ),
            ));
        }

        // The leaf column's index in the required column indices.
        let index = self
            .column_indices
            .iter()
            .position(|&idx| idx == *column_idx)
            .ok_or(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Leaf column `{}` in predicates cannot be found in the required column indices.",
                    field.name
                ),
            ))?;

        Ok(ColumnSource::Batch {
            index,
            data_type: type_to_arrow_type(&field.field_type)?,
        })
    }

    /// Build an Arrow predicate that always returns true.
    fn build_always_true(&self) -> Result<Box<PredicateResult>> {
        Ok(Box::new(|batch| {
            Ok(BooleanArray::from(vec![true; batch.num_rows()]))
        }))
    }

    /// Build an Arrow predicate that always returns false.
    fn build_always_false(&self) -> Result<Box<PredicateResult>> {
        Ok(Box::new(|batch| {
            Ok(BooleanArray::from(vec![false; batch.num_rows()]))
        }))
    }
}

/// Gets the leaf column from the record batch for the required column index. Only
/// supports top-level columns for now.
fn project_column(
    batch: &RecordBatch,
    column_idx: usize,
) -> std::result::Result<ArrayRef, ArrowError> {
    let column = batch.column(column_idx);

    match column.data_type() {
        DataType::Struct(_) => Err(ArrowError::SchemaError(
            "Does not support struct column yet.".to_string(),
        )),
        _ => Ok(column.clone()),
    }
}

fn compute_is_nan(array: &ArrayRef) -> std::result::Result<BooleanArray, ArrowError> {
    // Compute NaN over the contiguous values slice, then fold the null bitmap
    // in with a single bitwise AND so that null slots become false.
    let (is_nan, nulls) = match array.data_type() {
        DataType::Float32 => {
            let arr = array.as_primitive::<Float32Type>();
            (
                BooleanBuffer::from_iter(arr.values().iter().map(|v| v.is_nan())),
                arr.nulls(),
            )
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<Float64Type>();
            (
                BooleanBuffer::from_iter(arr.values().iter().map(|v| v.is_nan())),
                arr.nulls(),
            )
        }
        _ => unreachable!("is_nan is only valid for float types"),
    };

    let values = match nulls {
        Some(nulls) => &is_nan & nulls.inner(),
        None => is_nan,
    };

    Ok(BooleanArray::new(values, None))
}

pub(super) type PredicateResult =
    dyn FnMut(RecordBatch) -> std::result::Result<BooleanArray, ArrowError> + Send + 'static;

impl BoundPredicateVisitor for PredicateConverter<'_> {
    type T = Box<PredicateResult>;

    fn always_true(&mut self) -> Result<Box<PredicateResult>> {
        self.build_always_true()
    }

    fn always_false(&mut self) -> Result<Box<PredicateResult>> {
        self.build_always_false()
    }

    fn and(
        &mut self,
        mut lhs: Box<PredicateResult>,
        mut rhs: Box<PredicateResult>,
    ) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let left = lhs(batch.clone())?;
            let right = rhs(batch)?;
            and_kleene(&left, &right)
        }))
    }

    fn or(
        &mut self,
        mut lhs: Box<PredicateResult>,
        mut rhs: Box<PredicateResult>,
    ) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let left = lhs(batch.clone())?;
            let right = rhs(batch)?;
            or_kleene(&left, &right)
        }))
    }

    fn not(&mut self, mut inner: Box<PredicateResult>) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let pred_ret = inner(batch)?;
            not(&pred_ret)
        }))
    }

    fn is_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        Ok(Box::new(move |batch| {
            let column = source.column(&batch)?;
            is_null(&column)
        }))
    }

    fn not_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        Ok(Box::new(move |batch| {
            let column = source.column(&batch)?;
            is_not_null(&column)
        }))
    }

    fn is_nan(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        Ok(Box::new(move |batch| {
            let column = source.column(&batch)?;
            compute_is_nan(&column)
        }))
    }

    fn not_nan(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        Ok(Box::new(move |batch| {
            let column = source.column(&batch)?;
            let is_nan = compute_is_nan(&column)?;
            not(&is_nan)
        }))
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            lt(&left, literal.as_ref())
        }))
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            lt_eq(&left, literal.as_ref())
        }))
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            gt(&left, literal.as_ref())
        }))
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            gt_eq(&left, literal.as_ref())
        }))
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            eq(&left, literal.as_ref())
        }))
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            neq(&left, literal.as_ref())
        }))
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            starts_with(&left, literal.as_ref())
        }))
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literal = get_arrow_datum(literal)?;

        Ok(Box::new(move |batch| {
            let left = source.column(&batch)?;
            let literal = try_cast_literal(&literal, left.data_type())?;
            // update here if arrow ever adds a native not_starts_with
            not(&starts_with(&left, literal.as_ref())?)
        }))
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literals: Vec<_> = literals
            .iter()
            .map(|lit| get_arrow_datum(lit).unwrap())
            .collect();

        Ok(Box::new(move |batch| {
            // update this if arrow ever adds a native is_in kernel
            let left = source.column(&batch)?;

            let mut acc = BooleanArray::from(vec![false; batch.num_rows()]);
            for literal in &literals {
                let literal = try_cast_literal(literal, left.data_type())?;
                acc = or(&acc, &eq(&left, literal.as_ref())?)?
            }

            Ok(acc)
        }))
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        let source = self.bound_reference(reference)?;
        let literals: Vec<_> = literals
            .iter()
            .map(|lit| get_arrow_datum(lit).unwrap())
            .collect();

        Ok(Box::new(move |batch| {
            // update this if arrow ever adds a native not_in kernel
            let left = source.column(&batch)?;
            let mut acc = BooleanArray::from(vec![true; batch.num_rows()]);
            for literal in &literals {
                let literal = try_cast_literal(literal, left.data_type())?;
                acc = and(&acc, &neq(&left, literal.as_ref())?)?
            }

            Ok(acc)
        }))
    }
}

/// The Arrow type of an array that the Parquet reader reads may not match the exact Arrow type
/// that Iceberg uses for literals - but they are effectively the same logical type,
/// i.e. LargeUtf8 and Utf8 or Utf8View and Utf8 or Utf8View and LargeUtf8.
///
/// The Arrow compute kernels that we use must match the type exactly, so first cast the literal
/// into the type of the batch we read from Parquet before sending it to the compute kernel.
/// This fails if the cast would change the value. See [`is_narrower`] for the types that need a
/// cast of the column instead.
fn try_cast_literal(
    literal: &Arc<dyn ArrowDatum + Send + Sync>,
    column_type: &DataType,
) -> std::result::Result<Arc<dyn ArrowDatum + Send + Sync>, ArrowError> {
    let literal_array = literal.get().0;

    // No cast required
    if literal_array.data_type() == column_type {
        return Ok(Arc::clone(literal));
    }

    let cast_literal = cast_exact(literal_array, column_type)?;
    if cast_exact(&cast_literal, literal_array.data_type())?.as_ref() != literal_array {
        return Err(ArrowError::CastError(format!(
            "{column_type} cannot represent the {} value of a filter",
            literal_array.data_type()
        )));
    }
    Ok(Arc::new(Scalar::new(cast_literal)))
}

/// Whether the values of a file have to be cast to the type of the column before a comparison,
/// because the type of the file cannot represent every value of a filter. These are the type
/// promotions of Iceberg, and files with timestamps in milliseconds.
fn is_narrower(file_type: &DataType, column_type: &DataType) -> bool {
    use DataType::*;
    match (file_type, column_type) {
        (Int32, Int64) | (Float32, Float64) | (Date32, Timestamp(_, None)) => true,
        (Decimal128(file_precision, file_scale), Decimal128(precision, scale)) => {
            file_precision < precision && file_scale == scale
        }
        (Timestamp(TimeUnit::Millisecond, _), Timestamp(unit, _)) => *unit != TimeUnit::Millisecond,
        _ => false,
    }
}

/// Casts values, and fails instead of returning null for a value that does not fit.
fn cast_exact(
    array: &dyn Array,
    data_type: &DataType,
) -> std::result::Result<ArrayRef, ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, data_type, &options)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use arrow_array::{
        Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Int32Array,
        RecordBatch,
    };
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use super::{CollectFieldIdVisitor, PredicateConverter, cast_exact, try_cast_literal};
    use crate::arrow::{get_arrow_datum, type_to_arrow_type};
    use crate::expr::visitors::bound_predicate_visitor::visit;
    use crate::expr::{Bind, Predicate, Reference};
    use crate::spec::{
        Datum, NestedField, PrimitiveLiteral, PrimitiveType, Schema, SchemaRef, Type,
    };

    fn table_schema_simple() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_identifier_field_ids(vec![2])
                .with_fields(vec![
                    NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
                    NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
                    NestedField::optional(4, "qux", Type::Primitive(PrimitiveType::Float)).into(),
                ])
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn test_collect_field_id() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux").is_null();
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);

        assert_eq!(visitor.field_ids, expected);
    }

    #[test]
    fn test_collect_field_id_with_and() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux")
            .is_null()
            .and(Reference::new("baz").is_null());
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);
        expected.insert(3);

        assert_eq!(visitor.field_ids, expected);
    }

    #[test]
    fn test_collect_field_id_with_or() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux")
            .is_null()
            .or(Reference::new("baz").is_null());
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);
        expected.insert(3);

        assert_eq!(visitor.field_ids, expected);
    }

    fn apply_predicate_to_batch(
        predicate: Predicate,
        schema: SchemaRef,
        batch: RecordBatch,
    ) -> BooleanArray {
        let bound = predicate.bind(schema, true).unwrap();

        // Build a trivial Parquet schema with one float column at field id 4
        let message_type = "
            message schema {
              optional float qux = 4;
            }
        ";
        let parquet_type = parse_message_type(message_type).expect("parse schema");
        let parquet_schema = SchemaDescriptor::new(Arc::new(parquet_type));

        let column_map = HashMap::from([(4i32, 0usize)]);
        let column_indices = vec![0usize];

        let mut converter = PredicateConverter {
            parquet_schema: &parquet_schema,
            column_map: &column_map,
            column_indices: &column_indices,
        };

        let mut predicate_fn = visit(&mut converter, &bound).unwrap();
        predicate_fn(batch).unwrap()
    }

    #[test]
    fn test_predicate_converter_nan() {
        let schema = table_schema_simple();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "qux",
            DataType::Float32,
            true,
        )]));
        let values = vec![Some(1.0f32), Some(f32::NAN), None, Some(0.0f32)];

        // is_nan: non-null-propagating per Java's implementation - NULL → false
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Float32Array::from(
            values.clone(),
        ))])
        .unwrap();
        let result =
            apply_predicate_to_batch(Reference::new("qux").is_nan(), schema.clone(), batch);
        assert_eq!(
            [
                result.value(0),
                result.value(1),
                result.value(2),
                result.value(3)
            ],
            [false, true, false, false]
        );
        assert!(!result.is_null(2));

        // not_nan: non-null-propagating per Java's implementation - NULL → true
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Float32Array::from(values))]).unwrap();
        let result = apply_predicate_to_batch(Reference::new("qux").is_not_nan(), schema, batch);
        assert_eq!(
            [
                result.value(0),
                result.value(1),
                result.value(2),
                result.value(3)
            ],
            [true, false, true, true]
        );
        assert!(!result.is_null(2));
    }

    /// A file that was written before a type promotion must give the same result as a file with
    /// the promoted type.
    #[test]
    fn test_promoted_column() {
        let schema_of = |data_type: &PrimitiveType| -> SchemaRef {
            let field = NestedField::optional(1, "a", Type::Primitive(data_type.clone()));
            Arc::new(
                Schema::builder()
                    .with_fields([Arc::new(field)])
                    .build()
                    .unwrap(),
            )
        };
        let evaluate = |column: &ArrayRef, schema: &SchemaRef, predicate: &Predicate| {
            // The converter only needs to know that the column is at the top level.
            let message = parse_message_type("message schema { optional int32 a = 1; }").unwrap();
            let bound = predicate.bind(schema.clone(), true).unwrap();
            let mut converter = PredicateConverter {
                parquet_schema: &SchemaDescriptor::new(Arc::new(message)),
                column_map: &HashMap::from([(1, 0)]),
                column_indices: &vec![0],
            };
            let batch = RecordBatch::try_from_iter([("a", column.clone())]).unwrap();
            visit(&mut converter, &bound).unwrap()(batch).unwrap()
        };
        let decimal = |value, precision| {
            Datum::new(
                PrimitiveType::Decimal {
                    precision,
                    scale: 2,
                },
                PrimitiveLiteral::Int128(value),
            )
        };
        let day = 86_400_000_000i64;

        // The values of the file, and values of the promoted type. The first one is in the file,
        // the second one is not in the file but the old type has it, and the old type cannot
        // represent the others.
        let cases: Vec<(ArrayRef, Vec<Datum>)> = vec![
            (
                Arc::new(Int32Array::from(vec![Some(10), None, Some(20)])),
                vec![
                    Datum::long(10),
                    Datum::long(15),
                    Datum::long(3_000_000_000i64),
                    Datum::long(-3_000_000_000i64),
                ],
            ),
            (
                Arc::new(Float32Array::from(vec![
                    Some(0.1),
                    None,
                    Some(0.5),
                    Some(f32::NAN),
                    Some(f32::INFINITY),
                ])),
                vec![
                    Datum::double(0.5),
                    Datum::double(0.25),
                    Datum::double(0.1),
                    Datum::double(1e300),
                ],
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![Some(1000), None, Some(2000)])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
                vec![
                    decimal(1000, 18),
                    decimal(1500, 18),
                    decimal(10_000_000_000, 18),
                    decimal(-10_000_000_000, 18),
                ],
            ),
            (
                Arc::new(Date32Array::from(vec![Some(1), None, Some(3)])),
                vec![
                    Datum::timestamp_micros(day),
                    Datum::timestamp_micros(2 * day),
                    Datum::timestamp_micros(day + 1),
                    Datum::timestamp_micros(day - 1),
                ],
            ),
        ];
        let a = || Reference::new("a");
        for (old, values) in cases {
            let schema = schema_of(values[0].data_type());
            let new_type = type_to_arrow_type(&Type::Primitive(values[0].data_type().clone()));
            let new = cast_exact(&old, &new_type.unwrap()).unwrap();
            let mut predicates = vec![
                a().is_null(),
                a().is_not_null(),
                a().is_in(values.clone()),
                a().is_not_in(values.clone()),
            ];
            if matches!(values[0].data_type(), PrimitiveType::Double) {
                predicates.extend([a().is_nan(), a().is_not_nan()]);
            }
            for value in values {
                predicates.extend([
                    a().less_than(value.clone()),
                    a().less_than_or_equal_to(value.clone()),
                    a().greater_than(value.clone()),
                    a().greater_than_or_equal_to(value.clone()),
                    a().equal_to(value.clone()),
                    a().not_equal_to(value),
                ]);
            }
            for predicate in predicates {
                for predicate in [predicate.clone(), !predicate] {
                    let expected = evaluate(&new, &schema, &predicate);
                    // The row with the null is the only one without a result.
                    assert!(expected.null_count() <= 1, "{predicate}");
                    assert_eq!(evaluate(&old, &schema, &predicate), expected, "{predicate}");
                }
            }
        }
    }

    #[test]
    fn test_cast_literal_does_not_change_the_value() {
        let literal = get_arrow_datum(&Datum::long(3_000_000_000i64)).unwrap();
        assert!(try_cast_literal(&literal, &DataType::Int32).is_err());
        let literal = get_arrow_datum(&Datum::double(0.1)).unwrap();
        assert!(try_cast_literal(&literal, &DataType::Float32).is_err());
        let literal = get_arrow_datum(&Datum::string("a")).unwrap();
        for data_type in [DataType::LargeUtf8, DataType::Utf8View] {
            assert!(try_cast_literal(&literal, &data_type).is_ok());
        }
    }
}
