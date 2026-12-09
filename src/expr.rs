//! Turning Nushell values into DataFusion expressions.
//!
//! Two contexts, two rules for plain values:
//! * **Command arguments** ([`expr_from_value`]): a string is a *column name*.
//! * **Operator operands** ([`operand_to_expr`]): a string is a *literal*,
//!   so `(df expr col name) == "x"` compares against the text `x`.

use datafusion::common::Column;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator as DfOperator};
use datafusion::prelude::lit;
use datafusion::scalar::ScalarValue;
use nu_protocol::ast::{Boolean, Comparison, Math, Operator};
use nu_protocol::{LabeledError, Span, Spanned, Value};

use crate::convert::datetime_to_nanos;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuExpression};

/// A command argument as an expression: an expression value is used as is,
/// a string is an (unqualified) column name.
pub fn expr_from_value(plugin: &DfPlugin, value: &Value) -> Result<Expr, LabeledError> {
    match value {
        Value::Custom { .. } => Ok(NuExpression::try_from_value(plugin, value)?.into_expr()),
        Value::String { val, .. } => Ok(Expr::Column(Column::new_unqualified(val.clone()))),
        other => Err(
            LabeledError::new("expected an expression or column name").with_label(
                format!(
                    "got {}; build one with `df expr col`, `df expr lit` or `df expr sql`",
                    other.get_type()
                ),
                other.span(),
            ),
        ),
    }
}

/// Like [`expr_from_value`] for rest/list arguments. Lists are flattened, so
/// `df select a b` and `df select [a b]` are the same.
pub fn exprs_from_values(plugin: &DfPlugin, values: Vec<Value>) -> Result<Vec<Expr>, LabeledError> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::List { vals, .. } => out.extend(exprs_from_values(plugin, vals.into_owned())?),
            other => out.push(expr_from_value(plugin, &other)?),
        }
    }
    Ok(out)
}

/// An operator operand: an expression value is used as is, anything else
/// becomes a literal.
pub fn operand_to_expr(plugin: &DfPlugin, value: &Value) -> Result<Expr, LabeledError> {
    match value {
        Value::Custom { .. } => Ok(NuExpression::try_from_value(plugin, value)?.into_expr()),
        other => Ok(lit(value_to_scalar(other)?)),
    }
}

/// Apply a Nushell operator with an expression on the left.
pub fn apply_operator(
    plugin: &DfPlugin,
    left: Expr,
    operator: Spanned<Operator>,
    right: &Value,
) -> Result<Expr, LabeledError> {
    let binary = |op: DfOperator| -> Result<Expr, LabeledError> {
        let right = operand_to_expr(plugin, right)?;
        Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left.clone()),
            op,
            Box::new(right),
        )))
    };
    match operator.item {
        Operator::Comparison(Comparison::Equal) => binary(DfOperator::Eq),
        Operator::Comparison(Comparison::NotEqual) => binary(DfOperator::NotEq),
        Operator::Comparison(Comparison::LessThan) => binary(DfOperator::Lt),
        Operator::Comparison(Comparison::GreaterThan) => binary(DfOperator::Gt),
        Operator::Comparison(Comparison::LessThanOrEqual) => binary(DfOperator::LtEq),
        Operator::Comparison(Comparison::GreaterThanOrEqual) => binary(DfOperator::GtEq),
        Operator::Comparison(Comparison::RegexMatch) => binary(DfOperator::RegexMatch),
        Operator::Comparison(Comparison::NotRegexMatch) => binary(DfOperator::RegexNotMatch),
        Operator::Math(Math::Add) => binary(DfOperator::Plus),
        Operator::Math(Math::Subtract) => binary(DfOperator::Minus),
        Operator::Math(Math::Multiply) => binary(DfOperator::Multiply),
        Operator::Math(Math::Divide) => binary(DfOperator::Divide),
        Operator::Math(Math::Modulo) => binary(DfOperator::Modulo),
        Operator::Boolean(Boolean::And) => binary(DfOperator::And),
        Operator::Boolean(Boolean::Or) => binary(DfOperator::Or),
        // `in` / `not-in` never reach the plugin: Nushell evaluates them
        // itself. Membership is `df expr is-in`.
        other => Err(unsupported_operator(other, operator.span)),
    }
}

fn unsupported_operator(op: Operator, span: Span) -> LabeledError {
    LabeledError::new("unsupported operator").with_label(
        format!("`{op}` is not supported for DataFusion expressions"),
        span,
    )
}

/// Convert a Nushell value to a DataFusion scalar.
pub fn value_to_scalar(value: &Value) -> Result<ScalarValue, LabeledError> {
    Ok(match value {
        Value::Int { val, .. } => ScalarValue::Int64(Some(*val)),
        Value::Float { val, .. } => ScalarValue::Float64(Some(*val)),
        Value::String { val, .. } => ScalarValue::Utf8(Some(val.clone())),
        Value::Bool { val, .. } => ScalarValue::Boolean(Some(*val)),
        Value::Nothing { .. } => ScalarValue::Null,
        Value::Filesize { val, .. } => ScalarValue::Int64(Some(val.get())),
        Value::Duration { val, .. } => ScalarValue::DurationNanosecond(Some(*val)),
        Value::Date { val, .. } => {
            ScalarValue::TimestampNanosecond(Some(datetime_to_nanos(val)), None)
        }
        Value::Binary { val, .. } => ScalarValue::Binary(Some(val.to_vec())),
        other => {
            return Err(LabeledError::new("unsupported literal").with_label(
                format!("{} cannot be a literal", other.get_type()),
                other.span(),
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use datafusion::prelude::col;
    use nu_protocol::{Filesize, IntoSpanned, record};

    use super::*;
    use crate::cache::Cacheable;
    use crate::test::TestEngine;

    fn s() -> Span {
        Span::test_data()
    }

    fn plugin() -> DfPlugin {
        DfPlugin::new_test_mode().expect("plugin")
    }

    /// An expression custom value the plugin can resolve.
    fn expr_value(plugin: &DfPlugin, expr: Expr) -> Value {
        let nu = NuExpression::new(expr);
        plugin
            .cache
            .insert(&TestEngine, *nu.cache_id(), nu.to_cache_value(), s())
            .expect("insert");
        // Drop the carried object so lookup goes through the cache, as it
        // does for values that come back from Nushell.
        let mut cv = nu.custom_value();
        cv.expression = None;
        Value::custom(Box::new(cv), s())
    }

    fn op(o: Operator) -> Spanned<Operator> {
        o.into_spanned(s())
    }

    #[test]
    fn string_argument_is_unsplit_column() {
        let expr = expr_from_value(&plugin(), &Value::test_string("a.b")).expect("expr");
        assert_eq!(expr, Expr::Column(Column::new_unqualified("a.b")));
    }

    #[test]
    fn expression_argument_passes_through() {
        let plugin = plugin();
        let value = expr_value(&plugin, col("a").gt(lit(1)));
        assert_eq!(
            expr_from_value(&plugin, &value).expect("expr"),
            col("a").gt(lit(1))
        );
    }

    #[test]
    fn other_argument_is_error() {
        assert!(expr_from_value(&plugin(), &Value::test_int(1)).is_err());
    }

    #[test]
    fn lists_are_flattened() {
        let values = vec![
            Value::test_string("a"),
            Value::test_list(vec![Value::test_string("b"), Value::test_string("c")]),
        ];
        let exprs = exprs_from_values(&plugin(), values).expect("exprs");
        assert_eq!(exprs, vec![col("a"), col("b"), col("c")]);
    }

    #[test]
    fn comparison_and_math_operators() {
        let plugin = plugin();
        let cases = vec![
            (
                Operator::Comparison(Comparison::Equal),
                col("a").eq(lit(1i64)),
            ),
            (
                Operator::Comparison(Comparison::NotEqual),
                col("a").not_eq(lit(1i64)),
            ),
            (
                Operator::Comparison(Comparison::LessThan),
                col("a").lt(lit(1i64)),
            ),
            (
                Operator::Comparison(Comparison::GreaterThan),
                col("a").gt(lit(1i64)),
            ),
            (
                Operator::Comparison(Comparison::LessThanOrEqual),
                col("a").lt_eq(lit(1i64)),
            ),
            (
                Operator::Comparison(Comparison::GreaterThanOrEqual),
                col("a").gt_eq(lit(1i64)),
            ),
            (Operator::Math(Math::Add), col("a") + lit(1i64)),
            (Operator::Math(Math::Subtract), col("a") - lit(1i64)),
            (Operator::Math(Math::Multiply), col("a") * lit(1i64)),
            (Operator::Math(Math::Divide), col("a") / lit(1i64)),
            (Operator::Math(Math::Modulo), col("a") % lit(1i64)),
        ];
        for (o, expected) in cases {
            let got = apply_operator(&plugin, col("a"), op(o), &Value::test_int(1)).expect("op");
            assert_eq!(got, expected, "{o}");
        }
    }

    #[test]
    fn boolean_operators_take_expressions() {
        let plugin = plugin();
        let right = expr_value(&plugin, col("b"));
        let got = apply_operator(
            &plugin,
            col("a"),
            op(Operator::Boolean(Boolean::And)),
            &right,
        )
        .expect("and");
        assert_eq!(got, col("a").and(col("b")));
    }

    #[test]
    fn string_operand_is_literal() {
        let got = apply_operator(
            &plugin(),
            col("name"),
            op(Operator::Comparison(Comparison::Equal)),
            &Value::test_string("x"),
        )
        .expect("eq");
        assert_eq!(got, col("name").eq(lit("x")));
    }

    #[test]
    fn unsupported_operator_errors() {
        let got = apply_operator(
            &plugin(),
            col("a"),
            op(Operator::Math(Math::Pow)),
            &Value::test_int(2),
        );
        assert!(got.is_err());
    }

    #[test]
    fn scalar_conversions() {
        let date = DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z").expect("date");
        let cases = vec![
            (Value::test_int(5), ScalarValue::Int64(Some(5))),
            (Value::test_float(1.5), ScalarValue::Float64(Some(1.5))),
            (
                Value::test_string("hi"),
                ScalarValue::Utf8(Some("hi".into())),
            ),
            (Value::test_bool(true), ScalarValue::Boolean(Some(true))),
            (Value::test_nothing(), ScalarValue::Null),
            (
                Value::test_filesize(Filesize::new(1024)),
                ScalarValue::Int64(Some(1024)),
            ),
            (
                Value::test_duration(7),
                ScalarValue::DurationNanosecond(Some(7)),
            ),
            (
                Value::test_date(date),
                ScalarValue::TimestampNanosecond(date.timestamp_nanos_opt(), None),
            ),
            (
                Value::test_binary(vec![1u8, 2]),
                ScalarValue::Binary(Some(vec![1, 2])),
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(value_to_scalar(&value).expect("convert"), expected);
        }
    }

    #[test]
    fn record_is_not_a_literal() {
        let value = Value::test_record(record! { "a" => Value::test_int(1) });
        assert!(value_to_scalar(&value).is_err());
    }
}
