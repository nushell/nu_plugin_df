use datafusion::prelude::lit;
use datafusion::scalar::ScalarValue;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{
    Example, LabeledError, PipelineData, ShellError, Signature, Span, SyntaxShape, Type, Value,
};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::convert::datetime_to_nanos;
use crate::error::shell;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

pub struct ExprLit;

impl PluginCommand for ExprLit {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr lit"
    }

    fn description(&self) -> &str {
        "Create a literal expression from a Nushell value."
    }

    fn extra_description(&self) -> &str {
        "Supported types: int, float, string, bool, nothing (null), filesize (bytes as int), duration, date (timestamp, ns) and binary."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("value", SyntaxShape::Any, "Value to turn into a literal")
            .input_output_type(Type::Nothing, NuDataFusionType::Expression.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![
            Example {
                example: "df expr lit 5",
                description: "An integer literal",
                result: Some(NuExpression::new(lit(5i64)).into_value(Span::test_data())),
            },
            Example {
                example: "df expr lit 'hello'",
                description: "A string literal",
                result: Some(NuExpression::new(lit("hello")).into_value(Span::test_data())),
            },
        ]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        _input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let value: Value = call.req(0)?;
        let scalar = value_to_scalar(&value)?;
        expr_output(plugin, engine, lit(scalar), span)
    }
}

/// Convert a Nushell value to a DataFusion scalar.
pub(crate) fn value_to_scalar(value: &Value) -> Result<ScalarValue, ShellError> {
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
            return Err(shell(
                other.span(),
                "unsupported literal",
                format!("{} cannot be a literal", other.get_type()),
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use nu_protocol::{Filesize, record};

    use nu_protocol::Span;

    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprLit)
    }

    fn s() -> Span {
        Span::test_data()
    }

    #[test]
    fn scalar_conversions() {
        let date = DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z").expect("date");
        let cases = vec![
            (Value::int(5, s()), ScalarValue::Int64(Some(5))),
            (Value::float(1.5, s()), ScalarValue::Float64(Some(1.5))),
            (
                Value::string("hi", s()),
                ScalarValue::Utf8(Some("hi".into())),
            ),
            (Value::bool(true, s()), ScalarValue::Boolean(Some(true))),
            (Value::nothing(s()), ScalarValue::Null),
            (
                Value::filesize(Filesize::new(1024), s()),
                ScalarValue::Int64(Some(1024)),
            ),
            (
                Value::duration(7, s()),
                ScalarValue::DurationNanosecond(Some(7)),
            ),
            (
                Value::date(date, s()),
                ScalarValue::TimestampNanosecond(Some(date.timestamp_nanos_opt().unwrap()), None),
            ),
            (
                Value::binary(vec![1u8, 2], s()),
                ScalarValue::Binary(Some(vec![1, 2])),
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(value_to_scalar(&value).expect("convert"), expected);
        }
    }

    #[test]
    fn record_is_rejected() {
        let value = Value::record(record! { "a" => Value::int(1, s()) }, s());
        assert!(value_to_scalar(&value).is_err());
    }
}
