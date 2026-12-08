use datafusion::prelude::lit;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::expr::value_to_scalar;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprLit)
    }
}
