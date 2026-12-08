use datafusion::prelude::{col, lit};
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span, SyntaxShape, Value};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::expr::operand_to_expr;
use crate::input::resolve_expr;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

pub struct ExprIsIn;

impl PluginCommand for ExprIsIn {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr is-in"
    }

    fn description(&self) -> &str {
        "True where the piped expression equals one of the listed values."
    }

    fn extra_description(&self) -> &str {
        "Nushell evaluates `in` / `not-in` itself, so they cannot build expressions; use this command instead. List items may be values (literals) or expressions."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "values",
                SyntaxShape::List(Box::new(SyntaxShape::Any)),
                "Values to match",
            )
            .switch(
                "not",
                "Negate: true where the value is not in the list",
                Some('n'),
            )
            .input_output_type(
                NuDataFusionType::Expression.nu_type(),
                NuDataFusionType::Expression.nu_type(),
            )
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![
            Example {
                example: "df expr col a | df expr is-in [1 2]",
                description: "a is 1 or 2",
                result: Some(
                    NuExpression::new(col("a").in_list(vec![lit(1i64), lit(2i64)], false))
                        .into_value(Span::test_data()),
                ),
            },
            Example {
                example: "df expr col a | df expr is-in --not [1 2]",
                description: "a is neither 1 nor 2",
                result: Some(
                    NuExpression::new(col("a").in_list(vec![lit(1i64), lit(2i64)], true))
                        .into_value(Span::test_data()),
                ),
            },
        ]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let values: Vec<Value> = call.req(0)?;
        let negated = call.has_flag("not")?;
        let list = values
            .iter()
            .map(|v| operand_to_expr(plugin, v))
            .collect::<Result<Vec<_>, _>>()?;
        let expr = resolve_expr(plugin, input, span)?.into_expr();
        expr_output(plugin, engine, expr.in_list(list, negated), span)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprIsIn)
    }
}
