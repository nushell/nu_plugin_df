use datafusion::logical_expr::Expr;
use datafusion::prelude::col;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span, SyntaxShape};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::input::resolve_expr;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

pub struct ExprAlias;

impl PluginCommand for ExprAlias {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr alias"
    }

    fn description(&self) -> &str {
        "Name an expression (`expr AS name`)."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("name", SyntaxShape::String, "Alias for the expression")
            .input_output_type(
                NuDataFusionType::Expression.nu_type(),
                NuDataFusionType::Expression.nu_type(),
            )
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "df expr col a | df expr alias b",
            description: "Rename column `a` to `b`",
            result: Some(NuExpression::new(col("a").alias("b")).into_value(Span::test_data())),
        }]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let name: String = call.req(0)?;
        let expr = resolve_expr(plugin, input, span)?.into_expr();
        expr_output(plugin, engine, alias(expr, name), span)
    }
}

fn alias(expr: Expr, name: String) -> Expr {
    expr.alias(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprAlias)
    }

    #[test]
    fn alias_displays_as() {
        assert_eq!(alias(col("a"), "b".into()).to_string(), "a AS b");
    }
}
