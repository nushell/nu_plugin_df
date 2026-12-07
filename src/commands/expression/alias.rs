use datafusion::logical_expr::Expr;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::input::resolve_expr;
use crate::plugin::DfPlugin;
use crate::values::NuDataFusionType;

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
            result: None,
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
    use datafusion::prelude::col;

    use super::*;

    #[test]
    fn alias_displays_as() {
        assert_eq!(alias(col("a"), "b".into()).to_string(), "a AS b");
    }
}
