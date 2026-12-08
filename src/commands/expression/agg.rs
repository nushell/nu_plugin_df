use datafusion::functions_aggregate::expr_fn::{avg, count, max, median, min, sum};
use datafusion::logical_expr::Expr;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::input::resolve_expr;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

/// An aggregate constructor: `<expr> | df expr <name>` wraps the piped
/// expression in an aggregate function.
pub struct ExprAgg {
    name: &'static str,
    description: &'static str,
    example: &'static str,
    func: fn(Expr) -> Expr,
}

impl ExprAgg {
    pub fn all() -> Vec<ExprAgg> {
        vec![
            ExprAgg {
                name: "df expr sum",
                description: "Sum of an expression (aggregate).",
                example: "df expr col v | df expr sum",
                func: sum,
            },
            ExprAgg {
                name: "df expr count",
                description: "Count of non-null values of an expression (aggregate).",
                example: "df expr col v | df expr count",
                func: count,
            },
            ExprAgg {
                name: "df expr min",
                description: "Minimum of an expression (aggregate).",
                example: "df expr col v | df expr min",
                func: min,
            },
            ExprAgg {
                name: "df expr max",
                description: "Maximum of an expression (aggregate).",
                example: "df expr col v | df expr max",
                func: max,
            },
            ExprAgg {
                name: "df expr avg",
                description: "Mean of an expression (aggregate).",
                example: "df expr col v | df expr avg",
                func: avg,
            },
            ExprAgg {
                name: "df expr median",
                description: "Median of an expression (aggregate).",
                example: "df expr col v | df expr median",
                func: median,
            },
        ]
    }
}

impl PluginCommand for ExprAgg {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        self.description
    }

    fn extra_description(&self) -> &str {
        "Use the result in `df aggregate --agg`, usually with `df expr alias` to name the output column."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .input_output_type(
                NuDataFusionType::Expression.nu_type(),
                NuDataFusionType::Expression.nu_type(),
            )
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: self.example,
            description: "Aggregate column v",
            result: Some(
                NuExpression::new((self.func)(datafusion::prelude::col("v")))
                    .into_value(Span::test_data()),
            ),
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
        let expr = resolve_expr(plugin, input, span)?.into_expr();
        expr_output(plugin, engine, (self.func)(expr), span)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        for cmd in ExprAgg::all() {
            test_df_plugin_command(&cmd)?;
        }
        Ok(())
    }
}
