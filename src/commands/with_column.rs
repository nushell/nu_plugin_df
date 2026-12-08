use datafusion::logical_expr::Expr;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::exprs_from_values;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct WithColumn;

impl PluginCommand for WithColumn {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df with-column"
    }

    fn description(&self) -> &str {
        "Add or replace columns computed from expressions."
    }

    fn extra_description(&self) -> &str {
        "Each expression's column is named by its `df expr alias`; without an alias the expression's own name (e.g. `a + b`) is used. A name that already exists replaces that column."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest(
                "exprs",
                SyntaxShape::Any,
                "Expressions to add, usually aliased (lists are flattened)",
            )
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![
            Example {
                example: "[[a b]; [1 2]] | df with-column ((df expr col a) + (df expr col b) | df expr alias sum) | df collect",
                description: "Add a computed column",
                result: Some(test_table(
                    &["a", "b", "sum"],
                    vec![vec![
                        Value::test_int(1),
                        Value::test_int(2),
                        Value::test_int(3),
                    ]],
                )),
            },
            Example {
                example: "[[a b]; [1 2]] | df with-column ((df expr col a) * 10 | df expr alias a) ((df expr col b) > 1 | df expr alias big) | df collect",
                description: "Replace a column and add another",
                result: Some(test_table(
                    &["a", "b", "big"],
                    vec![vec![
                        Value::test_int(10),
                        Value::test_int(2),
                        Value::test_bool(true),
                    ]],
                )),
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
        let exprs = exprs_from_values(plugin, call.rest(0)?)?;
        let mut df = resolve_df(plugin, input, span)?;
        for expr in exprs {
            let (name, expr) = named(expr);
            df = df
                .with_column(&name, expr)
                .map_err(|e| from_datafusion(e, span))?;
        }
        Ok(PipelineData::value(
            NuDataFrame::new(df).cache_and_to_value(plugin, engine, span)?,
            None,
        ))
    }
}

/// Split an expression into its output column name and the unaliased expression.
fn named(expr: Expr) -> (String, Expr) {
    match expr {
        Expr::Alias(alias) => (alias.name, *alias.expr),
        other => {
            let name = other.schema_name().to_string();
            (name, other)
        }
    }
}

#[cfg(test)]
mod test {
    use datafusion::prelude::{col, lit};

    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&WithColumn)
    }

    #[test]
    fn alias_names_the_column() {
        assert_eq!(
            named((col("a") + lit(1)).alias("b")),
            ("b".to_string(), col("a") + lit(1))
        );
    }

    #[test]
    fn unaliased_uses_schema_name() {
        let (name, _) = named(col("a") + col("b"));
        assert_eq!(name, "a + b");
    }
}
