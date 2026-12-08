use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::from_datafusion;
use crate::expr::parse_sql_expr;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Filter;

impl PluginCommand for Filter {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df filter"
    }

    fn description(&self) -> &str {
        "Keep rows matching a SQL predicate."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "predicate",
                SyntaxShape::String,
                "SQL boolean expression, e.g. \"amount > 1000\"",
            )
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: r#"[[a b]; [1 2] [3 4]] | df filter "a > 1" | df collect"#,
            description: "Filter rows with a SQL predicate",
            result: Some(test_table(
                &["a", "b"],
                vec![vec![Value::test_int(3), Value::test_int(4)]],
            )),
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
        let predicate: String = call.req(0)?;
        let df = resolve_df(plugin, input, span)?;
        let expr = parse_sql_expr(&df, &predicate, span)?;
        let out = df.filter(expr).map_err(|e| from_datafusion(e, span))?;
        Ok(PipelineData::value(
            NuDataFrame::new(out).cache_and_to_value(plugin, engine, span)?,
            None,
        ))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&Filter)
    }
}
