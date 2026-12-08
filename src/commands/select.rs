use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::from_datafusion;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Select;

impl PluginCommand for Select {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df select"
    }

    fn description(&self) -> &str {
        "Project columns or SQL expressions."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest(
                "columns",
                SyntaxShape::String,
                "Column names or SQL expressions (\"a + 1 as b\")",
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
            example: r#"[[a b]; [1 2] [3 4]] | df select a "a + b as sum" | df collect"#,
            description: "Select a column and a SQL expression",
            result: Some(test_table(
                &["a", "sum"],
                vec![
                    vec![Value::test_int(1), Value::test_int(3)],
                    vec![Value::test_int(3), Value::test_int(7)],
                ],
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
        let cols: Vec<String> = call.rest(0)?;
        let refs: Vec<&str> = cols.iter().map(String::as_str).collect();
        let df = resolve_df(plugin, input, span)?;
        let out = df
            .select_exprs(&refs)
            .map_err(|e| from_datafusion(e, span))?;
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
        test_df_plugin_command(&Select)
    }
}
