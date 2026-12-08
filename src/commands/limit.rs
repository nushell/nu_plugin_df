use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::from_datafusion;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Limit;

impl PluginCommand for Limit {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df limit"
    }

    fn description(&self) -> &str {
        "Keep the first n rows of a dataframe."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("n", SyntaxShape::Int, "Number of rows to keep")
            .named("skip", SyntaxShape::Int, "Rows to skip first", Some('s'))
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "[[a]; [1] [2] [3]] | df limit 2 | df collect",
            description: "Keep the first two rows",
            result: Some(test_table(
                &["a"],
                vec![vec![Value::test_int(1)], vec![Value::test_int(2)]],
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
        let n: i64 = call.req(0)?;
        let skip: i64 = call.get_flag("skip")?.unwrap_or(0);
        let df = resolve_df(plugin, input, span)?;
        let out = df
            .limit(skip as usize, Some(n as usize))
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
        test_df_plugin_command(&Limit)
    }
}
