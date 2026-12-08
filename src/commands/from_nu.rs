use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Type, Value};

use crate::commands::category;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct FromNu;

impl PluginCommand for FromNu {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df from-nu"
    }

    fn description(&self) -> &str {
        "Convert a Nu table, record, or list into a dataframe."
    }

    fn extra_description(&self) -> &str {
        "Most `df` commands already convert Nu tables automatically. Use this when you want an explicit conversion."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .input_output_type(Type::Any, NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "[[a b]; [1 2] [3 4]] | df from-nu | df collect",
            description: "Convert a table to a dataframe and back",
            result: Some(test_table(
                &["a", "b"],
                vec![
                    vec![Value::test_int(1), Value::test_int(2)],
                    vec![Value::test_int(3), Value::test_int(4)],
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
        let df = resolve_df(plugin, input, span)?;
        Ok(PipelineData::value(
            NuDataFrame::new(df).cache_and_to_value(plugin, engine, span)?,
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
        test_df_plugin_command(&FromNu)
    }
}
