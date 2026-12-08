use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Type, Value};

use crate::commands::category;
use crate::convert::collect_to_nu;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::NuDataFusionType;

pub struct Describe;

impl PluginCommand for Describe {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df describe"
    }

    fn description(&self) -> &str {
        "Column statistics (count, nulls, min, max, mean, ...). This scans the data."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .input_output_type(NuDataFusionType::DataFrame.nu_type(), Type::table())
            .input_output_type(Type::table(), Type::table())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "[[a]; [1] [2] [3]] | df describe",
            description: "Describe a numeric column",
            result: Some(test_table(
                &["describe", "a"],
                vec![
                    vec![Value::test_string("count"), Value::test_float(3.0)],
                    vec![Value::test_string("null_count"), Value::test_float(0.0)],
                    vec![Value::test_string("mean"), Value::test_float(2.0)],
                    vec![Value::test_string("std"), Value::test_float(1.0)],
                    vec![Value::test_string("min"), Value::test_float(1.0)],
                    vec![Value::test_string("max"), Value::test_float(3.0)],
                    vec![Value::test_string("median"), Value::test_float(2.0)],
                ],
            )),
        }]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        _engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let df = resolve_df(plugin, input, span)?;
        let described = plugin.block_on(df.describe(), span)?;
        let (value, _) = collect_to_nu(plugin, described, span, None)?;
        Ok(PipelineData::value(value, None))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&Describe)
    }
}
