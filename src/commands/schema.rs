use std::sync::Arc;

use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Type, Value};

use crate::commands::category;
use crate::convert::schema_to_nu;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::NuDataFusionType;

pub struct SchemaCmd;

impl PluginCommand for SchemaCmd {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df schema"
    }

    fn description(&self) -> &str {
        "Show column names and Arrow types without collecting rows."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .input_output_type(NuDataFusionType::DataFrame.nu_type(), Type::table())
            .input_output_type(Type::table(), Type::table())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "[[a b]; [1 2]] | df schema",
            description: "Inspect schema of a Nu table via DataFusion",
            result: Some(test_table(
                &["name", "type", "nullable"],
                vec![
                    vec![
                        Value::test_string("a"),
                        Value::test_string("int64"),
                        Value::test_bool(true),
                    ],
                    vec![
                        Value::test_string("b"),
                        Value::test_string("int64"),
                        Value::test_bool(true),
                    ],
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
        let schema = Arc::new(df.schema().as_arrow().clone());
        Ok(PipelineData::value(schema_to_nu(schema, span), None))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&SchemaCmd)
    }
}
