use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::from_datafusion;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Rename;

impl PluginCommand for Rename {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df rename"
    }

    fn description(&self) -> &str {
        "Rename columns. Pass a record of {old: new} pairs."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "mapping",
                SyntaxShape::Record(vec![].into()),
                "Record of old names to new names",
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
            example: "[[a b]; [1 2]] | df rename {a: x} | df collect",
            description: "Rename column a to x",
            result: Some(test_table(
                &["x", "b"],
                vec![vec![Value::test_int(1), Value::test_int(2)]],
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
        let mapping: Value = call.req(0)?;
        let rec = mapping.as_record()?;
        let mut df = resolve_df(plugin, input, span)?;
        for (old, new_val) in rec.iter() {
            let new = new_val.as_str()?;
            df = df
                .with_column_renamed(old, new)
                .map_err(|e| from_datafusion(e, span))?;
        }
        if rec.is_empty() {
            return Err(LabeledError::new("empty mapping")
                .with_label("pass at least one old: new pair", span));
        }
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
        test_df_plugin_command(&Rename)
    }
}
