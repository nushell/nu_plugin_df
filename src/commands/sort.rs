use crate::commands::test_table;
use datafusion::prelude::col;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::from_datafusion;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Sort;

impl PluginCommand for Sort {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df sort"
    }

    fn description(&self) -> &str {
        "Sort a dataframe by one or more columns."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest("columns", SyntaxShape::String, "Columns to sort by")
            .switch("reverse", "Sort descending", Some('r'))
            .switch("nulls-last", "Place nulls last", None)
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "[[a]; [3] [1] [2]] | df sort a | df collect",
            description: "Sort by column a",
            result: Some(test_table(
                &["a"],
                vec![
                    vec![Value::test_int(1)],
                    vec![Value::test_int(2)],
                    vec![Value::test_int(3)],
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
        let reverse = call.has_flag("reverse")?;
        let nulls_last = call.has_flag("nulls-last")?;
        let df = resolve_df(plugin, input, span)?;
        let exprs = cols
            .iter()
            .map(|c| col(c).sort(!reverse, !nulls_last))
            .collect();
        let out = df.sort(exprs).map_err(|e| from_datafusion(e, span))?;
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
        test_df_plugin_command(&Sort)
    }
}
