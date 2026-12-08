use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::exprs_from_values;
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
        "Project columns or expressions."
    }

    fn extra_description(&self) -> &str {
        "Strings are column names. Name computed columns with `df expr alias`."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest(
                "exprs",
                SyntaxShape::Any,
                "Column names or expressions (lists are flattened)",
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
                example: "[[a b c]; [1 2 3]] | df select c a | df collect",
                description: "Select and reorder columns",
                result: Some(test_table(
                    &["c", "a"],
                    vec![vec![Value::test_int(3), Value::test_int(1)]],
                )),
            },
            Example {
                example: "[[a b]; [1 2] [3 4]] | df select a ((df expr col a) + (df expr col b) | df expr alias sum) | df collect",
                description: "Select a column and a computed expression",
                result: Some(test_table(
                    &["a", "sum"],
                    vec![
                        vec![Value::test_int(1), Value::test_int(3)],
                        vec![Value::test_int(3), Value::test_int(7)],
                    ],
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
        let df = resolve_df(plugin, input, span)?;
        let out = df.select(exprs).map_err(|e| from_datafusion(e, span))?;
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
