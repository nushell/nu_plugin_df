use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::exprs_from_values;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Distinct;

impl PluginCommand for Distinct {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df distinct"
    }

    fn description(&self) -> &str {
        "Drop duplicate rows, optionally considering only some columns."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest(
                "exprs",
                SyntaxShape::Any,
                "Column names or expressions that define uniqueness (default: all columns)",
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
                example: "[[a]; [1] [1] [2]] | df distinct | df sort a | df collect",
                description: "Drop duplicate rows",
                result: Some(test_table(
                    &["a"],
                    vec![vec![Value::test_int(1)], vec![Value::test_int(2)]],
                )),
            },
            Example {
                example: "[[a b]; [1 x] [2 x] [3 y]] | df distinct b | df select b | df sort b | df collect",
                description: "Keep one row per distinct value of b",
                result: Some(test_table(
                    &["b"],
                    vec![vec![Value::test_string("x")], vec![Value::test_string("y")]],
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
        let out = if exprs.is_empty() {
            df.distinct().map_err(|e| from_datafusion(e, span))?
        } else {
            df.distinct_on(exprs.clone(), exprs, None)
                .map_err(|e| from_datafusion(e, span))?
        };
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
        test_df_plugin_command(&Distinct)
    }
}
