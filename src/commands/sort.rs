use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::exprs_from_values;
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
        "Sort a dataframe by columns or expressions."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .rest(
                "exprs",
                SyntaxShape::Any,
                "Column names or expressions to sort by (lists are flattened)",
            )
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
        let column = |vals: [i64; 3]| {
            test_table(
                &["a"],
                vals.iter().map(|v| vec![Value::test_int(*v)]).collect(),
            )
        };
        vec![
            Example {
                example: "[[a]; [3] [1] [2]] | df sort a | df collect",
                description: "Sort by column a",
                result: Some(column([1, 2, 3])),
            },
            Example {
                example: "[[a]; [3] [1] [2]] | df sort a --reverse | df collect",
                description: "Sort by column a, descending",
                result: Some(column([3, 2, 1])),
            },
            Example {
                example: "[[a]; [3] [1] [2]] | df sort ((df expr col a) mod 3) | df collect",
                description: "Sort by an expression",
                result: Some(column([3, 1, 2])),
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
        let reverse = call.has_flag("reverse")?;
        let nulls_last = call.has_flag("nulls-last")?;
        let df = resolve_df(plugin, input, span)?;
        let sorts = exprs
            .into_iter()
            .map(|e| e.sort(!reverse, !nulls_last))
            .collect();
        let out = df.sort(sorts).map_err(|e| from_datafusion(e, span))?;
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
