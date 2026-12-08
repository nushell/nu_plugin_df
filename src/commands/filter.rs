use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::expr_from_value;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Filter;

impl PluginCommand for Filter {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df filter"
    }

    fn description(&self) -> &str {
        "Keep rows matching a boolean expression."
    }

    fn extra_description(&self) -> &str {
        "The predicate is an expression, e.g. `((df expr col a) > 1)`, or the name of a boolean column. Use `df expr sql` to write it in SQL."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "predicate",
                SyntaxShape::Any,
                "Boolean expression or boolean column name",
            )
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        let expected = || {
            test_table(
                &["a", "b"],
                vec![vec![Value::test_int(3), Value::test_int(4)]],
            )
        };
        vec![
            Example {
                example: "[[a b]; [1 2] [3 4]] | df filter ((df expr col a) > 1) | df collect",
                description: "Filter rows with an expression",
                result: Some(expected()),
            },
            Example {
                example: r#"[[a b]; [1 2] [3 4]] | df filter (df expr sql "a > 1 AND b = 4") | df collect"#,
                description: "Filter rows with a SQL predicate",
                result: Some(expected()),
            },
            Example {
                example: "[[a keep]; [1 false] [3 true]] | df filter keep | df collect",
                description: "Filter on a boolean column",
                result: Some(test_table(
                    &["a", "keep"],
                    vec![vec![Value::test_int(3), Value::test_bool(true)]],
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
        let predicate = expr_from_value(plugin, &call.req::<Value>(0)?)?;
        let df = resolve_df(plugin, input, span)?;
        let out = df.filter(predicate).map_err(|e| from_datafusion(e, span))?;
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
        test_df_plugin_command(&Filter)
    }
}
