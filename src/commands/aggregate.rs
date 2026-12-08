use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::{category, test_table};
use crate::error::from_datafusion;
use crate::expr::exprs_from_values;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Aggregate;

impl PluginCommand for Aggregate {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df aggregate"
    }

    fn description(&self) -> &str {
        "Group by expressions and compute aggregate expressions."
    }

    fn extra_description(&self) -> &str {
        "Build aggregates with `df expr sum`, `count`, `min`, `max`, `avg`, `median`, or `df expr sql \"…\"`, and name them with `df expr alias`."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .named(
                "group",
                SyntaxShape::Any,
                "Group-by column names or expressions",
                Some('g'),
            )
            .named("agg", SyntaxShape::Any, "Aggregate expressions", Some('a'))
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
                example: "[[g v]; [a 1] [a 2] [b 3]] | df aggregate --group [g] --agg [(df expr col v | df expr sum | df expr alias total)] | df sort g | df collect",
                description: "Sum v grouped by g",
                result: Some(test_table(
                    &["g", "total"],
                    vec![
                        vec![Value::test_string("a"), Value::test_int(3)],
                        vec![Value::test_string("b"), Value::test_int(3)],
                    ],
                )),
            },
            Example {
                example: r#"[[g v]; [a 1] [a 2] [b 3]] | df aggregate --agg [(df expr col v | df expr max | df expr alias hi) (df expr sql "count(*)" | df expr alias n)] | df collect"#,
                description: "Aggregate the whole dataframe",
                result: Some(test_table(
                    &["hi", "n"],
                    vec![vec![Value::test_int(3), Value::test_int(3)]],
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
        let flag = |name: &str| -> Result<Vec<Value>, LabeledError> {
            Ok(call.get_flag::<Value>(name)?.into_iter().collect())
        };
        let group = exprs_from_values(plugin, flag("group")?)?;
        let aggs = exprs_from_values(plugin, flag("agg")?)?;
        let df = resolve_df(plugin, input, span)?;
        let out = df
            .aggregate(group, aggs)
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
        test_df_plugin_command(&Aggregate)
    }
}
