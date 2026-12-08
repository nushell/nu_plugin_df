use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::session::{ThisGuard, inject_from_this};
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Sql;

impl PluginCommand for Sql {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df sql"
    }

    fn description(&self) -> &str {
        "Run SQL against the session catalog. A piped dataframe is table `this`."
    }

    fn extra_description(&self) -> &str {
        r#"If a dataframe is piped in, it is registered as `this` for this call only (unless you already registered that name). FROM-less queries get `FROM this` appended.

Registered tables (see `df tables`) are visible to every `df sql` call in this plugin process."#
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("query", SyntaxShape::String, "SQL query")
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::Nothing, NuDataFusionType::DataFrame.nu_type())
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: r#"[[a b]; [1 2] [3 4]] | df sql "select a, b from this where a > 1" | df collect"#,
            description: "SQL filter on a piped table",
            result: Some(test_table(
                &["a", "b"],
                vec![vec![Value::test_int(3), Value::test_int(4)]],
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
        let query: String = call.req(0)?;
        let guard = match input {
            PipelineData::Empty => None,
            other => {
                let df = resolve_df(plugin, other, span)?;
                Some(ThisGuard::bind(&plugin.ctx, &plugin.catalog, df, span)?)
            }
        };
        let sql = if guard.is_some() {
            inject_from_this(&query)
        } else {
            query
        };
        let result = plugin.block_on(plugin.ctx.sql(&sql), span);
        if let Some(g) = guard {
            g.unbind(&plugin.ctx);
        }
        let out = result?;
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
        test_df_plugin_command(&Sql)
    }
}
