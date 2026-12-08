use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::session::register_table;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Register;

impl PluginCommand for Register {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df register"
    }

    fn description(&self) -> &str {
        "Register the piped dataframe as a named catalog table for SQL."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("name", SyntaxShape::String, "Table name")
            .switch(
                "force",
                "Replace an existing table with this name",
                Some('f'),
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
            example: r#"[[a]; [1]] | df register nums; df sql "select * from nums" | df collect"#,
            description: "Register a table and query it",
            result: Some(test_table(&["a"], vec![vec![Value::test_int(1)]])),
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
        let name: String = call.req(0)?;
        let force = call.has_flag("force")?;
        let df = resolve_df(plugin, input, span)?;
        register_table(
            &plugin.ctx,
            &plugin.catalog,
            &name,
            df.clone(),
            None,
            force,
            span,
        )?;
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
        test_df_plugin_command(&Register)
    }
}
