use crate::commands::test_table;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::{from_datafusion, shell};
use crate::expr::parse_sql_expr;
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct WithColumn;

impl PluginCommand for WithColumn {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df with-column"
    }

    fn description(&self) -> &str {
        "Add or replace a column using a SQL expression."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "expr",
                SyntaxShape::String,
                "SQL expression, optionally `expr as name`",
            )
            .named(
                "as",
                SyntaxShape::String,
                "Column name if the expression has no alias",
                Some('a'),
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
            example: r#"[[a b]; [1 2]] | df with-column "a + b" --as sum | df collect"#,
            description: "Add a computed column",
            result: Some(test_table(
                &["a", "b", "sum"],
                vec![vec![
                    Value::test_int(1),
                    Value::test_int(2),
                    Value::test_int(3),
                ]],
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
        let expr_sql: String = call.req(0)?;
        let df = resolve_df(plugin, input, span)?;
        let (name, fragment) = split_as(&expr_sql, call.get_flag::<String>("as")?, span)?;
        let expr = parse_sql_expr(&df, &fragment, span)?;
        let out = df
            .with_column(&name, expr)
            .map_err(|e| from_datafusion(e, span))?;
        Ok(PipelineData::value(
            NuDataFrame::new(out).cache_and_to_value(plugin, engine, span)?,
            None,
        ))
    }
}

fn split_as(
    expr_sql: &str,
    flag_name: Option<String>,
    span: nu_protocol::Span,
) -> Result<(String, String), nu_protocol::ShellError> {
    if let Some(name) = flag_name {
        return Ok((name, expr_sql.to_string()));
    }
    let lower = expr_sql.to_ascii_lowercase();
    if let Some(idx) = lower.rfind(" as ") {
        let fragment = expr_sql[..idx].trim().to_string();
        let name = expr_sql[idx + 4..].trim().to_string();
        if name.is_empty() || fragment.is_empty() {
            return Err(shell(
                span,
                "invalid with-column expression",
                "use `expr as name` or `--as name`",
            ));
        }
        return Ok((name, fragment));
    }
    Err(shell(
        span,
        "missing column name",
        "pass --as <name> or write `expr as name`",
    ))
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&WithColumn)
    }
}
