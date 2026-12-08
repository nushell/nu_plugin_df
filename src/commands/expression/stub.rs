use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Type, Value};

use crate::commands::category;
use crate::plugin::DfPlugin;

pub struct ExprCmd;

impl PluginCommand for ExprCmd {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr"
    }

    fn description(&self) -> &str {
        "Build DataFusion expressions."
    }

    fn extra_description(&self) -> &str {
        r#"Use a subcommand. `df expr` by itself only prints this help.

Expressions (custom type `datafusion_expression`) are lazy, unresolved DataFusion logical expressions.
Column references are not checked against any schema until the expression is applied to a dataframe.
Printing an expression shows its SQL-like text, e.g. `a > Int64(1)`.

Operators build expressions when the expression is on the left:
`== != < > <= >= + - * / mod and or =~ !~`, e.g. `(df expr col a) > 1`.
A plain value on the right is a literal. For membership use `df expr is-in`
(Nushell evaluates `in` / `not-in` itself)."#
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .input_output_type(Type::Nothing, Type::String)
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "df expr --help",
            description: "List the expression commands",
            result: None,
        }]
    }

    fn search_terms(&self) -> Vec<&str> {
        vec!["expression", "datafusion"]
    }

    fn run(
        &self,
        _plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        _input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        Ok(PipelineData::value(
            Value::string(engine.get_help()?, call.head),
            None,
        ))
    }
}
