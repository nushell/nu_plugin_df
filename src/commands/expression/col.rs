use datafusion::common::Column;
use datafusion::logical_expr::Expr;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span, SyntaxShape, Type};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

pub struct ExprCol;

impl PluginCommand for ExprCol {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr col"
    }

    fn description(&self) -> &str {
        "Create a column reference expression."
    }

    fn extra_description(&self) -> &str {
        "The name is used verbatim: `a.b` refers to a column literally named `a.b`. Use --relation to qualify the column with a table name."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("name", SyntaxShape::String, "Column name")
            .named(
                "relation",
                SyntaxShape::String,
                "Table name to qualify the column with",
                Some('r'),
            )
            .input_output_type(Type::Nothing, NuDataFusionType::Expression.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![
            Example {
                example: "df expr col amount",
                description: "Reference the column `amount`",
                result: Some(
                    NuExpression::new(make_col("amount".into(), None))
                        .into_value(Span::test_data()),
                ),
            },
            Example {
                example: "df expr col id --relation orders",
                description: "Reference `orders.id`",
                result: Some(
                    NuExpression::new(make_col("id".into(), Some("orders".into())))
                        .into_value(Span::test_data()),
                ),
            },
        ]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        _input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let name: String = call.req(0)?;
        let relation: Option<String> = call.get_flag("relation")?;
        expr_output(plugin, engine, make_col(name, relation), call.head)
    }
}

fn make_col(name: String, relation: Option<String>) -> Expr {
    match relation {
        Some(rel) => Expr::Column(Column::new(Some(rel), name)),
        None => Expr::Column(Column::new_unqualified(name)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprCol)
    }

    #[test]
    fn dotted_name_is_not_split() {
        let Expr::Column(c) = make_col("a.b".into(), None) else {
            panic!("expected column");
        };
        assert_eq!(c.name, "a.b");
        assert!(c.relation.is_none());
    }

    #[test]
    fn relation_qualifies_column() {
        let Expr::Column(c) = make_col("id".into(), Some("orders".into())) else {
            panic!("expected column");
        };
        assert_eq!(c.name, "id");
        assert_eq!(c.relation.map(|r| r.to_string()).as_deref(), Some("orders"));
    }
}
