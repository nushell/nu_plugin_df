use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Column, DFSchema, SchemaError, TableReference};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use datafusion::prelude::{SessionContext, col, lit};
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Span, SyntaxShape, Type};

use crate::commands::category;
use crate::commands::expression::expr_output;
use crate::error::from_datafusion;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFusionType, NuExpression};

pub struct ExprSql;

impl PluginCommand for ExprSql {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df expr sql"
    }

    fn description(&self) -> &str {
        "Parse a SQL expression fragment into an expression."
    }

    fn extra_description(&self) -> &str {
        "The fragment is parsed without a schema, so column names are not checked until the expression is used. As in DataFusion SQL, unquoted identifiers are lowercased; use double quotes to keep case (\"MyCol\")."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "fragment",
                SyntaxShape::String,
                "SQL expression, e.g. \"amount > 1000\"",
            )
            .input_output_type(Type::Nothing, NuDataFusionType::Expression.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: r#"df expr sql "amount * 2 > 1000""#,
            description: "Parse a SQL predicate",
            result: Some(
                NuExpression::new((col("amount") * lit(2i64)).gt(lit(1000i64)))
                    .into_value(Span::test_data()),
            ),
        }]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        _input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let fragment: String = call.req(0)?;
        let expr = parse_fragment(&plugin.ctx, &fragment).map_err(|e| from_datafusion(e, span))?;
        expr_output(plugin, engine, expr, span)
    }
}

/// Upper bound on distinct columns a fragment may reference.
const MAX_COLUMNS: usize = 1024;

/// Parse a SQL fragment without a real schema.
///
/// DataFusion's public SQL-expression API rejects any column that is not in
/// the supplied schema. We don't know the schema yet, so each time a column
/// is reported missing we add a nullable `Null`-typed placeholder for it and
/// retry. The placeholder types never leak: the resulting `Expr` only holds
/// column references, resolved later against the real dataframe.
fn parse_fragment(ctx: &SessionContext, fragment: &str) -> DfResult<Expr> {
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = Vec::new();
    loop {
        let schema = DFSchema::new_with_metadata(fields.clone(), HashMap::new())?;
        match ctx.parse_sql_expr(fragment, &schema) {
            Ok(expr) => return Ok(expr),
            Err(err) => match missing_column(&err) {
                Some(col) if fields.len() < MAX_COLUMNS => {
                    fields.push((
                        col.relation,
                        Arc::new(Field::new(col.name, DataType::Null, true)),
                    ));
                }
                _ => return Err(err),
            },
        }
    }
}

/// The column a "field not found" planning error refers to, if any.
fn missing_column(err: &DataFusionError) -> Option<Column> {
    match err {
        DataFusionError::SchemaError(inner, _) => match inner.as_ref() {
            SchemaError::FieldNotFound { field, .. } => Some(field.as_ref().clone()),
            _ => None,
        },
        DataFusionError::Diagnostic(_, inner) | DataFusionError::Context(_, inner) => {
            missing_column(inner)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::BinaryExpr;

    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&ExprSql)
    }

    #[test]
    fn parses_unresolved_columns() {
        let expr = parse_fragment(&SessionContext::new(), "a + 1 > b").expect("parse");
        let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = &expr else {
            panic!("expected binary expr, got {expr:?}");
        };
        assert!(matches!(right.as_ref(), Expr::Column(c) if c.name == "b" && c.relation.is_none()));
        assert!(matches!(left.as_ref(), Expr::BinaryExpr(_)));
        assert_eq!(expr.to_string(), "a + Int64(1) > b");
    }

    #[test]
    fn parses_qualified_columns() {
        let expr = parse_fragment(&SessionContext::new(), "t.a = 1").expect("parse");
        let Expr::BinaryExpr(BinaryExpr { left, .. }) = &expr else {
            panic!("expected binary expr, got {expr:?}");
        };
        let Expr::Column(c) = left.as_ref() else {
            panic!("expected column, got {left:?}");
        };
        assert_eq!(c.name, "a");
        assert_eq!(
            c.relation.as_ref().map(|r| r.to_string()).as_deref(),
            Some("t")
        );
    }

    #[test]
    fn parses_function_calls() {
        let expr = parse_fragment(&SessionContext::new(), "upper(name)").expect("parse");
        assert!(matches!(expr, Expr::ScalarFunction(_)), "got {expr:?}");
    }

    #[test]
    fn bad_fragment_errors() {
        assert!(parse_fragment(&SessionContext::new(), "a >").is_err());
    }
}
