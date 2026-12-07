mod alias;
mod col;
mod lit;
mod sql;
mod stub;

use nu_plugin::{EngineInterface, PluginCommand};
use nu_protocol::{LabeledError, PipelineData, Span};

use datafusion::logical_expr::Expr;

use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuExpression};

pub fn commands() -> Vec<Box<dyn PluginCommand<Plugin = DfPlugin>>> {
    vec![
        Box::new(stub::ExprCmd),
        Box::new(lit::ExprLit),
        Box::new(col::ExprCol),
        Box::new(sql::ExprSql),
        Box::new(alias::ExprAlias),
    ]
}

/// Cache an expression and wrap it as pipeline output.
fn expr_output(
    plugin: &DfPlugin,
    engine: &EngineInterface,
    expr: Expr,
    span: Span,
) -> Result<PipelineData, LabeledError> {
    Ok(PipelineData::value(
        NuExpression::new(expr).cache_and_to_value(plugin, engine, span)?,
        None,
    ))
}
