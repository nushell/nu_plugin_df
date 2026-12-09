use datafusion::prelude::DataFrame;
use nu_protocol::{LabeledError, PipelineData, Span, Value};

use crate::convert::values_to_dataframe;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuExpression};

/// Resolve pipeline input to a DataFrame.
/// Custom dataframe handles are loaded from the cache.
/// Nu tables/lists/records are converted in memory.
pub fn resolve_df(
    plugin: &DfPlugin,
    input: PipelineData,
    span: Span,
) -> Result<DataFrame, LabeledError> {
    match input {
        PipelineData::Value(value, _) => resolve_value(plugin, value, span),
        PipelineData::Empty => Err(LabeledError::new("pipeline empty")
            .with_label("expected a dataframe, table, record, or list", span)),
        other => {
            let value = other.into_value(span)?;
            resolve_value(plugin, value, span)
        }
    }
}

pub fn resolve_value(
    plugin: &DfPlugin,
    value: Value,
    span: Span,
) -> Result<DataFrame, LabeledError> {
    match &value {
        Value::Custom { .. } => Ok(NuDataFrame::try_from_value(plugin, &value)?.into_df()),
        _ => values_to_dataframe(&plugin.ctx, value, span),
    }
}

/// Resolve pipeline input to a cached expression.
pub fn resolve_expr(
    plugin: &DfPlugin,
    input: PipelineData,
    span: Span,
) -> Result<NuExpression, LabeledError> {
    let value = match input {
        PipelineData::Empty => {
            return Err(
                LabeledError::new("pipeline empty").with_label("expected an expression", span)
            );
        }
        PipelineData::Value(value, _) => value,
        other => other.into_value(span)?,
    };
    NuExpression::try_from_value(plugin, &value)
}
