use datafusion::error::DataFusionError;
use nu_protocol::{LabeledError, Span};

pub fn from_datafusion(err: DataFusionError, span: Span) -> LabeledError {
    LabeledError::new("DataFusion error").with_label(err.to_string(), span)
}
