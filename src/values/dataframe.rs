use std::sync::Arc;

use datafusion::dataframe::DataFrame;
use nu_protocol::{CustomValue, LabeledError, ShellError, Span, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::plugin::DfPlugin;
use crate::values::{NuDataFusionObject, NuDataFusionObjectSupport, NuDataFusionType};

#[derive(Debug, Clone)]
pub struct NuDataFrame {
    pub id: Uuid,
    pub inner: Arc<DataFrame>,
}

impl NuDataFrame {
    pub fn new(df: DataFrame) -> Self {
        Self {
            id: Uuid::new_v4(),
            inner: Arc::new(df),
        }
    }

    /// Take the underlying DataFrame, cloning it only if the Arc is shared.
    pub fn into_df(self) -> DataFrame {
        Arc::unwrap_or_clone(self.inner)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct NuDataFrameCustomValue {
    pub id: Uuid,
}

impl NuDataFusionObjectSupport for NuDataFrame {
    type InnerType = DataFrame;
    fn nu_datafusion_type(&self) -> NuDataFusionType {
        NuDataFusionType::DataFrame
    }

    fn nu_datafusion_object(&self) -> crate::values::NuDataFusionObject {
        crate::values::NuDataFusionObject::DataFrame(self.clone())
    }

    fn custom_value(&self, span: Span) -> Value {
        Value::custom(Box::new(NuDataFrameCustomValue { id: self.id }), span)
    }

    fn inner(&self) -> &DataFrame {
        self.inner.as_ref()
    }

    fn id(&self) -> &Uuid {
        &self.id
    }

    fn from_value(plugin: &DfPlugin, value: &Value, span: Span) -> Result<Self, LabeledError> {
        let id = match value {
            Value::Custom { val, .. } => val
                .as_any()
                .downcast_ref::<NuDataFrameCustomValue>()
                .map(|cv| cv.id)
                .ok_or_else(|| {
                    LabeledError::new(format!(
                        "expected dataframe, found custom value '{}'",
                        val.type_name()
                    ))
                    .with_label("expected dataframe", span)
                })?,
            _ => {
                return Err(LabeledError::new(format!(
                    "expected dataframe, found {}",
                    value.get_type()
                ))
                .with_label("expected dataframe", span));
            }
        };

        match plugin.cache.get(&id)? {
            Some(NuDataFusionObject::DataFrame(df)) => Ok(df),
            None => Err(LabeledError::new("stale dataframe handle")
                .with_label("this dataframe is no longer in the plugin cache", span)),
        }
    }
}

#[typetag::serde]
impl CustomValue for NuDataFrameCustomValue {
    fn clone_value(&self, span: Span) -> Value {
        Value::custom(Box::new(self.clone()), span)
    }

    fn type_name(&self) -> String {
        NuDataFusionType::DataFrame.name().to_string()
    }

    fn to_base_value(&self, span: Span) -> Result<Value, ShellError> {
        Ok(Value::string(
            "dataframe: custom_value_to_base_value should have been called on the plugin",
            span,
        ))
    }

    fn as_mut_any(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn notify_plugin_on_drop(&self) -> bool {
        true
    }
}
