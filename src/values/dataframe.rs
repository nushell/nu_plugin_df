use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::dataframe::DataFrame;
use nu_protocol::{CustomValue, LabeledError, ShellError, Span, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cache::Cacheable;
use crate::convert::collect_to_nu;
use crate::error::from_datafusion;
use crate::input::resolve_value;
use crate::plugin::DfPlugin;
use crate::values::{
    CustomValueSupport, NuDataFusionCustomValue, NuDataFusionObject, NuDataFusionType, PREVIEW_ROWS,
};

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
    /// Set when created in this process (see [`NuDataFusionCustomValue::object`]).
    #[serde(skip)]
    pub dataframe: Option<NuDataFrame>,
}

impl Cacheable for NuDataFrame {
    fn cache_id(&self) -> &Uuid {
        &self.id
    }

    fn to_cache_value(&self) -> NuDataFusionObject {
        NuDataFusionObject::DataFrame(self.clone())
    }

    fn from_cache_value(value: NuDataFusionObject) -> Result<Self, LabeledError> {
        match value {
            NuDataFusionObject::DataFrame(df) => Ok(df),
            other => Err(LabeledError::new(format!(
                "cache value is not a dataframe: {other:?}"
            ))),
        }
    }
}

impl CustomValueSupport for NuDataFrame {
    type CV = NuDataFrameCustomValue;

    fn get_type_static() -> NuDataFusionType {
        NuDataFusionType::DataFrame
    }

    fn custom_value(self) -> Self::CV {
        NuDataFrameCustomValue {
            id: self.id,
            dataframe: Some(self),
        }
    }

    fn base_value(self, plugin: &DfPlugin, span: Span) -> Result<Value, LabeledError> {
        let preview = self
            .into_df()
            .limit(0, Some(PREVIEW_ROWS))
            .map_err(|e| from_datafusion(e, span))?;
        let (value, _) = collect_to_nu(plugin, preview, span, Some(PREVIEW_ROWS))?;
        Ok(value)
    }
}

impl NuDataFusionCustomValue for NuDataFrameCustomValue {
    type ObjectType = NuDataFrame;

    fn id(&self) -> &Uuid {
        &self.id
    }

    fn object(&self) -> Option<&NuDataFrame> {
        self.dataframe.as_ref()
    }

    fn custom_value_partial_cmp(
        &self,
        plugin: &DfPlugin,
        other: Value,
    ) -> Result<Option<Ordering>, LabeledError> {
        let span = other.span();
        let this = NuDataFrame::try_from_custom_value(plugin, self, span)?.into_df();
        // Anything that isn't a dataframe or a Nu table is simply unequal.
        let Ok(other) = resolve_value(plugin, other, span) else {
            return Ok(None);
        };
        let (this, _) = collect_to_nu(plugin, this, span, None)?;
        let (other, _) = collect_to_nu(plugin, other, span, None)?;
        Ok((this == other).then_some(Ordering::Equal))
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
