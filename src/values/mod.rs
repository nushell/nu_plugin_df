mod dataframe;

pub use dataframe::{NuDataFrame, NuDataFrameCustomValue};

use nu_plugin::EngineInterface;
use nu_protocol::{CustomValue, LabeledError, Span, Type, Value};
use uuid::Uuid;

use crate::plugin::DfPlugin;

pub const PREVIEW_ROWS: usize = 20;
pub const COLLECT_DEFAULT: usize = 10_000;

pub trait HasId {
    fn id(&self) -> &Uuid;
}

pub enum NuDataFusionType {
    DataFrame,
}

impl NuDataFusionType {
    pub fn name(&self) -> &'static str {
        match self {
            NuDataFusionType::DataFrame => "datafusion_dataframe",
        }
    }

    pub fn nu_type(&self) -> Type {
        match self {
            NuDataFusionType::DataFrame => Type::Custom(self.name().into()),
        }
    }
}

#[derive(Debug, Clone)]
pub enum NuDataFusionObject {
    DataFrame(NuDataFrame),
}

impl NuDataFusionObject {}

pub trait NuDataFusionObjectSupport {
    type InnerType;

    fn id(&self) -> &Uuid;

    fn nu_datafusion_type(&self) -> NuDataFusionType;

    fn nu_datafusion_object(&self) -> NuDataFusionObject;

    fn custom_value(&self, span: Span) -> Value;

    fn inner(&self) -> &Self::InnerType;

    fn from_value(plugin: &DfPlugin, value: &Value, span: Span) -> Result<Self, LabeledError>
    where
        Self: Sized;

    fn cache_and_value(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        span: Span,
    ) -> Result<Value, LabeledError> {
        plugin
            .cache
            .insert(engine, *self.id(), self.nu_datafusion_object(), span)?;
        Ok(self.custom_value(span))
    }
}

/// Extract the cache id from any of this plugin's custom values.
pub fn id_from_custom_box(custom: &dyn CustomValue) -> Option<Uuid> {
    custom
        .as_any()
        .downcast_ref::<NuDataFrameCustomValue>()
        .map(|v| v.id)
}
