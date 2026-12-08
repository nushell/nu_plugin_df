mod dataframe;
mod expression;

pub use dataframe::{NuDataFrame, NuDataFrameCustomValue};
pub use expression::{NuExpression, NuExpressionCustomValue};

use std::cmp::Ordering;

use nu_plugin::EngineInterface;
use nu_protocol::ast::Operator;
use nu_protocol::{CustomValue, LabeledError, Span, Spanned, Type, Value};
use uuid::Uuid;

use crate::cache::Cacheable;
use crate::plugin::DfPlugin;

pub const PREVIEW_ROWS: usize = 20;
pub const COLLECT_DEFAULT: usize = 10_000;

pub enum NuDataFusionType {
    DataFrame,
    Expression,
}

impl NuDataFusionType {
    pub fn name(&self) -> &'static str {
        match self {
            NuDataFusionType::DataFrame => "datafusion_dataframe",
            NuDataFusionType::Expression => "datafusion_expression",
        }
    }

    pub fn nu_type(&self) -> Type {
        Type::Custom(self.name().into())
    }
}

/// Every kind of object the plugin can hold in its cache.
#[derive(Debug, Clone)]
pub enum NuDataFusionObject {
    DataFrame(NuDataFrame),
    Expression(NuExpression),
}

/// Plugin-side object that is handed to Nushell as a custom value.
///
/// Implementors provide the cache plumbing (via [`Cacheable`]) plus the
/// mapping to their custom value type; lookup, caching and conversion to
/// a Nushell [`Value`] are provided.
pub trait CustomValueSupport: Cacheable {
    type CV: NuDataFusionCustomValue<ObjectType = Self> + 'static;

    fn get_type_static() -> NuDataFusionType;

    fn custom_value(self) -> Self::CV;

    /// The plain Nushell value shown when the custom value is displayed.
    fn base_value(self, plugin: &DfPlugin, span: Span) -> Result<Value, LabeledError>;

    fn into_value(self, span: Span) -> Value {
        Value::custom(Box::new(self.custom_value()), span)
    }

    fn try_from_custom_value(
        plugin: &DfPlugin,
        cv: &Self::CV,
        span: Span,
    ) -> Result<Self, LabeledError> {
        // A custom value created in this process still carries its object;
        // one that came back from Nushell only has the id.
        if let Some(object) = cv.object() {
            return Ok(object.clone());
        }
        Self::get_cached(plugin, cv.id())?.ok_or_else(|| {
            LabeledError::new(format!("stale {} handle", Self::get_type_static().name()))
                .with_label("this value is no longer in the plugin cache", span)
        })
    }

    fn try_from_value(plugin: &DfPlugin, value: &Value) -> Result<Self, LabeledError> {
        let span = value.span();
        let expected = Self::get_type_static().name();
        let found = match value {
            Value::Custom { val, .. } => match val.as_any().downcast_ref::<Self::CV>() {
                Some(cv) => return Self::try_from_custom_value(plugin, cv, span),
                None => format!("custom value '{}'", val.type_name()),
            },
            _ => value.get_type().to_string(),
        };
        Err(
            LabeledError::new(format!("expected {expected}, found {found}"))
                .with_label(format!("expected {expected}"), span),
        )
    }

    /// Caches the object and returns the custom value that refers to it.
    fn cache_and_to_value(
        self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        span: Span,
    ) -> Result<Value, LabeledError> {
        Ok(self.cache(plugin, engine, span)?.into_value(span))
    }
}

/// The custom value Nushell holds: a handle into the plugin cache.
pub trait NuDataFusionCustomValue: CustomValue {
    type ObjectType: CustomValueSupport<CV = Self>;

    fn id(&self) -> &Uuid;

    /// The wrapped object, if this custom value was created in this process.
    /// It is never serialized, so values received from Nushell return `None`.
    fn object(&self) -> Option<&Self::ObjectType>;

    /// Compare against another value. Only equality is meaningful:
    /// returns `Some(Equal)` when equal, `None` otherwise.
    fn custom_value_partial_cmp(
        &self,
        plugin: &DfPlugin,
        other: Value,
    ) -> Result<Option<Ordering>, LabeledError>;

    fn custom_value_to_base_value(
        &self,
        plugin: &DfPlugin,
        span: Span,
    ) -> Result<Value, LabeledError> {
        Self::ObjectType::try_from_custom_value(plugin, self, span)?.base_value(plugin, span)
    }

    /// Evaluate `self <operator> right`. Unsupported unless overridden.
    fn custom_value_operation(
        &self,
        _plugin: &DfPlugin,
        _engine: &EngineInterface,
        operator: Spanned<Operator>,
        _right: Value,
        _span: Span,
    ) -> Result<Value, LabeledError> {
        let type_name = Self::ObjectType::get_type_static().name();
        Err(
            LabeledError::new(format!("operators are not supported on {type_name}")).with_label(
                format!("`{}` is not supported here", operator.item),
                operator.span,
            ),
        )
    }
}

/// Dispatches plugin-level custom value hooks to the concrete type.
pub enum CustomValueType {
    DataFrame(NuDataFrameCustomValue),
    Expression(NuExpressionCustomValue),
}

impl CustomValueType {
    pub fn try_from_custom_value(val: &dyn CustomValue, span: Span) -> Result<Self, LabeledError> {
        let any = val.as_any();
        if let Some(cv) = any.downcast_ref::<NuDataFrameCustomValue>() {
            Ok(Self::DataFrame(cv.clone()))
        } else if let Some(cv) = any.downcast_ref::<NuExpressionCustomValue>() {
            Ok(Self::Expression(cv.clone()))
        } else {
            Err(
                LabeledError::new(format!("unsupported custom value '{}'", val.type_name()))
                    .with_label("not a DataFusion plugin value", span),
            )
        }
    }

    pub fn id(&self) -> Uuid {
        match self {
            Self::DataFrame(cv) => cv.id,
            Self::Expression(cv) => cv.id,
        }
    }

    pub fn custom_value_to_base_value(
        &self,
        plugin: &DfPlugin,
        span: Span,
    ) -> Result<Value, LabeledError> {
        match self {
            Self::DataFrame(cv) => cv.custom_value_to_base_value(plugin, span),
            Self::Expression(cv) => cv.custom_value_to_base_value(plugin, span),
        }
    }

    pub fn custom_value_partial_cmp(
        &self,
        plugin: &DfPlugin,
        other: Value,
    ) -> Result<Option<Ordering>, LabeledError> {
        match self {
            Self::DataFrame(cv) => cv.custom_value_partial_cmp(plugin, other),
            Self::Expression(cv) => cv.custom_value_partial_cmp(plugin, other),
        }
    }

    pub fn custom_value_operation(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        operator: Spanned<Operator>,
        right: Value,
        span: Span,
    ) -> Result<Value, LabeledError> {
        match self {
            Self::DataFrame(cv) => cv.custom_value_operation(plugin, engine, operator, right, span),
            Self::Expression(cv) => {
                cv.custom_value_operation(plugin, engine, operator, right, span)
            }
        }
    }
}
