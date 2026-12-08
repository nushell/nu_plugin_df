use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::logical_expr::Expr;
use nu_plugin::EngineInterface;
use nu_protocol::ast::Operator;
use nu_protocol::{CustomValue, LabeledError, ShellError, Span, Spanned, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cache::Cacheable;
use crate::expr::apply_operator;
use crate::plugin::DfPlugin;
use crate::values::{
    CustomValueSupport, NuDataFusionCustomValue, NuDataFusionObject, NuDataFusionType,
};

/// A DataFusion logical expression held in the plugin cache.
#[derive(Debug, Clone)]
pub struct NuExpression {
    pub id: Uuid,
    pub inner: Arc<Expr>,
}

impl NuExpression {
    pub fn new(expr: Expr) -> Self {
        Self {
            id: Uuid::new_v4(),
            inner: Arc::new(expr),
        }
    }

    /// Take the underlying Expr, cloning it only if the Arc is shared.
    pub fn into_expr(self) -> Expr {
        Arc::unwrap_or_clone(self.inner)
    }

    pub fn as_expr(&self) -> &Expr {
        &self.inner
    }
}

impl From<Expr> for NuExpression {
    fn from(expr: Expr) -> Self {
        Self::new(expr)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct NuExpressionCustomValue {
    pub id: Uuid,
    /// Set when created in this process (see [`NuDataFusionCustomValue::object`]).
    #[serde(skip)]
    pub expression: Option<NuExpression>,
}

impl Cacheable for NuExpression {
    fn cache_id(&self) -> &Uuid {
        &self.id
    }

    fn to_cache_value(&self) -> NuDataFusionObject {
        NuDataFusionObject::Expression(self.clone())
    }

    fn from_cache_value(value: NuDataFusionObject) -> Result<Self, LabeledError> {
        match value {
            NuDataFusionObject::Expression(expr) => Ok(expr),
            other => Err(LabeledError::new(format!(
                "cache value is not an expression: {other:?}"
            ))),
        }
    }
}

impl CustomValueSupport for NuExpression {
    type CV = NuExpressionCustomValue;

    fn get_type_static() -> NuDataFusionType {
        NuDataFusionType::Expression
    }

    fn custom_value(self) -> Self::CV {
        NuExpressionCustomValue {
            id: self.id,
            expression: Some(self),
        }
    }

    fn base_value(self, _plugin: &DfPlugin, span: Span) -> Result<Value, LabeledError> {
        Ok(Value::string(self.inner.to_string(), span))
    }
}

impl NuDataFusionCustomValue for NuExpressionCustomValue {
    type ObjectType = NuExpression;

    fn id(&self) -> &Uuid {
        &self.id
    }

    fn object(&self) -> Option<&NuExpression> {
        self.expression.as_ref()
    }

    fn custom_value_partial_cmp(
        &self,
        plugin: &DfPlugin,
        other: Value,
    ) -> Result<Option<Ordering>, LabeledError> {
        let Ok(other) = NuExpression::try_from_value(plugin, &other) else {
            return Ok(None);
        };
        let this = NuExpression::try_from_custom_value(plugin, self, Span::unknown())?;
        Ok((this.inner == other.inner).then_some(Ordering::Equal))
    }

    fn custom_value_operation(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        operator: Spanned<Operator>,
        right: Value,
        span: Span,
    ) -> Result<Value, LabeledError> {
        let left = NuExpression::try_from_custom_value(plugin, self, span)?.into_expr();
        let expr = apply_operator(plugin, left, operator, &right)?;
        NuExpression::new(expr).cache_and_to_value(plugin, engine, span)
    }
}

#[typetag::serde]
impl CustomValue for NuExpressionCustomValue {
    fn clone_value(&self, span: Span) -> Value {
        Value::custom(Box::new(self.clone()), span)
    }

    fn type_name(&self) -> String {
        NuDataFusionType::Expression.name().to_string()
    }

    fn to_base_value(&self, span: Span) -> Result<Value, ShellError> {
        Ok(Value::string(
            "expression: custom_value_to_base_value should have been called on the plugin",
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

#[cfg(test)]
mod tests {
    use datafusion::prelude::{SessionContext, col, lit};

    use super::*;
    use crate::test::TestEngine;
    use crate::values::{CustomValueType, NuDataFrame};

    fn insert<T: Cacheable>(plugin: &DfPlugin, value: &T) {
        plugin
            .cache
            .insert(
                &TestEngine,
                *value.cache_id(),
                value.to_cache_value(),
                Span::test_data(),
            )
            .expect("should insert");
    }

    fn test_expr() -> Expr {
        col("a").gt(lit(1))
    }

    #[test]
    fn cache_round_trip() {
        let plugin = DfPlugin::new_test_mode().expect("plugin");
        let expr = NuExpression::new(test_expr());
        insert(&plugin, &expr);

        let cached = NuExpression::get_cached(&plugin, &expr.id)
            .expect("should get")
            .expect("should exist");
        assert_eq!(cached.id, expr.id);
        assert_eq!(cached.into_expr(), test_expr());
    }

    #[test]
    fn wrong_type_is_rejected() {
        let plugin = DfPlugin::new_test_mode().expect("plugin");
        let expr = NuExpression::new(test_expr());
        let df = NuDataFrame::new(SessionContext::new().read_empty().expect("empty df"));
        insert(&plugin, &expr);
        insert(&plugin, &df);

        assert!(NuExpression::get_cached(&plugin, &df.id).is_err());
        assert!(NuDataFrame::get_cached(&plugin, &expr.id).is_err());
    }

    #[test]
    fn base_value_is_display_string() {
        let plugin = DfPlugin::new_test_mode().expect("plugin");
        let expr = NuExpression::new(test_expr());
        let value = expr
            .base_value(&plugin, Span::test_data())
            .expect("base value");
        assert_eq!(
            value.as_str().expect("string"),
            test_expr().to_string().as_str()
        );
    }

    #[test]
    fn custom_value_type_dispatch() {
        let expr = NuExpression::new(test_expr());
        let id = expr.id;
        let cv = expr.custom_value();
        let cvt = CustomValueType::try_from_custom_value(&cv, Span::test_data())
            .expect("should dispatch");
        assert!(matches!(cvt, CustomValueType::Expression(_)));
        assert_eq!(cvt.id(), id);
    }
}
