use std::cmp::Ordering;
use std::future::Future;

use datafusion::prelude::SessionContext;
use nu_plugin::{EngineInterface, Plugin, PluginCommand};
use nu_protocol::ast::Operator;
use nu_protocol::{
    CustomValue, LabeledError, ShellError, Span, Spanned, Value, shell_error::generic::GenericError,
};
use tokio::runtime::Runtime;

use crate::cache::Cache;
use crate::commands;
use crate::error::from_datafusion;
use crate::session::Catalog;
use crate::values::CustomValueType;

pub trait EngineWrapper {
    fn set_gc_disabled(&self, disabled: bool) -> Result<(), ShellError>;
}

impl EngineWrapper for &EngineInterface {
    fn set_gc_disabled(&self, disabled: bool) -> Result<(), ShellError> {
        EngineInterface::set_gc_disabled(self, disabled)
    }
}

pub struct DfPlugin {
    pub ctx: SessionContext,
    pub runtime: Runtime,
    pub cache: Cache,
    pub catalog: Catalog,
    pub disable_cache_drop: bool,
}

impl DfPlugin {
    pub fn new() -> Result<Self, ShellError> {
        Ok(Self {
            ctx: SessionContext::new(),
            runtime: Runtime::new().map_err(|e| {
                ShellError::Generic(GenericError::new_internal(
                    format!("could not create tokio runtime: {e}"),
                    "",
                ))
            })?,
            cache: Cache::default(),
            catalog: Catalog::default(),
            disable_cache_drop: false,
        })
    }

    pub fn new_test_mode() -> Result<Self, ShellError> {
        Ok(Self {
            disable_cache_drop: true,
            ..Self::new()?
        })
    }

    pub fn block_on<T>(
        &self,
        fut: impl Future<Output = Result<T, datafusion::error::DataFusionError>>,
        span: Span,
    ) -> Result<T, LabeledError> {
        self.runtime
            .block_on(fut)
            .map_err(|e| from_datafusion(e, span))
    }
}

impl Plugin for DfPlugin {
    fn version(&self) -> String {
        env!("CARGO_PKG_VERSION").into()
    }

    fn commands(&self) -> Vec<Box<dyn PluginCommand<Plugin = Self>>> {
        commands::all()
    }

    fn custom_value_to_base_value(
        &self,
        _engine: &EngineInterface,
        custom_value: Spanned<Box<dyn CustomValue>>,
    ) -> Result<Value, LabeledError> {
        let span = custom_value.span;
        CustomValueType::try_from_custom_value(custom_value.item.as_ref(), span)?
            .custom_value_to_base_value(self, span)
    }

    fn custom_value_partial_cmp(
        &self,
        _engine: &EngineInterface,
        custom_value: Box<dyn CustomValue>,
        other_value: Value,
    ) -> Result<Option<Ordering>, LabeledError> {
        CustomValueType::try_from_custom_value(custom_value.as_ref(), other_value.span())?
            .custom_value_partial_cmp(self, other_value)
    }

    fn custom_value_operation(
        &self,
        engine: &EngineInterface,
        left: Spanned<Box<dyn CustomValue>>,
        operator: Spanned<Operator>,
        right: Value,
    ) -> Result<Value, LabeledError> {
        let span = left.span;
        CustomValueType::try_from_custom_value(left.item.as_ref(), span)?
            .custom_value_operation(self, engine, operator, right, span)
    }

    fn custom_value_dropped(
        &self,
        engine: &EngineInterface,
        custom_value: Box<dyn CustomValue>,
    ) -> Result<(), LabeledError> {
        if self.disable_cache_drop {
            return Ok(());
        }
        let id =
            CustomValueType::try_from_custom_value(custom_value.as_ref(), Span::unknown())?.id();
        self.cache.remove(engine, &id, false)?;
        Ok(())
    }
}
