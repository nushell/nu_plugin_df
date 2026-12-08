//! Example-driven command tests, modelled on `nu_plugin_polars`.
//!
//! Every [`Example`](nu_protocol::Example) with a `result` is evaluated by
//! [`PluginTest`] against a real Nushell engine, and its output is compared
//! with the expected value. Custom values (dataframes, expressions) are
//! compared via the plugin's `custom_value_partial_cmp` hook.

use nu_plugin::PluginCommand;
use nu_plugin_test_support::PluginTest;
use nu_protocol::{CustomValue, ShellError, Span, Value, engine::Command};

use crate::cache::Cacheable;
use crate::plugin::{DfPlugin, EngineWrapper};
use crate::values::{NuDataFrameCustomValue, NuDataFusionCustomValue, NuExpressionCustomValue};

/// Engine stand-in for cache operations outside a real plugin call.
pub struct TestEngine;

impl EngineWrapper for &TestEngine {
    fn set_gc_disabled(&self, _disabled: bool) -> Result<(), ShellError> {
        Ok(())
    }
}

/// Run every example of `command` that has an expected result.
pub fn test_df_plugin_command(
    command: &impl PluginCommand<Plugin = DfPlugin>,
) -> Result<(), ShellError> {
    test_df_plugin_command_with_decls(command, vec![])
}

/// Like [`test_df_plugin_command`], with extra Nushell commands (e.g. from
/// `nu-command`) available to the examples.
pub fn test_df_plugin_command_with_decls(
    command: &impl PluginCommand<Plugin = DfPlugin>,
    decls: Vec<Box<dyn Command>>,
) -> Result<(), ShellError> {
    let plugin = DfPlugin::new_test_mode()?;
    let examples = command.examples();

    // Expected custom values only reach the plugin as ids, so the objects
    // they carry must be in the cache before they are compared.
    for result in examples.iter().filter_map(|e| e.result.as_ref()) {
        cache_expected(&plugin, result)?;
    }

    let mut plugin_test = PluginTest::new("df", plugin.into())?;
    for decl in decls {
        plugin_test.add_decl(decl)?;
    }
    plugin_test.test_examples(&examples)
}

fn cache_expected(plugin: &DfPlugin, value: &Value) -> Result<(), ShellError> {
    match value {
        Value::Custom { val, .. } => {
            let val = val.as_ref();
            cache_object::<NuDataFrameCustomValue>(plugin, val)?;
            cache_object::<NuExpressionCustomValue>(plugin, val)?;
        }
        Value::List { vals, .. } => {
            for v in vals.iter() {
                cache_expected(plugin, v)?;
            }
        }
        Value::Record { val, .. } => {
            for v in val.values() {
                cache_expected(plugin, v)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn cache_object<CV: NuDataFusionCustomValue + 'static>(
    plugin: &DfPlugin,
    val: &dyn CustomValue,
) -> Result<(), ShellError> {
    if let Some(object) = val.as_any().downcast_ref::<CV>().and_then(CV::object) {
        plugin.cache.insert(
            &TestEngine,
            *object.cache_id(),
            object.to_cache_value(),
            Span::test_data(),
        )?;
    }
    Ok(())
}
