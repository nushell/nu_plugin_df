use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use log::trace;
use nu_plugin::EngineInterface;
use nu_protocol::{LabeledError, Span};
use uuid::Uuid;

use crate::plugin::{DfPlugin, EngineWrapper};
use crate::values::NuDataFusionObject;

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub id: Uuid,
    pub value: NuDataFusionObject,
    pub created: DateTime<Utc>,
    pub span: Span,
    pub reference_count: i16,
}

#[derive(Default)]
pub struct Cache {
    inner: Mutex<HashMap<Uuid, CacheEntry>>,
}

impl Cache {
    fn lock(&self) -> Result<MutexGuard<'_, HashMap<Uuid, CacheEntry>>, LabeledError> {
        self.inner
            .lock()
            .map_err(|e| LabeledError::new(format!("error acquiring cache lock: {e}")))
    }

    /// Inserts an item into the plugin cache, disabling plugin GC while
    /// any live values exist.
    pub fn insert(
        &self,
        engine: impl EngineWrapper,
        id: Uuid,
        value: NuDataFusionObject,
        span: Span,
    ) -> Result<Option<CacheEntry>, LabeledError> {
        let mut lock = self.lock()?;
        trace!("DataFusion plugin: inserting {id} into cache: {value:?}");
        engine.set_gc_disabled(true).map_err(LabeledError::from)?;
        let entry = CacheEntry {
            id,
            value,
            created: SystemTime::now().into(),
            span,
            reference_count: 1,
        };
        Ok(lock.insert(id, entry))
    }

    /// Looks up a cache entry.
    ///
    /// * `increment` - Only pass `true` when handing an existing value back to
    ///   Nushell without minting a new id. Nushell will send a drop
    ///   notification for that copy too, so it needs its own reference.
    pub fn get(&self, id: &Uuid, increment: bool) -> Result<Option<CacheEntry>, LabeledError> {
        let mut lock = self.lock()?;
        Ok(lock.get_mut(id).map(|entry| {
            if increment {
                entry.reference_count += 1;
                trace!(
                    "DataFusion plugin: incremented reference count for {id} to {}",
                    entry.reference_count
                );
            }
            entry.clone()
        }))
    }

    /// Removes an item from the plugin cache, re-enabling plugin GC once the
    /// cache is empty.
    ///
    /// * `force` - Delete even if there are outstanding references
    pub fn remove(
        &self,
        engine: impl EngineWrapper,
        id: &Uuid,
        force: bool,
    ) -> Result<Option<CacheEntry>, LabeledError> {
        let mut lock = self.lock()?;
        let remaining = lock.get_mut(id).map(|entry| {
            entry.reference_count -= 1;
            entry.reference_count
        });

        let removed = if force || remaining.unwrap_or_default() < 1 {
            let removed = lock.remove(id);
            trace!("DataFusion plugin: removed {id} from cache: {removed:?}");
            removed
        } else {
            trace!("DataFusion plugin: decremented reference count for {id}");
            None
        };

        if lock.is_empty() {
            trace!("DataFusion plugin: cache is empty, enabling GC");
            engine.set_gc_disabled(false).map_err(LabeledError::from)?;
        }
        Ok(removed)
    }
}

/// A value that can be stored in the plugin cache.
pub trait Cacheable: Sized + Clone {
    fn cache_id(&self) -> &Uuid;

    fn to_cache_value(&self) -> NuDataFusionObject;

    fn from_cache_value(value: NuDataFusionObject) -> Result<Self, LabeledError>;

    fn cache(
        self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        span: Span,
    ) -> Result<Self, LabeledError> {
        plugin
            .cache
            .insert(engine, *self.cache_id(), self.to_cache_value(), span)?;
        Ok(self)
    }

    fn get_cached(plugin: &DfPlugin, id: &Uuid) -> Result<Option<Self>, LabeledError> {
        plugin
            .cache
            .get(id, false)?
            .map(|entry| Self::from_cache_value(entry.value))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use datafusion::prelude::SessionContext;
    use nu_protocol::ShellError;

    use super::*;
    use crate::values::NuDataFrame;

    struct MockEngine {
        gc_enabled: Cell<bool>,
    }

    impl MockEngine {
        fn new() -> Self {
            Self {
                gc_enabled: Cell::new(true),
            }
        }
    }

    impl EngineWrapper for &MockEngine {
        fn set_gc_disabled(&self, disabled: bool) -> Result<(), ShellError> {
            self.gc_enabled.set(!disabled);
            Ok(())
        }
    }

    fn test_object() -> NuDataFusionObject {
        let df = SessionContext::new()
            .read_empty()
            .expect("should create empty dataframe");
        NuDataFusionObject::DataFrame(NuDataFrame::new(df))
    }

    fn insert(cache: &Cache, engine: &MockEngine) -> Uuid {
        let id = Uuid::new_v4();
        cache
            .insert(engine, id, test_object(), Span::test_data())
            .expect("should insert");
        id
    }

    #[test]
    fn gc_disabled_until_cache_empty() {
        let engine = MockEngine::new();
        let cache = Cache::default();
        let a = insert(&cache, &engine);
        let b = insert(&cache, &engine);
        assert!(!engine.gc_enabled.get());

        cache.remove(&engine, &a, false).expect("should remove a");
        assert!(!engine.gc_enabled.get());

        cache.remove(&engine, &b, false).expect("should remove b");
        assert!(engine.gc_enabled.get());
    }

    #[test]
    fn get_without_increment_does_not_leak() {
        let engine = MockEngine::new();
        let cache = Cache::default();
        let id = insert(&cache, &engine);

        for _ in 0..3 {
            cache.get(&id, false).expect("should get");
        }

        let removed = cache.remove(&engine, &id, false).expect("should remove");
        assert!(removed.is_some());
        assert!(cache.get(&id, false).expect("should get").is_none());
    }

    #[test]
    fn get_with_increment_needs_extra_remove() {
        let engine = MockEngine::new();
        let cache = Cache::default();
        let id = insert(&cache, &engine);

        let entry = cache.get(&id, true).expect("should get").expect("exists");
        assert_eq!(entry.reference_count, 2);

        assert!(cache.remove(&engine, &id, false).expect("ok").is_none());
        assert!(cache.remove(&engine, &id, false).expect("ok").is_some());
    }

    #[test]
    fn force_remove_ignores_references() {
        let engine = MockEngine::new();
        let cache = Cache::default();
        let id = insert(&cache, &engine);
        cache.get(&id, true).expect("should get");

        assert!(cache.remove(&engine, &id, true).expect("ok").is_some());
        assert!(engine.gc_enabled.get());
    }
}
