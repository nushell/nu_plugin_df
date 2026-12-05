use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use log::debug;
use nu_protocol::{LabeledError, ShellError, Span};
use uuid::Uuid;

use crate::plugin::EngineWrapper;
use crate::values::NuDataFusionObject;

pub struct CacheEntry {
    pub value: Arc<NuDataFusionObject>,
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

    pub fn insert(
        &self,
        engine: impl EngineWrapper,
        id: Uuid,
        dfo: NuDataFusionObject,
        _span: Span,
    ) -> Result<(), LabeledError> {
        let mut lock = self.lock()?;
        engine.set_gc_disabled(true).map_err(LabeledError::from)?;

        debug!(
            "DataFusion plugin: Inserting cache entry with ID: {id} value: {:?}",
            dfo
        );

        lock.insert(
            id,
            CacheEntry {
                value: Arc::new(dfo),
                reference_count: 1,
            },
        );

        Ok(())
    }

    pub fn get(&self, id: &Uuid) -> Result<Option<NuDataFusionObject>, LabeledError> {
        let mut lock = self.lock()?;
        Ok(lock.get_mut(id).map(|entry| {
            debug!(
                "DataFusion plugin: Incrementing reference count for cache entry with ID: {id} value: {:?}",
                entry.value
            );
            entry.reference_count += 1;
            entry.value.as_ref().clone()
        }))
    }

    pub fn remove(
        &self,
        engine: impl EngineWrapper,
        id: &Uuid,
        force: bool,
    ) -> Result<(), ShellError> {
        let mut lock = self.lock()?;
        let remaining = lock.get_mut(id).map(|entry| {
            entry.reference_count -= 1;
            entry.reference_count
        });
        if force || remaining.unwrap_or_default() < 1 {
            lock.remove(id);
        }
        if lock.is_empty() {
            engine.set_gc_disabled(false).map_err(LabeledError::from)?;
        }
        Ok(())
    }
}
