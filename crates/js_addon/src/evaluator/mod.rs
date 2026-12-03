mod format;
mod plan;
mod task;

use std::{
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Mutex},
};

use napi::{
    Env, Error, Task,
    bindgen_prelude::{AsyncTask, External, ExternalRef, Result, Uint8Array, Uint32Array},
};
use napi_derive::napi;
pub use plan::{
    deserialize_stream_data_source, deserialize_stream_parameter_lookup_creator,
    prepare_processor_group, prepare_table,
};
use powersync_service::sync_plan::CompatibilityContext;

use crate::evaluator::{
    format::{InputBatch, SerializedOutputs},
    plan::ResolvedSourceTable,
    task::JavaScriptEmbedder,
};

#[napi]
#[derive(Clone)]
pub struct Evaluator {
    compatibility: Arc<CompatibilityContext>,
    max_row_size: u32,
    cached_embedder: Arc<Mutex<Option<JavaScriptEmbedder>>>,
}

#[napi]
impl Evaluator {
    #[napi(constructor)]
    pub fn new(context: &External<CompatibilityContext>, max_row_size: u32) -> Self {
        Self {
            compatibility: Arc::new(CompatibilityContext::clone(context)),
            max_row_size,
            cached_embedder: Default::default(),
        }
    }

    fn reuse_or_create_embedder(&self) -> JavaScriptEmbedder {
        {
            let mut guard = self.cached_embedder.lock().unwrap();
            if let Some(cached) = guard.take() {
                return cached;
            }
        }

        JavaScriptEmbedder::new(self.compatibility.clone(), self.max_row_size as usize)
    }

    fn return_embedder(&self, embedder: JavaScriptEmbedder) {
        let mut guard = self.cached_embedder.lock().unwrap();
        *guard = Some(embedder);
    }

    #[napi(catch_unwind)]
    pub fn evaluate_sync(&self, batch: JavaScriptInputBatch) -> Result<SerializedOutputs> {
        let batch = batch.resolve();
        self.evaluate(batch)
    }

    #[napi]
    pub fn evaluate_async(&self, batch: JavaScriptInputBatch) -> AsyncTask<EvaluateAsync> {
        let batch = batch.resolve();
        AsyncTask::new(EvaluateAsync {
            batch: Some(batch),
            evaluator: self.clone(),
        })
    }

    fn evaluate(&self, batch: InputBatch) -> Result<SerializedOutputs> {
        let mut embedder = self.reuse_or_create_embedder();
        let result = embedder.process_batch(batch);

        self.return_embedder(embedder);
        result
    }
}

#[napi(object)]
pub struct JavaScriptInputBatch {
    pub tables: Vec<ExternalRef<Arc<ResolvedSourceTable>>>,
    pub buffers: Vec<Uint8Array>,
    pub documents: Uint32Array,
}

impl JavaScriptInputBatch {
    fn resolve(self) -> InputBatch {
        InputBatch {
            tables: self
                .tables
                .iter()
                .map(|tbl_ref| Arc::clone(tbl_ref))
                .collect(),
            buffers: self.buffers,
            documents: self.documents,
        }
    }
}

pub struct EvaluateAsync {
    batch: Option<InputBatch>,
    evaluator: Evaluator,
}

#[napi]
impl Task for EvaluateAsync {
    type Output = SerializedOutputs;
    type JsValue = SerializedOutputs;

    fn compute(&mut self) -> Result<SerializedOutputs> {
        let Some(batch) = self.batch.take() else {
            return Err(Error::from_reason("already invokved"));
        };

        // Panics in the evaluator would otherwise abort the entire process when unwinding into the
        // libuv worker thread. Turn them into errors instead. If evaluation panics, the embedder
        // isn't returned to the cache, so a potentially inconsistent embedder won't be reused.
        let evaluator = &self.evaluator;
        match panic::catch_unwind(AssertUnwindSafe(|| evaluator.evaluate(batch))) {
            Ok(result) => result,
            Err(payload) => {
                let message = if let Some(s) = payload.downcast_ref::<&'static str>() {
                    *s
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.as_str()
                } else {
                    "unknown panic payload"
                };

                Err(Error::from_reason(format!(
                    "Internal error: Rust evaluator panicked: {message}"
                )))
            }
        }
    }

    fn resolve(&mut self, _: Env, output: SerializedOutputs) -> Result<Self::JsValue> {
        Ok(output)
    }
}
