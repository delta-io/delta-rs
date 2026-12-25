use std::collections::HashMap;
use std::sync::Arc;

use deltalake::DeltaResult;
use deltalake::datafusion::execution::SessionState;
use deltalake::datafusion::execution::runtime_env::RuntimeEnv;
use deltalake::datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::delta_datafusion::{DeltaRuntimeEnvBuilder, DeltaSessionContext};
use pyo3::FromPyObject;

/// The Rust view of `deltalake.SessionConfig`.
#[derive(FromPyObject)]
pub(crate) struct PySessionConfig {
    /// DataFusion configuration settings keyed by their dotted name.
    options: HashMap<String, String>,
    memory_limit: Option<usize>,
    max_temp_directory_size: Option<u64>,
}

impl PySessionConfig {
    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        let mut builder = DeltaRuntimeEnvBuilder::new();
        if let Some(memory_limit) = self.memory_limit {
            builder = builder.with_max_spill_size(memory_limit);
        }
        if let Some(size) = self.max_temp_directory_size {
            builder = builder.with_max_temp_directory_size(size);
        }
        builder.build()
    }

    /// A session with the delta-rs defaults, overridden by this config.
    pub(crate) fn delta_context(&self) -> DeltaResult<SessionContext> {
        Ok(
            DeltaSessionContext::new_with_session_overrides_and_runtime_env(
                &self.options,
                self.runtime_env(),
            )?
            .into_inner(),
        )
    }

    /// A session with the DataFusion defaults, overridden by this config.
    pub(crate) fn datafusion_context(&self) -> DeltaResult<SessionContext> {
        let mut config = SessionConfig::new();
        let options = config.options_mut();
        for (key, value) in &self.options {
            options.set(key, value)?;
        }
        Ok(SessionContext::new_with_config_rt(
            config,
            self.runtime_env(),
        ))
    }

    /// The state of [`Self::delta_context`], as the operation builders take it.
    pub(crate) fn delta_session_state(&self) -> DeltaResult<Arc<SessionState>> {
        Ok(Arc::new(self.delta_context()?.state()))
    }
}
