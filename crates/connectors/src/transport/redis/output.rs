use anyhow::{Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpoint, OutputEndpointCallbacks};
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::redis::RedisOutputConfig;
use redis::{ConnectionInfo, Pipeline};
use std::str::FromStr;
use std::sync::Arc;
use tracing::{info_span, span::EnteredSpan};

fn diagnostic(error: anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

/// Handles output to Redis.
///
/// This connector sets the output pair.
pub struct RedisOutputEndpoint {
    redactor: Arc<SecretRedactor>,
    config: ConnectionInfo,
    pool: Option<r2d2::Pool<redis::Client>>,
    pipeline: Option<redis::Pipeline>,
}

impl RedisOutputEndpoint {
    pub fn new(config: RedisOutputConfig, redactor: Arc<SecretRedactor>) -> AnyResult<Self> {
        Ok(Self {
            config: ConnectionInfo::from_str(&config.connection_string)
                .map_err(|e| anyhow!("error parsing Redis connection string: {e}"))
                .map_err(|e| diagnostic(e, &redactor))?,
            redactor,
            pool: None,
            pipeline: None,
        })
    }

    fn open_connection_pool(&mut self) -> AnyResult<()> {
        let _guard = self.span();
        let client = redis::Client::open(self.config.clone())
            .map_err(|e| anyhow!("error connecting to the Redis server: {e}"))?;
        let pool = r2d2::Pool::builder()
            .build(client)
            .map_err(|e| anyhow!("error opening a connection pool to the Redis server: {e}"))?;

        self.pool = Some(pool);

        Ok(())
    }

    fn execute_pipeline(&mut self) -> AnyResult<()> {
        let mut conn = self
            .pool
            .clone()
            .ok_or_else(|| anyhow!(
                "redis: trying to get connection from pool before the pool is initialized: unreachable"
            ))?
            .get().map_err(|e| anyhow!("redis: error trying to get a connection from redis connection pool: {e}"))?;

        let pipeline = std::mem::take(&mut self.pipeline);

        let pipeline = pipeline
            .ok_or_else(|| anyhow!("redis: batch_end called before batch_start: unreachable"))?;

        let count = pipeline.cmd_iter().count();

        pipeline
            .exec(&mut conn)
            .map_err(|e| anyhow!("redis: error committing Redis transaction; {count} uncommitted updates will be lost: {e}"))?;

        Ok(())
    }

    pub fn span(&self) -> EnteredSpan {
        info_span!(
            "redis_output",
            ft = false,
            config = self.config.addr.to_string()
        )
        .entered()
    }
}

impl OutputEndpoint for RedisOutputEndpoint {
    fn connect(&mut self, _: Arc<dyn OutputEndpointCallbacks>) -> anyhow::Result<()> {
        self.open_connection_pool()
            .map_err(|e| diagnostic(e, &self.redactor).into())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    // Creates a [`redis::Pipeline`] that is atomic, so that every batch is
    // committed as a transaction.
    fn batch_start(
        &mut self,
        _step: feldera_adapterlib::transport::Step,
        _batch_type: OutputBatchType,
    ) -> AnyResult<()> {
        let mut pipeline = Pipeline::new();
        pipeline.atomic();
        self.pipeline = Some(pipeline);
        Ok(())
    }

    fn push_buffer(&mut self, _: &[u8]) -> anyhow::Result<()> {
        Err(ConnectorDiagnostic::fixed("redis: invalid format selected for redis connector").into())
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        _: &[(&str, Option<&[u8]>)],
    ) -> anyhow::Result<()> {
        let _guard = self.span();

        let key =
            key.ok_or_else(|| ConnectorDiagnostic::fixed("cannot push empty key to redis"))?;

        let pipeline = self.pipeline.as_mut().ok_or_else(|| {
            ConnectorDiagnostic::fixed(
                "redis: trying to push data before pipeline is initialized: unreachable",
            )
        })?;

        if let Some(val) = val {
            pipeline.set(key, val);
        } else {
            pipeline.del(key);
        }

        Ok(())
    }

    // Executes the transaction.
    fn batch_end(&mut self) -> AnyResult<()> {
        self.execute_pipeline()
            .map_err(|e| diagnostic(e, &self.redactor).into())
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}
