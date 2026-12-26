import unittest

from feldera import PipelineBuilder
from tests import TEST_CLIENT, runs_on_gen2
from tests.platform.helper import PipelineTestCase
from feldera.runtime_config import Resources, RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_WORKERS, FELDERA_TEST_NUM_HOSTS


# Test user-defined preprocessor
class TestUDP(PipelineTestCase):
    def test_local(self):
        sql = """
CREATE TABLE t (
    i INT,
    ti TINYINT,
    si SMALLINT,
    bi BIGINT,
    r REAL,
    d DOUBLE,
    bin VARBINARY,
    dt DATE,
    t TIME,
    ts TIMESTAMP,
    a INT ARRAY,
    b BOOLEAN,
    dc DECIMAL(7,2),
    s VARCHAR
) WITH ('connectors' = '[{
   "name": "t",
   "transport": {
      "name": "datagen",
      "config": {
         "seed": 1,
         "plan": [{
            "limit": 100000
         }]
      }
   },
   "preprocessor": [{
      "name": "logger",
      "message_oriented": true,
      "config": {}
   }]
}]');

CREATE MATERIALIZED VIEW v AS
SELECT * FROM t;
        """

        udfs = """
use tracing::info;
use std::sync::{Arc, Mutex};
use feldera_adapterlib::format::{ParseError, Splitter};
use feldera_adapterlib::preprocess::{
    Preprocessor, PreprocessorCreateError, PreprocessorFactory,
};
use feldera_types::preprocess::PreprocessorConfig;

pub struct LoggerPreprocessor {
   count: Arc<Mutex<u64>>,
}

impl Preprocessor for LoggerPreprocessor {
    fn process(&mut self, data: &[u8]) -> (Vec<u8>, Vec<ParseError>) {
        let mut count = self.count.lock().unwrap();
        *count += data.len() as u64;
        // Log a message if the counter has crossed a Megabyte boundary
        if *count / (1024 * 1024) > (*count - data.len() as u64) / (1024 * 1024) {
            info!("Processed {} bytes of data", *count);
        }
        (data.to_vec(), vec![])
    }

    fn fork(&self) -> Box<dyn Preprocessor> {
        Box::new(LoggerPreprocessor { count: Arc::clone(&self.count) })
    }

    fn splitter(&self) -> Option<Box<dyn Splitter>> {
        None
    }
}

pub struct LoggerPreprocessorFactory;

impl PreprocessorFactory for LoggerPreprocessorFactory {
    fn create(
        &self,
        _config: &PreprocessorConfig,
    ) -> Result<Box<dyn Preprocessor>, PreprocessorCreateError> {
        Ok(Box::new(LoggerPreprocessor { count: Arc::new(Mutex::new(0)) }))
    }
}
"""

        toml = """
tracing = { version = "0.1.40" }
"""
        if runs_on_gen2():
            udfs = """
use tracing::info;
use std::sync::{Arc, Mutex};
use feldera_udf::prelude::*;
use feldera_udf::{Context, Preprocessor, serde_json};

pub struct Logger {
   count: Arc<Mutex<u64>>,
}

#[feldera_udf(preprocessor = "logger")]
impl Preprocessor for Logger {
    fn create(_config: &serde_json::Value) -> Result<Self, UdfError> {
        Ok(Logger { count: Arc::new(Mutex::new(0)) })
    }

    fn fork(&self) -> Self {
        Logger { count: Arc::clone(&self.count) }
    }

    fn process(&mut self, data: &[u8], _: &mut Context) -> Result<Vec<u8>, UdfError> {
        let mut count = self.count.lock().unwrap();
        *count += data.len() as u64;
        // Log a message if the counter has crossed a Megabyte boundary
        if *count / (1024 * 1024) > (*count - data.len() as u64) / (1024 * 1024) {
            info!("Processed {} bytes of data", *count);
        }
        Ok(data.to_vec())
    }
}
"""

        pipeline = PipelineBuilder(
            TEST_CLIENT,
            name=self.register_for_cleanup("test_udps"),
            sql=sql,
            udf_rust=udfs,
            udf_toml=toml,
            # A 512 MB pool across 8 workers is the shape that used to fail:
            # the ad-hoc ORDER BY below pre-booked 64 MiB per worker, more
            # than the whole pool, before reading a row. Keep it small so the
            # test keeps covering that.
            runtime_config=RuntimeConfig(
                datafusion_memory_mb=512,
                resources=Resources(memory_mb_min=1024),
                workers=FELDERA_TEST_NUM_WORKERS,
                hosts=FELDERA_TEST_NUM_HOSTS,
            ),
        ).create_or_replace()

        pipeline.start_paused()
        pipeline.resume()

        pipeline.wait_for_completion()
        for log in pipeline.logs():
            # This will loop forever if the message is not found
            if "bytes of data" in log:
                break
        hash = pipeline.query_hash("SELECT * FROM v ORDER BY i, ti, si, bi")
        assert (
            hash == "C1B57E4FEE396A3AFE4DD80EE429D89B13790106F86DF5FC4B04F114320844E2"
        ), "Hash does not match"
        pipeline.stop(force=True)
        pipeline.delete(True)


if __name__ == "__main__":
    unittest.main()
