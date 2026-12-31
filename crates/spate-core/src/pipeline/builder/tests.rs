use super::*;
use crate::config::ComponentConfig;
use crate::error::SinkError;
use crate::pipeline::fakes::{
    ChainMode, ChainShared, FakeChain, FakeSource, LaneSpec, Script, SourceLog, batches, null_sink,
    test_config, test_options,
};
use crate::record::PartitionId;
use crate::sink::{NullWriter, SealedBatch, SinkParts, SinkPoolConfig, test_chunk};
use crate::source::LaneId;
use serde_yaml::Value::Null;
use spate_test::{HANG, wait_until};
use std::sync::Mutex;
use std::time::Duration;

mod build;
mod claims;
mod run;
mod sink_metrics;
mod sink_settings;

fn fake_chain(shared: &Arc<ChainShared>, log: &Arc<Mutex<SourceLog>>) -> Box<dyn RunnableChain> {
    Box::new(FakeChain {
        shared: Arc::clone(shared),
        log: Arc::clone(log),
        mode: ChainMode::Ok,
        batches_seen: 0,
    })
}

/// A sink section for the `fake` backend with the framework `blocks`
/// beside it, as a YAML file would give it.
fn fake_section(blocks: &str) -> SinkSection {
    let mut keys: serde_yaml::Mapping = serde_yaml::from_str(blocks).expect("blocks yaml");
    keys.insert("fake".into(), serde_yaml::Value::Null);
    serde_yaml::from_value(serde_yaml::Value::Mapping(keys)).expect("a sink section")
}

fn chunk_of(target_bytes: usize) -> ChunkConfig {
    ChunkConfig {
        target_bytes,
        encode_policy: crate::error::ErrorPolicy::Skip,
    }
}
