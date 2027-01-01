//! Uses an Amazon SQS queue as a work feed.
//!
//! [`SqsFeed`] is a [`Feed`](spate_core::feed::Feed) over one SQS standard
//! queue. A pipeline names it in its `feed:` section, beside the `sqs` store
//! the feed connects through, which [`SqsStoreConfig`] reads. `main()` builds
//! the feed from that section and its store with [`SqsFeed::from_section`],
//! and passes it to
//! [`Pipeline::with_feed`](spate_core::pipeline::Pipeline::with_feed). Code that builds
//! its pipeline without a file passes an [`SqsFeedConfig::new`] and an
//! [`SqsStoreConfig::new`] to [`SqsFeed::connect`]:
//!
//! ```yaml
//! stores:
//!   work-queue:
//!     sqs: {}
//! feed:
//!   store: work-queue
//!   sqs:
//!     queue_url: "https://sqs.eu-west-2.amazonaws.com/111122223333/jobs"
//!     visibility: 60s
//! ```
//!
//! ```no_run
//! use spate_core::pipeline::Pipeline;
//! use spate_core::config::PipelineConfig;
//! use spate_sqs::SqsFeed;
//! use std::sync::Arc;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let pipeline = Pipeline::from_config(PipelineConfig::from_path("pipeline.yaml".as_ref())?)?;
//! let section = pipeline.config().feed.clone().expect("the file names a feed");
//! let feed = SqsFeed::from_section(&section, &pipeline.io_handle())?;
//! let pipeline = pipeline.with_feed(Arc::new(feed));
//! # Ok(()) }
//! ```
//!
//! # Delivery
//!
//! - A received unit stays hidden from other readers for the visibility
//!   period, and the feed extends it every third of that period while the
//!   reader renews it. A unit the feed has received and not yet handed out
//!   is extended while the reader keeps calling the feed, and from a stop
//!   until the feed closes every unit handed out is. A reader that stops
//!   renewing loses its units at most one visibility period after their last
//!   extension, and SQS hands them to another reader.
//! - Once a stop begins, the feed receives nothing more. It sets each unit
//!   handed back to it, and each one received and not yet handed out,
//!   visible at once. When the runtime closes it, it sends the deletes still
//!   queued and sets each unit it still holds visible.
//! - A unit is deleted only when the reader acknowledges it. A failed unit is
//!   made visible at once, and the queue's redrive policy moves it to the
//!   dead-letter queue after `maxReceiveCount` receives. The feed never sends
//!   to the dead-letter queue itself.
//! - SQS keeps a message hidden for at most 12 hours from the receive that
//!   issued its receipt handle, and the feed clamps every extension to that
//!   hold.
//! - [`read_depth`](spate_core::feed::Feed::read_depth) reports the queue's
//!   or the dead-letter queue's approximate message counts. A bounded job's
//!   end check reads both, and the runtime reads the dead-letter queue's on
//!   every job. The queue's depth also counts the deletes and fails the feed
//!   has accepted and not yet sent. A `feed:` section that sets
//!   `settling_window` below one minute is refused, both by
//!   [`SqsFeedConfig::from_section`] and by the feed when the runtime or a
//!   lister run hands it the section.
//!
//! No AWS SDK type appears in this crate's public API.

mod arn;
mod client;
mod config;
mod credentials;
mod error;
mod feed;
mod metrics;
mod queue;
#[cfg(test)]
mod scripted;
mod startup;
mod store;
#[cfg(test)]
mod test_stub;

pub use config::SqsFeedConfig;
pub use feed::SqsFeed;
pub use store::SqsStoreConfig;
