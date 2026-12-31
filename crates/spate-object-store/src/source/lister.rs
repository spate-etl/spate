//! A one-pass lister for a feed job: it compares the job fingerprint at the
//! job location, or creates it when there is none after deleting a
//! checkpoint there, deletes an end marker an earlier run left, then
//! publishes the listed objects, after the lister's checkpoint when it
//! matched the fingerprint, and writes the end marker. Small objects read
//! whole share units, which [`Packer`] packs; the lister publishes the open
//! unit before each checkpoint write and at the end, so a checkpoint never
//! passes a key in an unconfirmed unit.
//!
//! The checkpoint is the last listed key whose units, and those of every key
//! listed before it, the feed has confirmed. The lister rewrites it at most
//! once each [`CHECKPOINT_EVERY`] listed keys and once at the end. It
//! publishes nothing for an object of size 0, publishes each object whose key
//! the S3 client cannot address as one whole unit of its own, and
//! checkpoints at neither. It writes the end marker after the feed confirmed every unit of
//! the run and the last checkpoint is written. `S3Source::list_once` runs it
//! for a lister run, and a solo run on the in-process feed runs it with no
//! location.

use crate::connector::addressable;
use crate::source::error::store_error;
use crate::source::fetch::{MAX_ATTEMPTS, ObjectEntry, RetryBudget, event_time_rfc3339};
use crate::source::location::{
    LOCATION_OBJECT_MAX_BYTES, Location, compare, io_error, read_error, read_object, starts_with,
};
use crate::source::split::{Packing, SplitError};
use crate::source::unit::{Minted, Packer, alone_units};
use crate::{ListedObject, UnaddressableKeys};
use futures_util::stream::BoxStream;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutPayload};
use spate_core::error::{ErrorClass, SourceError};
use spate_core::feed::{Confirmation, Feed, FeedErrorKind, Unit};
use spate_core::hash::{QualityMap, QualitySet};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// The most publishes the lister leaves unconfirmed at once. At least one
/// SQS send batch of 10.
pub(crate) const LISTER_IN_FLIGHT: usize = 32;

/// How many keys the lister lists after a checkpoint write before it writes a
/// moved checkpoint again, ahead of the next key: the largest `ListObjectsV2`
/// page AWS returns. A store whose pages hold at most this many keys sees at
/// most one write per page, and one more when the listing ends.
pub(crate) const CHECKPOINT_EVERY: usize = 1000;

/// How many times the lister publishes one unit the feed rejects as
/// retryable before the run fails.
pub(crate) const LISTER_PUBLISH_ATTEMPTS: u32 = 5;

/// The lister's first wait before it publishes a rejected unit again, or
/// sends a failed store request again: the crate's [`RETRY_BASE`](crate::source::fetch::RETRY_BASE).
pub(crate) const LISTER_RETRY_BASE: Duration = super::fetch::RETRY_BASE;

/// One lister run over a listing prefix.
pub(crate) struct Lister {
    /// The store the source reads.
    pub(crate) store: Arc<dyn ObjectStore>,
    /// `store`'s client, listing one page per call. `None` lists through
    /// `store`, whose listing cannot go on after an error.
    pub(crate) pages: Option<Arc<dyn PaginatedListStore>>,
    /// The listing prefix within `store`.
    pub(crate) prefix: Path,
    /// How each object is cut into units.
    pub(crate) packing: Packing,
    /// Where the units go.
    pub(crate) feed: Arc<dyn Feed>,
    /// The job location and its store; `None` on the in-process feed.
    pub(crate) location: Option<(Arc<dyn ObjectStore>, Location)>,
    /// Whether `store` lists the keys after an offset with `start-after`.
    /// Without it the run keeps no checkpoint.
    pub(crate) resume: bool,
    /// How many keys are listed after a checkpoint write before a moved
    /// checkpoint is written again.
    pub(crate) checkpoint_every: usize,
    /// The objects the S3 client takes out of `store`'s listing pages.
    pub(crate) unaddressable: Option<UnaddressableKeys>,
    /// The job fingerprint this run writes.
    pub(crate) fingerprint: String,
    /// The first wait before a unit the feed rejected as retryable is
    /// published again, and before a failed store request is sent again.
    pub(crate) retry_base: Duration,
}

/// A publish the lister has not settled: the unit, kept to publish again,
/// the first object it names and how many it names, and the feed's
/// confirmation.
struct Pending {
    unit: Unit,
    first_key: String,
    objects: usize,
    confirmation: Confirmation,
}

/// What a listing published.
#[derive(Clone, Copy, Default)]
struct Published {
    units: usize,
    objects: usize,
}

/// What the fingerprint write found at the location.
enum Fingerprint {
    Created,
    Matched,
}

impl Lister {
    /// Read the fingerprint and compare it, or delete a checkpoint and create
    /// the fingerprint when there is none, read the checkpoint beside a
    /// fingerprint it matched, delete an earlier end marker, then publish
    /// every listed object's units in the order the store lists them, a unit
    /// of several objects in the order of its first, after the checkpoint
    /// when there is one. An object the S3 client cannot address is
    /// published before the next key the listing yields after its page is
    /// fetched, or when the listing ends, ahead of any key listed before it
    /// on that page or still waiting in the open unit. With a location, it then writes the end
    /// marker, holding an id fresh to this run, once the feed has confirmed
    /// every unit and the last checkpoint is written. A unit the feed rejects
    /// as retryable is published again in its place, up to
    /// [`LISTER_PUBLISH_ATTEMPTS`] times. A listing page and a step at the
    /// location that fail as retryable get up to [`MAX_ATTEMPTS`] attempts
    /// each.
    ///
    /// # Errors
    ///
    /// Fatal when the location holds another fingerprint, when its store
    /// cannot create an object conditionally, and when the checkpoint is not
    /// a key under the listing prefix. A publish the feed refuses or still
    /// rejects after the last attempt, and a store request that is refused or
    /// still fails after its last attempt, carry their own class.
    pub(crate) async fn run(self) -> Result<(), SourceError> {
        let mut start = None;
        if let Some((store, location)) = &self.location {
            // Repeated from its read, so a repeat finds a fingerprint another
            // lister wrote since the last attempt.
            let found = self
                .retried(|| claim_location(store.as_ref(), location, &self.fingerprint))
                .await?;
            if !self.resume {
                tracing::warn!(
                    location = %location.shown(),
                    "the store does not list keys after an offset in its own order, so this \
                     lister run keeps no checkpoint and lists the whole prefix"
                );
            } else if let Fingerprint::Matched = found {
                start = self
                    .retried(|| read_checkpoint(store.as_ref(), location, &self.prefix))
                    .await?;
            }
            // Before the first publish, so no worker of this run can read a
            // marker an earlier run left.
            self.retried(|| delete_end(store.as_ref(), location))
                .await?;
        }
        let published = self.publish_listing(start).await?;
        if let Some((store, location)) = &self.location {
            let run = uuid::Uuid::new_v4().simple().to_string();
            self.retried(|| write_end(store.as_ref(), location, &run))
                .await?;
            tracing::info!(
                location = %location.shown(),
                run = %run,
                units = published.units,
                objects = published.objects,
                "wrote the end marker at the job location after the feed confirmed every unit \
                 of this lister run"
            );
        } else {
            tracing::info!(
                units = published.units,
                objects = published.objects,
                "listed the prefix into the feed, which confirmed every unit"
            );
        }
        Ok(())
    }

    /// Publish the listing after `start` and return the units and objects
    /// it published.
    async fn publish_listing(&self, start: Option<Path>) -> Result<Published, SourceError> {
        let mut pending: VecDeque<Pending> = VecDeque::new();
        let mut published = Published::default();
        let mut packer = Packer::new(self.packing);
        let mut listing = self.listing(start.as_ref());
        let mut written = start;
        let mut candidate: Option<Path> = None;
        let mut since_write = 0;
        // Object keys are chosen by whoever writes the bucket.
        let mut unaddressable_seen = QualitySet::default();
        while let Some(meta) = listing.next().await {
            let meta = meta?;
            // A page is fetched before its first key is yielded, so every
            // unaddressable object up to this page is recorded.
            self.publish_unaddressable(&mut pending, &mut unaddressable_seen, &mut published)
                .await?;
            if since_write >= self.checkpoint_every && candidate != written {
                // The open unit holds keys up to the candidate, so it is
                // published and confirmed before the checkpoint passes them.
                if let Some(minted) = packer.close() {
                    self.publish_unit(minted, &mut pending, &mut published)
                        .await?;
                }
                self.settle_all(&mut pending).await?;
                self.write_checkpoint(candidate.as_ref()).await?;
                written.clone_from(&candidate);
                since_write = 0;
            }
            since_write += 1;
            if meta.size == 0 {
                tracing::debug!(key = %meta.location, "not publishing an empty object");
                continue;
            }
            let entry = ObjectEntry {
                key: meta.location.to_string(),
                size: meta.size,
                etag: meta.e_tag,
                last_modified_ms: super::fetch::event_time_ms(
                    meta.last_modified.timestamp_millis(),
                ),
            };
            let fits =
                addressable(&entry.key) && entry.key.len() as u64 <= LOCATION_OBJECT_MAX_BYTES;
            for minted in packer.push(entry) {
                self.publish_unit(minted, &mut pending, &mut published)
                    .await?;
            }
            if fits {
                candidate = Some(meta.location);
            }
        }
        self.publish_unaddressable(&mut pending, &mut unaddressable_seen, &mut published)
            .await?;
        if let Some(minted) = packer.close() {
            self.publish_unit(minted, &mut pending, &mut published)
                .await?;
        }
        self.settle_all(&mut pending).await?;
        if candidate.is_some() && candidate != written {
            self.write_checkpoint(candidate.as_ref()).await?;
        }
        Ok(published)
    }

    /// Every object under the prefix that lists after `start`, in the order the
    /// store lists them.
    fn listing(
        &self,
        start: Option<&Path>,
    ) -> BoxStream<'_, Result<object_store::ObjectMeta, SourceError>> {
        let Some(pages) = &self.pages else {
            return match start {
                Some(after) => self.store.list_with_offset(Some(&self.prefix), after),
                None => self.store.list(Some(&self.prefix)),
            }
            .map_err(|e| self.listing_error(&e))
            .boxed();
        };
        // `ObjectStore::list` ends the prefix it is given with a delimiter,
        // and `PaginatedListStore` sends it as given.
        let prefix = (!self.prefix.as_ref().is_empty()).then(|| format!("{}/", self.prefix));
        let first = PaginatedListOptions {
            offset: start.map(Path::to_string),
            ..PaginatedListOptions::default()
        };
        futures_util::stream::try_unfold(
            (prefix, Some(first)),
            move |(prefix, options)| async move {
                let Some(options) = options else {
                    return Ok(None);
                };
                let page = self
                    .retried(|| async {
                        pages
                            .list_paginated(prefix.as_deref(), options.clone())
                            .await
                            .map_err(|e| self.listing_error(&e))
                    })
                    .await?;
                // An empty token names no page: `object_store` ends there too.
                let next = page
                    .page_token
                    .filter(|token| !token.is_empty())
                    .map(|token| PaginatedListOptions {
                        page_token: Some(token),
                        ..options
                    });
                let objects = futures_util::stream::iter(page.result.objects.into_iter().map(Ok));
                Ok(Some((objects, (prefix, next))))
            },
        )
        .try_flatten()
        .boxed()
    }

    fn listing_error(&self, e: &object_store::Error) -> SourceError {
        store_error(format_args!("listing {}", self.prefix), e)
    }

    /// Run `request` until it succeeds, fails with an error that is not
    /// retryable, or has failed [`MAX_ATTEMPTS`] times, on an object read's
    /// schedule from `retry_base`. The last failure's reason names the count.
    async fn retried<T, F>(&self, mut request: impl FnMut() -> F) -> Result<T, SourceError>
    where
        F: Future<Output = Result<T, SourceError>>,
    {
        let mut budget = RetryBudget::new(self.retry_base);
        loop {
            let e = match request().await {
                Err(e) if e.class() == ErrorClass::Retryable => e,
                done => return done,
            };
            let Some(delay) = budget.next_wait() else {
                return Err(
                    e.map_reason(|reason| format!("{reason}, after {MAX_ATTEMPTS} attempts"))
                );
            };
            tracing::warn!(
                attempt = budget.attempt,
                error = %spate_core::error::chain(&e),
                "a lister's store request failed; backing off and sending it again"
            );
            // Tokio's own timer, so a frozen test clock cannot hold a
            // retrying lister.
            tokio::time::sleep(delay).await;
        }
    }

    /// Publish `minted`, settling the oldest publish first when
    /// [`LISTER_IN_FLIGHT`] are unconfirmed, and count it in `published`.
    async fn publish_unit(
        &self,
        minted: Result<Minted, SplitError>,
        pending: &mut VecDeque<Pending>,
        published: &mut Published,
    ) -> Result<(), SourceError> {
        let Minted {
            unit,
            first_key,
            objects,
            listed,
        } = minted.map_err(|e| SourceError::fatal(format!("minting a unit: {e}")))?;
        if pending.len() == LISTER_IN_FLIGHT
            && let Some(oldest) = pending.pop_front()
        {
            self.settle(oldest).await?;
        }
        let confirmation = self.feed.publish(unit.clone());
        pending.push_back(Pending {
            unit,
            first_key,
            objects,
            confirmation,
        });
        published.units += 1;
        published.objects += listed;
        Ok(())
    }

    /// Wait for `pending`'s confirmation. A retryable rejection publishes the
    /// same unit again after a doubling wait, in the same place in the
    /// settling order, so no checkpoint passes it before it is confirmed.
    async fn settle(&self, pending: Pending) -> Result<(), SourceError> {
        let Pending {
            unit,
            first_key,
            objects,
            mut confirmation,
        } = pending;
        let mut attempt = 1;
        let mut backoff = super::fetch::retry_backoff(self.retry_base);
        loop {
            match confirmation.await {
                Ok(()) => return Ok(()),
                Err(e)
                    if e.kind() == FeedErrorKind::Retryable
                        && attempt < LISTER_PUBLISH_ATTEMPTS =>
                {
                    // Per retry, so DEBUG; a unit that exhausts its attempts
                    // fails the run with the feed's error.
                    tracing::debug!(
                        key = ?first_key,
                        objects,
                        attempt,
                        error = %spate_core::error::chain(&e),
                        "the feed rejected a unit as retryable; publishing it again"
                    );
                    // Tokio's own timer, so a frozen test clock cannot hold
                    // a retrying publish.
                    tokio::time::sleep(backoff.next_delay()).await;
                    confirmation = self.feed.publish(unit.clone());
                    attempt += 1;
                }
                Err(e) => {
                    let reason = if objects == 1 {
                        format!("publishing unit {} for {first_key:?}", unit.id)
                    } else {
                        format!(
                            "publishing unit {} of {objects} objects from {first_key:?}",
                            unit.id
                        )
                    };
                    return Err(SourceError::from_class(e.class(), reason).with_source(e));
                }
            }
        }
    }

    /// Settle every pending publish, oldest first.
    async fn settle_all(&self, pending: &mut VecDeque<Pending>) -> Result<(), SourceError> {
        while let Some(oldest) = pending.pop_front() {
            self.settle(oldest).await?;
        }
        Ok(())
    }

    /// Publish each object the S3 client took out of the listing so far, one
    /// whole unit each, which poisons on its first read. A key in `seen` was
    /// published from an earlier page and is not published again.
    async fn publish_unaddressable(
        &self,
        pending: &mut VecDeque<Pending>,
        seen: &mut QualitySet<String>,
        published: &mut Published,
    ) -> Result<(), SourceError> {
        let Some(keys) = &self.unaddressable else {
            return Ok(());
        };
        for entry in largest_per_key(keys.take().into_iter().map(listed_entry).collect()) {
            if entry.size == 0 {
                tracing::debug!(key = ?entry.key, "not publishing an empty object whose key the store cannot address");
                continue;
            }
            if !seen.insert(entry.key.clone()) {
                continue;
            }
            for minted in alone_units(entry, self.packing) {
                self.publish_unit(minted, pending, published).await?;
            }
        }
        Ok(())
    }

    /// Overwrite the checkpoint with `key`.
    async fn write_checkpoint(&self, key: Option<&Path>) -> Result<(), SourceError> {
        let (Some((store, location)), Some(key)) = (&self.location, key) else {
            return Ok(());
        };
        if !self.resume {
            return Ok(());
        }
        let object = location.checkpoint();
        self.retried(|| async {
            store
                .put(&object, PutPayload::from(key.as_ref().to_owned()))
                .await
                .map(|_| ())
                .map_err(|e| io_error(location, &object, &e))
        })
        .await
    }
}

/// The entry for an object a listing page named, with the event time its
/// `LastModified` gives.
fn listed_entry(object: ListedObject) -> ObjectEntry {
    ObjectEntry {
        last_modified_ms: event_time_rfc3339(&object.last_modified),
        key: object.key,
        size: object.size,
        etag: object.etag,
    }
}

/// `entries` in their order with one entry per key, the largest, or the
/// first of the largest. XML end-of-line handling decodes keys that differ
/// only in CR, LF or CRLF to one key, and an empty one must not hide one with
/// records.
fn largest_per_key(entries: Vec<ObjectEntry>) -> Vec<ObjectEntry> {
    let mut kept: Vec<ObjectEntry> = Vec::with_capacity(entries.len());
    // Object keys are chosen by whoever writes the bucket.
    let mut at: QualityMap<String, usize> =
        QualityMap::with_capacity_and_hasher(entries.len(), Default::default());
    for entry in entries {
        match at.get(&entry.key) {
            Some(&i) if entry.size > kept[i].size => kept[i] = entry,
            Some(_) => {}
            None => {
                at.insert(entry.key.clone(), kept.len());
                kept.push(entry);
            }
        }
    }
    kept
}

/// Compare the fingerprint at `location` with `mine`. When there is none,
/// delete a checkpoint there and create the fingerprint.
async fn claim_location(
    store: &dyn ObjectStore,
    location: &Location,
    mine: &str,
) -> Result<Fingerprint, SourceError> {
    // Decided by the read, since a store that ignores `If-None-Match` answers
    // a create over an existing object 200.
    if let Some(stored) = read_object(store, location, &location.fingerprint()).await? {
        compare(location, mine, &stored)?;
        return Ok(Fingerprint::Matched);
    }
    // A checkpoint beside no fingerprint is not this job's. It goes before the
    // create, so a run that stops between the two never leaves it beside a
    // fingerprint, and a run that keeps none still deletes it for a later run
    // that does.
    delete_checkpoint(store, location).await?;
    write_fingerprint(store, location, mine).await
}

/// Create the fingerprint object, or compare the one already there.
async fn write_fingerprint(
    store: &dyn ObjectStore,
    location: &Location,
    mine: &str,
) -> Result<Fingerprint, SourceError> {
    let object = location.fingerprint();
    // A second pass covers a fingerprint deleted between the refused
    // create and the read.
    for _ in 0..2 {
        let put = store
            .put_opts(
                &object,
                PutPayload::from(mine.to_owned()),
                PutMode::Create.into(),
            )
            .await;
        match put {
            Ok(_) => return Ok(Fingerprint::Created),
            Err(object_store::Error::AlreadyExists { .. }) => {
                if let Some(stored) = read_object(store, location, &object).await? {
                    return compare(location, mine, &stored).map(|()| Fingerprint::Matched);
                }
            }
            Err(object_store::Error::NotImplemented { .. }) => {
                return Err(location.fatal(
                    &object,
                    "the store client has conditional put turned off, and the lister creates \
                     the fingerprint only if it is absent; remove `aws_conditional_put: \
                     disabled` from the `s3` store's `object_store`",
                ));
            }
            Err(e) => return Err(io_error(location, &object, &e)),
        }
    }
    Err(location.fatal(
        &object,
        "it was reported present and then read as absent twice; another lister is writing \
         this location",
    ))
}

/// Read the checkpoint, the key to list after, or `None` when there is none.
///
/// # Errors
///
/// Fatal for a body that is not UTF-8, not a key `object_store` addresses
/// under its own name, or not a key under `prefix`.
async fn read_checkpoint(
    store: &dyn ObjectStore,
    location: &Location,
    prefix: &Path,
) -> Result<Option<Path>, SourceError> {
    let object = location.checkpoint();
    let Some(body) = read_object(store, location, &object).await? else {
        return Ok(None);
    };
    let key = std::str::from_utf8(&body)
        .ok()
        .filter(|key| addressable(key))
        .and_then(|key| Path::parse(key).ok())
        .filter(|key| starts_with(key, prefix) && key.parts().count() > prefix.parts().count());
    let Some(key) = key else {
        let shown = String::from_utf8_lossy(&body);
        return Err(location.fatal(
            &object,
            format_args!(
                "it holds {shown:?}, which is not a key under the listing prefix {:?}; \
                 delete it and the lister lists the prefix from the start",
                prefix.as_ref()
            ),
        ));
    };
    tracing::info!(
        location = %location.shown(),
        key = ?key.as_ref(),
        "resuming the listing after the lister's checkpoint"
    );
    Ok(Some(key))
}

/// Delete the checkpoint, if there is one.
async fn delete_checkpoint(
    store: &dyn ObjectStore,
    location: &Location,
) -> Result<(), SourceError> {
    let object = location.checkpoint();
    match store.head(&object).await {
        Ok(_) => {}
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(read_error(location, &object, &e)),
    }
    match store.delete(&object).await {
        // Gone already: what the delete was for.
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(io_error(location, &object, &e)),
    }
    tracing::info!(
        location = %location.shown(),
        "deleted a checkpoint beside no job fingerprint; the lister lists the whole prefix"
    );
    Ok(())
}

/// Delete the end marker, if there is one.
async fn delete_end(store: &dyn ObjectStore, location: &Location) -> Result<(), SourceError> {
    let end = location.end();
    match store.head(&end).await {
        Ok(_) => {}
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(read_error(location, &end, &e)),
    }
    match store.delete(&end).await {
        // Gone already: what the delete was for.
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(io_error(location, &end, &e)),
    }
    tracing::info!(
        location = %location.shown(),
        "deleted the end marker an earlier lister run left at the job location"
    );
    Ok(())
}

/// Write the end marker, `run=<run>` and a newline. An overwrite, which
/// `object_store` retries as idempotent, since a conditional create applied
/// before a lost reply would fail its own retry.
async fn write_end(
    store: &dyn ObjectStore,
    location: &Location,
    run: &str,
) -> Result<(), SourceError> {
    let end = location.end();
    store
        .put(&end, PutPayload::from(format!("run={run}\n")))
        .await
        .map_err(|e| io_error(location, &end, &e))?;
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test task ends when the test's runtime drops"
)]
#[cfg(test)]
mod tests;
