// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod coalesced_range_stream;

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fmt, io};

use futures::stream::BoxStream;
use quickwit_common::uri::Uri;
use quickwit_config::StorageTimeoutPolicy;
use tantivy::directory::OwnedBytes;
use tokio::io::AsyncRead;

use crate::debouncer::StorageDebouncer;
use crate::storage_cache::{get_slice_from_storage_cache, try_get_slice_from_storage_cache};
use crate::timeout_and_retry::retry_with_timeout;
use crate::{SearchSplitCache, Storage, StorageErrorKind, StorageResult};

/// Per-request download counters tracked by [`SplitStorageReader`].
///
/// `bytes` accumulates the size of every successfully fulfilled backend download; `requests`
/// counts each backend read request. Cache hits (`storage_cache`, `split_cache`, hotcache,
/// short-lived cache) return before reaching the backend, so the counters measure downloads
/// from object storage.
#[derive(Debug, Default)]
pub struct DownloadCounters {
    bytes: AtomicU64,
    requests: AtomicU64,
}

impl DownloadCounters {
    /// Snapshots the current counters as `(bytes, requests)`.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Relaxed),
            self.requests.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn record_read(&self, num_bytes: u64) {
        self.bytes.fetch_add(num_bytes, Ordering::Relaxed);
        self.requests.fetch_add(1, Ordering::Relaxed);
    }
}

/// Static read pipeline for immutable split files in object storage.
///
/// Every read passes through the configured stages in a fixed order:
///
/// 1. `storage_cache` (`feuer::Cache`, canonical slice cache; checked per range in
///    [`Self::stream_ranges`] only when fewer than 10 ranges are requested)
/// 2. `split_cache` (`SearchSplitCache`, optional whole-split local disk cache)
/// 3. range coalescing (for [`Self::stream_ranges`], bridging nearby gaps right above `debouncer`)
/// 4. `debouncer` (`StorageDebouncer`, skipped for `storage_cache` buffered reads because `feuer`
///    already deduplicates concurrent misses node-globally)
/// 5. `timeout_policy` (retries fresh backend attempts inside the debounced work)
/// 6. `download_counters` (counts successful downloads from `backend`)
/// 7. `backend` (`Arc<dyn Storage>`)
///
/// Deliberately does not implement [`Storage`]: it only exposes immutable split reads.
#[derive(Clone)]
pub struct SplitStorageReader {
    backend: Arc<dyn Storage>,
    storage_cache: Option<feuer::Cache>,
    split_cache: Option<Arc<SearchSplitCache>>,
    debouncer: Option<Arc<StorageDebouncer>>,
    timeout_policy: Option<StorageTimeoutPolicy>,
    download_counters: Arc<DownloadCounters>,
}

impl fmt::Debug for SplitStorageReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SplitStorageReader")
            .field("uri", self.backend.uri())
            .field("storage_cache", &self.storage_cache.is_some())
            .field("split_cache", &self.split_cache.is_some())
            .field("debouncer", &self.debouncer.is_some())
            .field("timeout_policy", &self.timeout_policy)
            .field("download_counters", &self.download_counters.snapshot())
            .finish()
    }
}

impl SplitStorageReader {
    /// Creates a reader directly backed by `backend` with no cache, debouncer, or timeout policy.
    pub fn new(backend: Arc<dyn Storage>) -> Self {
        Self {
            backend,
            storage_cache: None,
            split_cache: None,
            debouncer: None,
            timeout_policy: None,
            download_counters: Arc::new(DownloadCounters::default()),
        }
    }

    /// Configures the canonical exact-slice cache (`feuer::Cache`).
    pub fn with_storage_cache(mut self, storage_cache: feuer::Cache) -> Self {
        self.storage_cache = Some(storage_cache);
        self
    }

    /// Configures the optional whole-split local disk cache (`SearchSplitCache`).
    pub fn with_split_cache(mut self, split_cache: Arc<SearchSplitCache>) -> Self {
        self.split_cache = Some(split_cache);
        self
    }

    /// Configures concurrent read deduplication.
    pub fn with_debouncer(mut self, debouncer: Arc<StorageDebouncer>) -> Self {
        self.debouncer = Some(debouncer);
        self
    }

    /// Configures timeout-and-retry behavior for backend slice and stream-open calls.
    pub fn with_timeout_policy(mut self, timeout_policy: StorageTimeoutPolicy) -> Self {
        self.timeout_policy = Some(timeout_policy);
        self
    }

    /// Returns the download counters shared by this reader and its clones.
    pub fn download_counters(&self) -> &Arc<DownloadCounters> {
        &self.download_counters
    }

    /// Returns the root URI of the underlying storage backend.
    pub fn uri(&self) -> &Uri {
        self.backend.uri()
    }

    /// Returns the total byte size of an object in the underlying storage backend.
    pub async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.backend.file_num_bytes(path).await
    }

    /// Reads an exact byte slice through the configured cache, debouncer, timeout/retry, and
    /// backend pipeline.
    pub async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        if let Some(cache) = &self.storage_cache {
            let backend = self.backend.clone();
            let split_cache = self.split_cache.clone();
            let timeout_policy = self.timeout_policy.clone();
            let download_counters = self.download_counters.clone();
            let path_owned = path.to_owned();
            let range_clone = range.clone();
            return get_slice_from_storage_cache(
                cache,
                self.backend.uri(),
                path,
                range,
                move |buffer| {
                    Box::pin(async move {
                        if let Some(split_cache) = &split_cache
                            && let Some(bytes) = split_cache
                                .get_slice(backend.uri(), &path_owned, range_clone.clone())
                                .await
                        {
                            if bytes.len() != buffer.len() {
                                return Err(StorageErrorKind::Io.with_error(anyhow::anyhow!(
                                    "split cache returned {} bytes for range {range_clone:?}",
                                    bytes.len()
                                )));
                            }
                            buffer.copy_from_slice(&bytes);
                            return Ok(());
                        }
                        fetch_slice_into_with_timeout(
                            backend.as_ref(),
                            timeout_policy.as_ref(),
                            &path_owned,
                            range_clone,
                            buffer,
                        )
                        .await?;
                        download_counters.record_read(buffer.len() as u64);
                        Ok(())
                    })
                },
            )
            .await;
        }
        if let Some(split_cache) = &self.split_cache
            && let Some(bytes) = split_cache
                .get_slice(self.backend.uri(), path, range.clone())
                .await
        {
            return Ok(bytes);
        }
        self.fetch_slice_uncached(path, range).await
    }

    /// Streams an exact byte slice through the configured pipeline.
    ///
    /// Cache hits in `storage_cache` or `split_cache` are served directly. Cache misses stream
    /// through the configured debouncer and timeout/retry without inserting into `storage_cache`.
    pub async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        if range.is_empty() {
            return Ok(Box::new(tokio::io::empty()));
        }
        if let Some(cache) = &self.storage_cache
            && let Some(bytes) =
                try_get_slice_from_storage_cache(cache, self.backend.uri(), path, &range).await?
        {
            return Ok(Box::new(io::Cursor::new(bytes)));
        }
        self.get_slice_stream_uncached(path, range).await
    }

    /// Streams multiple byte ranges from `path` in input order, coalescing nearby ranges right
    /// above `debouncer`.
    ///
    /// When `storage_cache` is configured and fewer than 10 ranges are requested, each range is
    /// checked in `storage_cache` first (serving hits without touching the backend) and only
    /// misses are coalesced and streamed without inserting into `storage_cache`. Larger range
    /// lists skip `storage_cache` lookups and coalesce directly.
    pub fn stream_ranges<'a>(
        &'a self,
        path: &'a Path,
        ranges: Box<dyn Iterator<Item = Range<usize>> + Send>,
    ) -> BoxStream<'a, io::Result<OwnedBytes>> {
        coalesced_range_stream::stream_ranges(self, path, ranges)
    }

    pub(super) async fn get_slice_stream_uncached(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        if let Some(split_cache) = &self.split_cache
            && let Some(stream) = split_cache
                .get_slice_stream(self.backend.uri(), path, range.clone())
                .await
        {
            return Ok(stream);
        }
        let range_len = range.len() as u64;
        let stream = match &self.debouncer {
            Some(debouncer) => {
                let backend = self.backend.clone();
                let timeout_policy = self.timeout_policy.clone();
                let path_owned = path.to_owned();
                let range_clone = range.clone();
                debouncer
                    .get_slice_stream(self.backend.uri(), path, range, move || async move {
                        open_slice_stream_with_timeout(
                            backend.as_ref(),
                            timeout_policy.as_ref(),
                            &path_owned,
                            range_clone,
                        )
                        .await
                    })
                    .await?
            }
            None => {
                open_slice_stream_with_timeout(
                    self.backend.as_ref(),
                    self.timeout_policy.as_ref(),
                    path,
                    range,
                )
                .await?
            }
        };
        self.download_counters.record_read(range_len);
        Ok(stream)
    }

    async fn fetch_slice_uncached(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<OwnedBytes> {
        let bytes = match &self.debouncer {
            Some(debouncer) => {
                let backend = self.backend.clone();
                let timeout_policy = self.timeout_policy.clone();
                let path_owned = path.to_owned();
                let range_clone = range.clone();
                debouncer
                    .get_slice(self.backend.uri(), path, range, move || async move {
                        fetch_slice_with_timeout(
                            backend.as_ref(),
                            timeout_policy.as_ref(),
                            &path_owned,
                            range_clone,
                        )
                        .await
                    })
                    .await?
            }
            None => {
                fetch_slice_with_timeout(
                    self.backend.as_ref(),
                    self.timeout_policy.as_ref(),
                    path,
                    range,
                )
                .await?
            }
        };
        self.download_counters.record_read(bytes.len() as u64);
        Ok(bytes)
    }
}

async fn fetch_slice_with_timeout(
    backend: &dyn Storage,
    timeout_policy: Option<&StorageTimeoutPolicy>,
    path: &Path,
    range: Range<usize>,
) -> StorageResult<OwnedBytes> {
    match timeout_policy {
        Some(policy) => {
            retry_with_timeout(
                backend,
                policy,
                path,
                range.len(),
                range.len(),
                &mut (),
                |storage, path, _| storage.get_slice(path, range.clone()),
            )
            .await
        }
        None => backend.get_slice(path, range).await,
    }
}

async fn fetch_slice_into_with_timeout(
    backend: &dyn Storage,
    timeout_policy: Option<&StorageTimeoutPolicy>,
    path: &Path,
    range: Range<usize>,
    buffer: &mut [u8],
) -> StorageResult<()> {
    match timeout_policy {
        Some(policy) => {
            // The timeout covers the whole body read. Each retry overwrites the same buffer,
            // and cancellation drops the previous stream.
            retry_with_timeout(
                backend,
                policy,
                path,
                range.len(),
                range.len(),
                buffer,
                |storage, path, buffer| storage.get_slice_into(path, range.clone(), buffer),
            )
            .await
        }
        None => backend.get_slice_into(path, range, buffer).await,
    }
}

async fn open_slice_stream_with_timeout(
    backend: &dyn Storage,
    timeout_policy: Option<&StorageTimeoutPolicy>,
    path: &Path,
    range: Range<usize>,
) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
    match timeout_policy {
        Some(policy) => {
            // Only opening the stream is timed and retried. Mid-body stalls rely on outer
            // deadlines.
            retry_with_timeout(
                backend,
                policy,
                path,
                range.len(),
                0,
                &mut (),
                |storage, path, _| storage.get_slice_stream(path, range.clone()),
            )
            .await
        }
        None => backend.get_slice_stream(path, range).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RamStorageBuilder;

    #[tokio::test]
    async fn test_download_counters_track_slice_and_stream_misses_and_skip_cache_hits() {
        let backend = Arc::new(
            RamStorageBuilder::default()
                .put("foo", b"hello world")
                .build(),
        );
        let cache = feuer::Cache::builder()
            .memory_capacity(1024)
            .open()
            .unwrap();
        let reader = SplitStorageReader::new(backend).with_storage_cache(cache);
        let counters = reader.download_counters().clone();

        assert_eq!(
            reader
                .get_slice(Path::new("foo"), 0..5)
                .await
                .unwrap()
                .as_slice(),
            b"hello"
        );
        assert_eq!(counters.snapshot(), (5, 1));

        // Second read hits storage_cache and must not increment download counters.
        assert_eq!(
            reader
                .get_slice(Path::new("foo"), 0..5)
                .await
                .unwrap()
                .as_slice(),
            b"hello"
        );
        assert_eq!(counters.snapshot(), (5, 1));

        // Streaming the cached range hits storage_cache and does not increment counters.
        let _cached_stream = reader
            .get_slice_stream(Path::new("foo"), 0..5)
            .await
            .unwrap();
        assert_eq!(counters.snapshot(), (5, 1));

        // Streaming an uncached range misses and increments counters.
        let _missed_stream = reader
            .get_slice_stream(Path::new("foo"), 6..11)
            .await
            .unwrap();
        assert_eq!(counters.snapshot(), (10, 2));

        // Failed reads and metadata calls must not increment counters.
        assert!(reader.get_slice(Path::new("missing"), 0..5).await.is_err());
        assert_eq!(reader.file_num_bytes(Path::new("foo")).await.unwrap(), 11);
        assert_eq!(counters.snapshot(), (10, 2));
    }
}
