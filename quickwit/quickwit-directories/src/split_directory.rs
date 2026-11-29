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

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fmt, io};

use async_trait::async_trait;
use futures::stream::BoxStream;
use quickwit_storage::{OwnedBytes, SplitBundle};
use tantivy::directory::FileHandle;
use tantivy::directory::error::OpenReadError;
use tantivy::{Directory, HasLen};
use tracing::{error, instrument};

use crate::MemoryReserver;
use crate::byte_range_cache::{ByteRangeCache, FileByteRangeCache};
use crate::hotcache::{StaticDirectoryCache, StaticSliceCache};

/// Configuration for the per-split short-lived cache inside [`SplitDirectory`].
#[derive(Clone, Default)]
pub enum ShortLivedCache {
    /// No short-lived cache. Hotcache misses read directly from [`SplitBundle`].
    #[default]
    Disabled,
    /// Caches hotcache misses in memory for the lifetime of this split search.
    ///
    /// When `memory_reserver` is set, async cache misses reserve memory before reading from
    /// storage and keep only the bytes actually added to the cache.
    Enabled {
        /// Optional warmup memory budget reserver held for the lifetime of this directory.
        memory_reserver: Option<Arc<dyn MemoryReserver>>,
    },
}

/// Static Tantivy [`Directory`] over a [`SplitBundle`].
///
/// Every read passes through a fixed pipeline where the hotcache is consulted first:
///
/// - Sync `read_bytes`: `hotcache` -> `short_lived_cache` -> unsupported-sync-read error
/// - Async `read_bytes_async`: `hotcache` -> `short_lived_cache` (with optional [`MemoryReserver`])
///   -> [`SplitBundle::get_slice`]
/// - Streaming `stream_ranges`: bypasses `hotcache` and `short_lived_cache` ->
///   [`SplitBundle::stream_ranges`]
#[derive(Clone)]
pub struct SplitDirectory {
    inner: Arc<SplitDirectoryInner>,
}

struct SplitDirectoryInner {
    bundle: SplitBundle,
    hotcache: StaticDirectoryCache,
    short_lived_cache: Option<(ByteRangeCache, Option<Arc<dyn MemoryReserver>>)>,
}

impl fmt::Debug for SplitDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SplitDirectory(bundle={:?}, hotcache={:?})",
            self.inner.bundle, self.inner.hotcache
        )
    }
}

impl SplitDirectory {
    /// Opens a `SplitDirectory` over `bundle` using its serialized `hotcache_bytes` and an
    /// explicit [`ShortLivedCache`] mode.
    pub fn open(
        bundle: SplitBundle,
        hotcache_bytes: OwnedBytes,
        short_lived_cache: ShortLivedCache,
    ) -> anyhow::Result<Self> {
        let hotcache = StaticDirectoryCache::open(hotcache_bytes)?;
        let short_lived_cache = match short_lived_cache {
            ShortLivedCache::Disabled => None,
            ShortLivedCache::Enabled { memory_reserver } => {
                Some((ByteRangeCache::default(), memory_reserver))
            }
        };
        Ok(Self {
            inner: Arc::new(SplitDirectoryInner {
                bundle,
                hotcache,
                short_lived_cache,
            }),
        })
    }

    /// Returns the number of bytes currently held in the per-split short-lived cache, or `0` when
    /// the short-lived cache is disabled.
    pub fn short_lived_cache_num_bytes(&self) -> u64 {
        self.inner
            .short_lived_cache
            .as_ref()
            .map(|(cache, _)| cache.get_num_bytes())
            .unwrap_or(0)
    }

    /// Returns all files listed in the hotcache and their byte lengths.
    ///
    /// The actual hotcache payload is only a small fraction of these lengths.
    pub fn get_file_lengths(&self) -> Vec<(PathBuf, u64)> {
        self.inner.hotcache.get_file_lengths()
    }

    /// Returns the sum of all file lengths excluding doc store files.
    pub fn num_bytes_without_doc_store(&self) -> u64 {
        self.get_file_lengths()
            .iter()
            .filter(|(path, _)| !path.to_string_lossy().ends_with("store"))
            .map(|(_, file_length)| *file_length)
            .sum()
    }
}

struct SplitFileHandle {
    path: PathBuf,
    file_length: u64,
    bundle: SplitBundle,
    hotcache: Arc<StaticSliceCache>,
    short_lived_cache: Option<(FileByteRangeCache, Option<Arc<dyn MemoryReserver>>)>,
}

impl fmt::Debug for SplitFileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SplitFileHandle(path={:?}, bundle={:?})",
            self.path, self.bundle
        )
    }
}

impl HasLen for SplitFileHandle {
    fn len(&self) -> usize {
        self.file_length as usize
    }
}

#[async_trait]
impl FileHandle for SplitFileHandle {
    fn read_bytes(&self, byte_range: Range<usize>) -> io::Result<OwnedBytes> {
        if byte_range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        if let Some(found_bytes) = self.hotcache.try_read_bytes(byte_range.clone()) {
            return Ok(found_bytes);
        }
        if let Some((cache, _)) = &self.short_lived_cache
            && let Some(found_bytes) = cache.get_slice(byte_range)
        {
            return Ok(found_bytes);
        }
        Err(unsupported_sync_read(&self.path))
    }

    #[instrument(
        level = "debug",
        fields(path = %self.path.to_string_lossy(), byte_range_size = byte_range.end - byte_range.start),
        skip(self)
    )]
    async fn read_bytes_async(&self, byte_range: Range<usize>) -> io::Result<OwnedBytes> {
        if byte_range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        if let Some(found_bytes) = self.hotcache.try_read_bytes(byte_range.clone()) {
            return Ok(found_bytes);
        }
        let Some((cache, memory_reserver)) = &self.short_lived_cache else {
            return Ok(self.bundle.get_slice(&self.path, byte_range).await?);
        };
        if let Some(found_bytes) = cache.get_slice(byte_range.clone()) {
            return Ok(found_bytes);
        }
        let read_reservation = match memory_reserver {
            Some(reserver) => Some(reserver.reserve_memory(byte_range.len() as u64).await?),
            None => None,
        };
        let read_bytes = self
            .bundle
            .get_slice(&self.path, byte_range.clone())
            .await?;
        let num_added_bytes = cache.put_slice(byte_range, read_bytes.clone());
        if let Some(reservation) = read_reservation {
            reservation.keep(num_added_bytes);
        }
        Ok(read_bytes)
    }

    fn stream_ranges(
        &self,
        ranges: Box<dyn Iterator<Item = Range<usize>> + Send>,
    ) -> BoxStream<'_, io::Result<OwnedBytes>> {
        self.bundle.stream_ranges(&self.path, ranges)
    }
}

impl Directory for SplitDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let file_length = self
            .inner
            .hotcache
            .get_file_length(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned()))?;
        let short_lived_cache = self
            .inner
            .short_lived_cache
            .as_ref()
            .map(|(cache, memory_reserver)| (cache.get_file_cache(path), memory_reserver.clone()));
        Ok(Arc::new(SplitFileHandle {
            path: path.to_path_buf(),
            file_length,
            bundle: self.inner.bundle.clone(),
            hotcache: self.inner.hotcache.get_slice(path),
            short_lived_cache,
        }))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.inner.hotcache.get_file_length(path).is_some())
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let file_handle = self.get_file_handle(path)?;
        let len = file_handle.len();
        let owned_bytes = file_handle
            .read_bytes(0..len)
            .map_err(|io_error| OpenReadError::wrap_io_error(io_error, path.to_path_buf()))?;
        Ok(owned_bytes.as_slice().to_vec())
    }

    crate::read_only_directory!();
}

fn unsupported_sync_read(path: &Path) -> io::Error {
    let error =
        "unsupported operation: `SplitDirectory` only supports async reads for uncached data";
    error!(error, ?path);
    io::Error::other(format!("{error}: {}", path.display()))
}
