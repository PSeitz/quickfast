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

use std::{fmt, io};

use async_trait::async_trait;

/// Returned when reserving memory would go over the warmup memory limit of a split search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfMemoryError;

impl fmt::Display for OutOfMemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "out of warmup memory")
    }
}

impl std::error::Error for OutOfMemoryError {}

impl From<OutOfMemoryError> for io::Error {
    fn from(out_of_memory_error: OutOfMemoryError) -> io::Error {
        io::Error::new(io::ErrorKind::OutOfMemory, out_of_memory_error)
    }
}

/// Memory reserved for a read in progress.
///
/// Released on drop, except the bytes passed to `keep` once the read bytes are in the cache.
/// So the memory is also released if the read fails, panics, or if its future is dropped.
#[must_use = "dropping a memory reservation releases its memory right away"]
pub struct MemoryReservation<'a> {
    memory_reserver: &'a dyn MemoryReserver,
    /// Bytes released on drop.
    num_bytes: u64,
}

impl<'a> MemoryReservation<'a> {
    /// Creates a memory reservation that releases `num_bytes` on drop.
    ///
    /// Contract: only called by `memory_reserver`, from
    /// [`MemoryReserver::reserve_memory`], for `num_bytes` it has just reserved. A reservation
    /// created for bytes that were not reserved would release them anyway.
    pub fn new(memory_reserver: &'a dyn MemoryReserver, num_bytes: u64) -> MemoryReservation<'a> {
        MemoryReservation {
            memory_reserver,
            num_bytes,
        }
    }

    /// Keeps `num_kept_bytes` reserved and releases the rest.
    pub fn keep(mut self, num_kept_bytes: u64) {
        debug_assert!(
            num_kept_bytes <= self.num_bytes,
            "cannot keep more bytes than reserved"
        );
        self.num_bytes = self.num_bytes.saturating_sub(num_kept_bytes);
    }
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        if self.num_bytes > 0 {
            self.memory_reserver.release_memory(self.num_bytes);
        }
    }
}

/// Reserves memory for the data a [`crate::SplitDirectory`] downloads and keeps in its
/// short-lived cache.
///
/// Only async reads reserve memory.
#[async_trait]
pub trait MemoryReserver: Send + Sync + 'static {
    /// Called on each cache miss of an async read, before reading `num_bytes` from storage.
    /// May wait until the memory is available, but must fail right away if the memory
    /// can never be available.
    ///
    /// On success, returns a [`MemoryReservation`], which gives the memory back through
    /// `release_memory` when dropped, except for the bytes the read added to the cache.
    ///
    /// On error, the read fails with an `io::Error` of kind `OutOfMemory`: storage is not called
    /// and nothing is cached.
    ///
    /// Contract: the memory is reserved before the read starts, so the caller must not hold
    /// anything another read waits on.
    async fn reserve_memory(
        &self,
        num_bytes: u64,
    ) -> Result<MemoryReservation<'_>, OutOfMemoryError>;

    /// Gives back `num_bytes` reserved by `reserve_memory` that a read did not add to the cache:
    /// the read failed, panicked, its future was dropped, or the bytes were already cached.
    ///
    /// Contract: `num_bytes` were reserved by an earlier `reserve_memory` call, and are not
    /// released twice. Called from `Drop`, possibly while a panic unwinds, so it must not panic.
    fn release_memory(&self, num_bytes: u64);
}
