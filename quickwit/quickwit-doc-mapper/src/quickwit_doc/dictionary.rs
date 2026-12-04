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

use std::hash::Hasher;
use std::net::Ipv6Addr;

use hashbrown::HashTable;
use rustc_hash::FxHasher;

use super::{len_prefix_size, read_len_prefixed, write_len_prefixed};

const SLAB_BITS: u32 = 22;
const SLAB_SIZE: usize = 1 << SLAB_BITS;
const SLAB_MASK: u32 = (SLAB_SIZE - 1) as u32;
const INITIAL_SLAB_CAPACITY: usize = 4 * 1024;

/// Opaque 32-bit handle to a contiguous slice stored in [`ByteSlabs`].
/// Encodes `(slab_idx << SLAB_BITS) | offset_in_slab`; `u32::MAX` denotes the empty slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SlabSlice(u32);

impl SlabSlice {
    const EMPTY: Self = Self(u32::MAX);
}

impl Default for SlabSlice {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// Append-only store of contiguous byte slices across 4 MiB slabs.
#[derive(Clone, Debug, Default)]
pub(crate) struct ByteSlabs {
    slabs: Vec<Vec<u8>>,
    spare_slabs: Vec<Vec<u8>>,
    total_len: usize,
}

impl ByteSlabs {
    pub(crate) fn append(&mut self, bytes: &[u8]) -> SlabSlice {
        if bytes.is_empty() {
            return SlabSlice::EMPTY;
        }
        let encoded_len = len_prefix_size(bytes.len()) + bytes.len();
        if !matches!(self.slabs.last(), Some(last) if last.len() + encoded_len <= SLAB_SIZE) {
            let slab = match self.spare_slabs.pop() {
                Some(slab) => slab,
                None => {
                    let cap = if self.slabs.is_empty() {
                        encoded_len.max(INITIAL_SLAB_CAPACITY)
                    } else {
                        SLAB_SIZE.max(encoded_len)
                    };
                    Vec::with_capacity(cap)
                }
            };
            self.slabs.push(slab);
        }
        let slab_idx = self.slabs.len() - 1;
        let slab = &mut self.slabs[slab_idx];
        let required = slab.len() + encoded_len;
        if required > slab.capacity() {
            let target = (slab.capacity() * 2).min(SLAB_SIZE).max(required);
            slab.reserve_exact(target - slab.len());
        }
        let offset = slab.len() as u32;
        write_len_prefixed(slab, bytes);
        self.total_len += encoded_len;
        SlabSlice(((slab_idx as u32) << SLAB_BITS) | offset)
    }

    #[inline]
    pub(crate) fn get(&self, slice: SlabSlice) -> &[u8] {
        if slice == SlabSlice::EMPTY {
            return &[];
        }
        let slab = &self.slabs[(slice.0 >> SLAB_BITS) as usize];
        let offset = (slice.0 & SLAB_MASK) as usize;
        read_len_prefixed(&slab[offset..]).0
    }

    #[inline]
    pub(crate) fn mem_usage(&self) -> usize {
        self.total_len + self.slabs.capacity() * std::mem::size_of::<Vec<u8>>()
    }

    pub(crate) fn clear(&mut self) {
        for mut slab in self.slabs.drain(..) {
            if slab.capacity() <= SLAB_SIZE {
                slab.clear();
                self.spare_slabs.push(slab);
            }
        }
        self.total_len = 0;
    }
}

/// Stores deduplicated object keys and mapped binary/IP payloads for a flush window in a flat
/// contiguous buffer so lookups need no slab indirection or length-prefix decoding.
#[derive(Clone, Debug, Default)]
pub struct ByteDictionary {
    bytes: Vec<u8>,
    ranges: Vec<(u32, u32)>,
    // Indexes interned object keys for deduplication and O(1) lookup.
    key_lookup: HashTable<u32>,
}

#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = FxHasher::default();
    hasher.write(bytes);
    hasher.finish()
}

impl ByteDictionary {
    /// Borrows the bytes for an ID from this dictionary.
    #[inline]
    pub fn get_bytes(&self, id: u32) -> &[u8] {
        let (start, end) = self.ranges[id as usize];
        &self.bytes[start as usize..end as usize]
    }

    /// Borrows an entry as UTF-8 text. Callers must only pass IDs created from valid `&str`
    /// inputs (`intern_key`).
    #[inline]
    pub fn get_str(&self, id: u32) -> &str {
        let bytes = self.get_bytes(id);
        debug_assert!(std::str::from_utf8(bytes).is_ok());
        // SAFETY: text IDs are only created from valid `&str` inputs.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }

    /// Reads the 16 network-order octets of a mapped IP address.
    pub fn get_ip(&self, id: u32) -> Ipv6Addr {
        let octets: [u8; 16] = self
            .get_bytes(id)
            .try_into()
            .expect("dictionary IP must have 16 octets");
        Ipv6Addr::from(octets)
    }

    /// Looks up the dictionary ID for an interned object key, if present.
    #[inline]
    pub fn lookup_key_id(&self, key: &str) -> Option<u32> {
        let bytes = key.as_bytes();
        let hash = hash_bytes(bytes);
        self.key_lookup
            .find(hash, |id| self.get_bytes(*id) == bytes)
            .copied()
    }

    pub(super) fn intern_key(&mut self, key: &str) -> u32 {
        let bytes = key.as_bytes();
        let hash = hash_bytes(bytes);
        if let Some(&id) = self
            .key_lookup
            .find(hash, |id| self.get_bytes(*id) == bytes)
        {
            return id;
        }
        let id = self.intern(bytes);
        self.key_lookup.insert_unique(hash, id, |id| {
            let (start, end) = self.ranges[*id as usize];
            hash_bytes(&self.bytes[start as usize..end as usize])
        });
        id
    }

    pub(crate) fn intern(&mut self, bytes: &[u8]) -> u32 {
        let id = self.ranges.len() as u32;
        let start = self.bytes.len() as u32;
        self.bytes.extend_from_slice(bytes);
        let end = self.bytes.len() as u32;
        self.ranges.push((start, end));
        id
    }

    /// Retained heap bytes across stored bytes, range index, and key lookup table.
    pub fn mem_usage(&self) -> usize {
        self.bytes.capacity()
            + self.ranges.capacity() * std::mem::size_of::<(u32, u32)>()
            + self.key_lookup.allocation_size()
    }

    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.ranges.clear();
        self.key_lookup.clear();
    }
}

#[cfg(test)]
#[test]
fn test_byte_slabs_rollover_and_oversized() {
    assert_eq!(std::mem::size_of::<SlabSlice>(), 4);
    let mut slabs = ByteSlabs::default();
    assert_eq!(slabs.get(SlabSlice::default()), b"");
    assert_eq!(slabs.append(b""), SlabSlice::default());

    let short = slabs.append(b"short");
    let chunk_a = vec![0xAA; SLAB_SIZE / 2 + 1024];
    let chunk_b = vec![0xBB; SLAB_SIZE / 2 + 1024];
    let oversized = vec![0xCC; SLAB_SIZE + 1];
    let slice_a = slabs.append(&chunk_a);
    let slice_b = slabs.append(&chunk_b);
    assert_eq!(slabs.slabs.len(), 2);
    assert_eq!(slabs.slabs[1].capacity(), SLAB_SIZE);
    assert_eq!(slabs.get(short), b"short");
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_b), chunk_b.as_slice());

    let slice_big = slabs.append(&oversized);
    let slice_tail = slabs.append(b"x");
    assert_eq!(slabs.slabs.len(), 4);
    assert_eq!(slabs.get(short), b"short");
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_b), chunk_b.as_slice());
    assert_eq!(slabs.get(slice_big), oversized.as_slice());
    assert_eq!(slabs.get(slice_tail), b"x");

    slabs.clear();
    assert_eq!(slabs.spare_slabs.len(), 3);
    let reused = slabs.append(b"reused");
    assert_eq!(slabs.get(reused), b"reused");
}
