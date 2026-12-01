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

use std::hash::BuildHasher;
use std::net::Ipv6Addr;

use hashbrown::HashTable;
use rustc_hash::FxBuildHasher;

use super::{len_prefix_size, read_len_prefixed, write_len_prefixed};

const SLAB_BITS: u32 = 25;
const SLAB_SIZE: usize = 1 << SLAB_BITS;
const SLAB_MASK: u32 = (SLAB_SIZE - 1) as u32;
const INITIAL_SLAB_CAPACITY: usize = 4 * 1024;
const MAX_INTERNED_VALUE_LEN: usize = 128;
const MAX_INTERNED_VALUES: usize = 4096;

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

/// Append-only store of contiguous byte slices across 32 MiB slabs.
#[derive(Clone, Debug, Default)]
pub(crate) struct ByteSlabs {
    slabs: Vec<Vec<u8>>,
    total_len: usize,
}

impl ByteSlabs {
    pub(crate) fn append(&mut self, bytes: &[u8]) -> SlabSlice {
        if bytes.is_empty() {
            return SlabSlice::EMPTY;
        }
        let encoded_len = len_prefix_size(bytes.len()) + bytes.len();
        if !matches!(self.slabs.last(), Some(last) if last.len() + encoded_len <= SLAB_SIZE) {
            let cap = if self.slabs.is_empty() {
                encoded_len.max(INITIAL_SLAB_CAPACITY)
            } else {
                SLAB_SIZE.max(encoded_len)
            };
            self.slabs.push(Vec::with_capacity(cap));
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
}

/// Stores deduplicated bytes for a flush window. Object keys are always deduplicated in
/// `key_lookup`. Short string values (`<= 128` bytes) share `value_lookup` up to
/// `MAX_INTERNED_VALUES`; strings beyond the cap or length limit are stored inline in the
/// document's node buffer so `entries` and `value_lookup` remain L1/L2-resident.
///
/// Invariant: within one flush window, every occurrence of a given string value is either
/// interned under the same `u32` ID (if inserted before the cap) or stored inline (never mixed).
#[derive(Clone, Debug, Default)]
pub struct ByteDictionary {
    bytes: ByteSlabs,
    entries: Vec<SlabSlice>,
    // Indexes interned object keys for deduplication and O(1) lookup.
    key_lookup: HashTable<u32>,
    // Shared, globally capped hash table for low-cardinality string values across all keys.
    value_lookup: HashTable<u32>,
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    FxBuildHasher.hash_one(bytes)
}

impl ByteDictionary {
    /// Borrows the bytes for an ID from this dictionary.
    #[inline]
    pub fn get_bytes(&self, id: u32) -> &[u8] {
        self.bytes.get(self.entries[id as usize])
    }

    /// Borrows an entry as UTF-8 text. Callers must only pass IDs created from valid `&str`
    /// inputs (`intern_key` / `try_intern_value_str`).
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
            hash_bytes(self.bytes.get(self.entries[*id as usize]))
        });
        id
    }

    /// Interns a short string value when already present or while `value_lookup` has room.
    /// Returns `None` when the caller should store the string inline in the document's node
    /// buffer instead.
    pub(super) fn try_intern_value_str(&mut self, text: &str) -> Option<u32> {
        let bytes = text.as_bytes();
        if bytes.len() > MAX_INTERNED_VALUE_LEN {
            return None;
        }
        let hash = hash_bytes(bytes);
        if let Some(&id) = self
            .value_lookup
            .find(hash, |id| self.get_bytes(*id) == bytes)
        {
            return Some(id);
        }
        if self.value_lookup.len() >= MAX_INTERNED_VALUES {
            return None;
        }
        let id = self.intern(bytes);
        self.value_lookup.insert_unique(hash, id, |id| {
            hash_bytes(self.bytes.get(self.entries[*id as usize]))
        });
        Some(id)
    }

    pub(crate) fn intern(&mut self, bytes: &[u8]) -> u32 {
        let id = self.entries.len() as u32;
        self.entries.push(self.bytes.append(bytes));
        id
    }

    /// Retained heap bytes across stored bytes, offset index, and lookup tables.
    pub fn mem_usage(&self) -> usize {
        self.bytes.mem_usage()
            + self.entries.len() * std::mem::size_of::<SlabSlice>()
            + self.key_lookup.allocation_size()
            + self.value_lookup.allocation_size()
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
    let chunk_a = vec![0xAA; 20 * 1024 * 1024];
    let chunk_b = vec![0xBB; 20 * 1024 * 1024];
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
}

#[cfg(test)]
#[test]
fn test_value_interning_global_cap() {
    let mut dict = ByteDictionary::default();

    // Short values deduplicate across calls.
    let svc_a = dict.try_intern_value_str("checkout").unwrap();
    let svc_b = dict.try_intern_value_str("checkout").unwrap();
    assert_eq!(svc_a, svc_b);
    assert_eq!(dict.get_str(svc_a), "checkout");

    // Values over MAX_INTERNED_VALUE_LEN return None so callers store them inline.
    let long = "x".repeat(MAX_INTERNED_VALUE_LEN + 1);
    assert_eq!(dict.try_intern_value_str(&long), None);

    // Fill up to MAX_INTERNED_VALUES; new unique values beyond the cap return None while
    // already-interned values keep hitting the lookup table.
    let remaining = MAX_INTERNED_VALUES - dict.value_lookup.len();
    for i in 0..remaining {
        assert!(dict.try_intern_value_str(&format!("val-{i}")).is_some());
    }
    assert_eq!(dict.value_lookup.len(), MAX_INTERNED_VALUES);
    let entries_before = dict.entries.len();
    assert_eq!(dict.try_intern_value_str("overflow-val"), None);
    assert_eq!(dict.entries.len(), entries_before);
    assert_eq!(dict.try_intern_value_str("checkout"), Some(svc_a));
}
