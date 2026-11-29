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

const SLAB_BITS: u32 = 25;
const SLAB_SIZE: usize = 1 << SLAB_BITS;
const SLAB_MASK: u32 = (SLAB_SIZE - 1) as u32;
const MAX_SLABS: usize = 1 << (32 - SLAB_BITS);
const INITIAL_SLAB_CAPACITY: usize = 4 * 1024;
const LONG_LEN_TAG: u8 = 0x80;

/// String values longer than this are appended without hash-table deduplication.
/// Object keys are always interned so duplicate-key resolution remains exact.
const MAX_INTERNED_VALUE_LEN: usize = 256;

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

#[inline]
fn decode_entry_bounds(slab: &[u8], offset: usize) -> (usize, usize) {
    let first = slab[offset];
    if first < LONG_LEN_TAG {
        let start = offset + 1;
        return (start, start + first as usize);
    }
    let len = u32::from_le_bytes(slab[offset + 1..offset + 5].try_into().unwrap()) as usize;
    let start = offset + 5;
    (start, start + len)
}

/// Append-only store of contiguous byte slices across 32 MiB slabs.
#[derive(Clone, Debug, Default)]
pub(crate) struct ByteSlabs {
    slabs: Vec<Vec<u8>>,
    total_len: usize,
}

impl ByteSlabs {
    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<SlabSlice, &'static str> {
        let len = u32::try_from(bytes.len()).map_err(|_| "slice exceeds 4 GiB")?;
        if len == 0 {
            return Ok(SlabSlice::EMPTY);
        }
        let header_len = if bytes.len() < LONG_LEN_TAG as usize {
            1
        } else {
            5
        };
        let encoded_len = header_len + bytes.len();
        let needs_new = match self.slabs.last() {
            Some(last) => last.len().saturating_add(encoded_len) > SLAB_SIZE,
            None => true,
        };
        if needs_new {
            if self.slabs.len() >= MAX_SLABS {
                return Err("byte slabs exceed 4 GiB");
            }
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
        if header_len == 1 {
            slab.push(len as u8);
        } else {
            slab.push(LONG_LEN_TAG);
            slab.extend_from_slice(&len.to_le_bytes());
        }
        slab.extend_from_slice(bytes);
        self.total_len += encoded_len;
        Ok(SlabSlice(((slab_idx as u32) << SLAB_BITS) | offset))
    }

    #[inline]
    pub(crate) fn get(&self, slice: SlabSlice) -> &[u8] {
        if slice == SlabSlice::EMPTY {
            return &[];
        }
        let slab = &self.slabs[(slice.0 >> SLAB_BITS) as usize];
        let (start, end) = decode_entry_bounds(slab, (slice.0 & SLAB_MASK) as usize);
        &slab[start..end]
    }

    #[inline]
    pub(crate) fn mem_usage(&self) -> usize {
        self.total_len + self.slabs.capacity() * std::mem::size_of::<Vec<u8>>()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    fn truncate_after(&mut self, last: Option<SlabSlice>) {
        match last {
            Some(slice) => {
                let slab_idx = (slice.0 >> SLAB_BITS) as usize;
                let (_, end) =
                    decode_entry_bounds(&self.slabs[slab_idx], (slice.0 & SLAB_MASK) as usize);
                self.slabs.truncate(slab_idx + 1);
                self.slabs[slab_idx].truncate(end);
            }
            None => self.slabs.clear(),
        }
        self.total_len = self.slabs.iter().map(Vec::len).sum();
    }
}

/// Stores the bytes for a batch. Field names, short text, decoded binary data, and IP addresses
/// share an ID when their bytes match.
#[derive(Clone, Debug, Default)]
pub struct ByteDictionary {
    bytes: ByteSlabs,
    entries: Vec<SlabSlice>,
    // Indexes interned entries for deduplication and O(1) key-ID lookup.
    lookup: HashTable<u32>,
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
    /// inputs (`intern_str` / `intern_value_str`).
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
        self.lookup
            .find(hash, |id| self.get_bytes(*id) == bytes)
            .copied()
    }

    /// Number of entries currently stored in this dictionary.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the dictionary contains no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn intern_str(&mut self, text: &str) -> Result<u32, &'static str> {
        self.intern_entry(text.as_bytes())
    }

    pub(super) fn intern_value_str(&mut self, text: &str) -> Result<u32, &'static str> {
        if text.len() <= MAX_INTERNED_VALUE_LEN {
            self.intern_entry(text.as_bytes())
        } else {
            self.append_entry(text.as_bytes())
        }
    }

    pub(crate) fn intern(&mut self, bytes: &[u8]) -> Result<u32, &'static str> {
        self.intern_entry(bytes)
    }

    fn append_entry(&mut self, bytes: &[u8]) -> Result<u32, &'static str> {
        let id = u32::try_from(self.entries.len())
            .map_err(|_| "document batch dictionary entry count exceeds u32::MAX")?;
        let slice = self.bytes.append(bytes)?;
        self.entries.push(slice);
        Ok(id)
    }

    fn intern_entry(&mut self, bytes: &[u8]) -> Result<u32, &'static str> {
        let hash = hash_bytes(bytes);
        if let Some(&id) = self.lookup.find(hash, |id| self.get_bytes(*id) == bytes) {
            return Ok(id);
        }
        let id = self.append_entry(bytes)?;
        self.lookup.insert_unique(hash, id, |id| {
            hash_bytes(self.bytes.get(self.entries[*id as usize]))
        });
        Ok(id)
    }

    /// Drop entries introduced since the start of a rejected parse or mapping.
    pub(super) fn truncate(&mut self, len: usize) {
        for i in len..self.entries.len() {
            let hash = hash_bytes(self.bytes.get(self.entries[i]));
            if let Ok(entry) = self.lookup.find_entry(hash, |id| *id == i as u32) {
                entry.remove();
            }
        }
        self.entries.truncate(len);
        let last = self
            .entries
            .iter()
            .rev()
            .find(|&&s| s != SlabSlice::EMPTY)
            .copied();
        self.bytes.truncate_after(last);
    }

    /// Retained heap bytes across stored bytes, offset index, and lookup table.
    pub fn mem_usage(&self) -> usize {
        self.bytes.mem_usage()
            + self.entries.len() * std::mem::size_of::<SlabSlice>()
            + self.lookup.allocation_size()
    }
}

#[cfg(test)]
#[test]
fn test_byte_slabs_rollover_truncate_and_oversized() {
    assert_eq!(std::mem::size_of::<SlabSlice>(), 4);
    let mut slabs = ByteSlabs::default();
    assert_eq!(slabs.get(SlabSlice::default()), b"");
    assert_eq!(slabs.append(b"").unwrap(), SlabSlice::default());
    assert!(slabs.is_empty());

    let short = slabs.append(b"short").unwrap();
    let chunk_a = vec![0xAA; 20 * 1024 * 1024];
    let chunk_b = vec![0xBB; 20 * 1024 * 1024];
    let oversized = vec![0xCC; SLAB_SIZE + 1];
    let slice_a = slabs.append(&chunk_a).unwrap();
    let len_after_a = slabs.total_len;
    let slice_b = slabs.append(&chunk_b).unwrap();
    assert_eq!(slabs.slabs.len(), 2);
    assert_eq!(slabs.slabs[1].capacity(), SLAB_SIZE);
    assert_eq!(slabs.get(short), b"short");
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_b), chunk_b.as_slice());

    slabs.truncate_after(Some(slice_a));
    assert_eq!((slabs.slabs.len(), slabs.total_len), (1, len_after_a));
    let slice_big = slabs.append(&oversized).unwrap();
    let slice_tail = slabs.append(b"x").unwrap();
    assert_eq!(slabs.slabs.len(), 3);
    assert_eq!(slabs.get(short), b"short");
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_big), oversized.as_slice());
    assert_eq!(slabs.get(slice_tail), b"x");
}
