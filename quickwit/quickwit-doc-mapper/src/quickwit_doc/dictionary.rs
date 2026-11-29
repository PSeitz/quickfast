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

const SLAB_SIZE: usize = 32 * 1024 * 1024;
const INITIAL_SLAB_CAPACITY: usize = 4 * 1024;

/// String values longer than this are appended without hash-table deduplication.
/// Object keys are always interned so duplicate-key resolution remains exact.
const MAX_INTERNED_VALUE_LEN: usize = 256;

/// Opaque handle to a contiguous slice stored in [`ByteSlabs`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SlabSlice {
    slab: u32,
    start: u32,
    len: u32,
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
            return Ok(SlabSlice::default());
        }
        let needs_new = match self.slabs.last() {
            Some(last) => last.len() + bytes.len() > SLAB_SIZE,
            None => true,
        };
        if needs_new {
            let cap = if self.slabs.is_empty() {
                bytes.len().max(INITIAL_SLAB_CAPACITY)
            } else {
                SLAB_SIZE.max(bytes.len())
            };
            self.slabs.push(Vec::with_capacity(cap));
        }
        let slab_idx = self.slabs.len() - 1;
        let slab = &mut self.slabs[slab_idx];
        let required = slab.len() + bytes.len();
        if required > slab.capacity() {
            let target = (slab.capacity() * 2).min(SLAB_SIZE).max(required);
            slab.reserve_exact(target - slab.len());
        }
        let start = slab.len() as u32;
        slab.extend_from_slice(bytes);
        self.total_len += bytes.len();
        Ok(SlabSlice {
            slab: slab_idx as u32,
            start,
            len,
        })
    }

    #[inline]
    pub(crate) fn get(&self, slice: SlabSlice) -> &[u8] {
        if slice.len == 0 {
            return &[];
        }
        let start = slice.start as usize;
        &self.slabs[slice.slab as usize][start..start + slice.len as usize]
    }

    pub(crate) fn freeze(&mut self) {
        if let Some(last) = self.slabs.last_mut() {
            last.shrink_to_fit();
        }
        self.slabs.shrink_to_fit();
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
                self.slabs.truncate(slice.slab as usize + 1);
                self.slabs[slice.slab as usize].truncate((slice.start + slice.len) as usize);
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
    // JSON parsing inserts only &str entries. Binary conversions follow during mapping.
    text_prefix_len: usize,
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

    /// Borrows an entry as text. Panics for an unknown ID or invalid UTF-8.
    pub fn get_str(&self, id: u32) -> &str {
        let bytes = self.get_bytes(id);
        if (id as usize) < self.text_prefix_len {
            // SAFETY: every entry in this prefix was appended from a `&str`.
            return unsafe { std::str::from_utf8_unchecked(bytes) };
        }
        std::str::from_utf8(bytes).expect("dictionary entry is not UTF-8")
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
        self.intern_entry(text.as_bytes(), true)
    }

    pub(super) fn intern_value_str(&mut self, text: &str) -> Result<u32, &'static str> {
        if text.len() <= MAX_INTERNED_VALUE_LEN {
            self.intern_entry(text.as_bytes(), true)
        } else {
            self.append_entry(text.as_bytes(), true)
        }
    }

    pub(crate) fn intern(&mut self, bytes: &[u8]) -> Result<u32, &'static str> {
        self.intern_entry(bytes, false)
    }

    fn append_entry(&mut self, bytes: &[u8], is_text: bool) -> Result<u32, &'static str> {
        let id = u32::try_from(self.entries.len())
            .map_err(|_| "document batch dictionary entry count exceeds u32::MAX")?;
        let slice = self.bytes.append(bytes)?;
        self.entries.push(slice);
        if is_text && id as usize == self.text_prefix_len {
            self.text_prefix_len += 1;
        }
        Ok(id)
    }

    fn intern_entry(&mut self, bytes: &[u8], is_text: bool) -> Result<u32, &'static str> {
        let hash = hash_bytes(bytes);
        if let Some(&id) = self.lookup.find(hash, |id| self.get_bytes(*id) == bytes) {
            return Ok(id);
        }
        let id = self.append_entry(bytes, is_text)?;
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
        self.text_prefix_len = self.text_prefix_len.min(len);
        let last = self.entries.iter().rev().find(|s| s.len > 0).copied();
        self.bytes.truncate_after(last);
    }

    pub(crate) fn freeze(&mut self) {
        self.bytes.freeze();
        self.entries.shrink_to_fit();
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
    let mut slabs = ByteSlabs::default();
    assert_eq!(slabs.get(SlabSlice::default()), b"");
    assert_eq!(slabs.append(b"").unwrap(), SlabSlice::default());
    assert!(slabs.is_empty());

    let chunk_a = vec![0xAA; 20 * 1024 * 1024];
    let chunk_b = vec![0xBB; 20 * 1024 * 1024];
    let oversized = vec![0xCC; SLAB_SIZE + 1];
    let slice_a = slabs.append(&chunk_a).unwrap();
    let slice_b = slabs.append(&chunk_b).unwrap();
    assert_eq!(slabs.slabs.len(), 2);
    assert_eq!(slabs.slabs[1].capacity(), SLAB_SIZE);
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_b), chunk_b.as_slice());

    slabs.truncate_after(Some(slice_a));
    assert_eq!((slabs.slabs.len(), slabs.total_len), (1, chunk_a.len()));
    let slice_big = slabs.append(&oversized).unwrap();
    let slice_tail = slabs.append(b"x").unwrap();
    assert_eq!(slabs.slabs.len(), 3);
    slabs.freeze();
    assert_eq!(slabs.get(slice_a), chunk_a.as_slice());
    assert_eq!(slabs.get(slice_big), oversized.as_slice());
    assert_eq!(slabs.get(slice_tail), b"x");
}
