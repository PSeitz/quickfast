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

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use quickwit_common::uri::Uri;
use quickwit_storage::{
    BulkDeleteError, DownloadCounters, ListObjectsStream, MockStorage, OwnedBytes, PutPayload,
    RamStorageBuilder, SendableAsync, SplitBundle, SplitPayloadBuilder, SplitStorageReader,
    Storage, StorageErrorKind, StorageResult,
};
use rand::RngExt;
use tantivy::directory::RamDirectory;
use tantivy::schema::{
    BytesOptions, FieldEntry, STRING, Schema, TextFieldIndexing, TextOptions, Value,
};
use tantivy::{Directory, Index, IndexWriter, TantivyDocument, doc};
use tantivy_fst::Regex;
use tantivy_fst::automaton::AlwaysMatch;

use super::{ShortLivedCache, SplitDirectory};
use crate::hotcache::write_hotcache;
use crate::{MemoryReservation, MemoryReserver, OutOfMemoryError};

/// Reserves memory up to `limit` bytes.
struct LimitedMemoryReserver {
    limit: u64,
    reserved: AtomicU64,
}

impl LimitedMemoryReserver {
    fn new(limit: u64) -> Arc<Self> {
        Arc::new(LimitedMemoryReserver {
            limit,
            reserved: AtomicU64::new(0),
        })
    }

    fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl MemoryReserver for LimitedMemoryReserver {
    async fn reserve_memory(
        &self,
        num_bytes: u64,
    ) -> Result<MemoryReservation<'_>, OutOfMemoryError> {
        self.reserved
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                let new_reserved = reserved + num_bytes;
                (new_reserved <= self.limit).then_some(new_reserved)
            })
            .map_err(|_| OutOfMemoryError)?;
        Ok(MemoryReservation::new(self, num_bytes))
    }

    fn release_memory(&self, num_bytes: u64) {
        self.reserved.fetch_sub(num_bytes, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct PendingSliceStorage {
    uri: Uri,
}

#[async_trait]
impl Storage for PendingSliceStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn put(&self, _: &Path, _: Box<dyn PutPayload>) -> StorageResult<()> {
        unimplemented!()
    }
    async fn copy_to(&self, _: &Path, _: &mut dyn SendableAsync) -> StorageResult<()> {
        unimplemented!()
    }
    async fn get_slice(&self, _: &Path, _: std::ops::Range<usize>) -> StorageResult<OwnedBytes> {
        std::future::pending::<()>().await;
        unreachable!()
    }
    async fn get_slice_into(
        &self,
        _: &Path,
        _: std::ops::Range<usize>,
        _: &mut [u8],
    ) -> StorageResult<()> {
        std::future::pending::<()>().await;
        unreachable!()
    }
    async fn get_slice_stream(
        &self,
        _: &Path,
        _: std::ops::Range<usize>,
    ) -> StorageResult<Box<dyn tokio::io::AsyncRead + Send + Unpin>> {
        unimplemented!()
    }
    async fn get_all(&self, _: &Path) -> StorageResult<OwnedBytes> {
        unimplemented!()
    }
    async fn delete(&self, _: &Path) -> StorageResult<()> {
        unimplemented!()
    }
    async fn bulk_delete<'a>(&self, _: &[&'a Path]) -> Result<(), BulkDeleteError> {
        unimplemented!()
    }
    fn list(&self, _: &Path) -> ListObjectsStream {
        unimplemented!()
    }
    async fn file_num_bytes(&self, _: &Path) -> StorageResult<u64> {
        unimplemented!()
    }
    fn uri(&self) -> &Uri {
        &self.uri
    }
}

fn mock_failing_storage(should_panic: bool) -> Arc<dyn Storage> {
    let mut storage = MockStorage::default();
    storage
        .expect_uri()
        .return_const(Uri::for_test("ram:///failing"));
    storage.expect_get_slice().returning(move |_, _| {
        if should_panic {
            panic!("read panicked");
        }
        Err(StorageErrorKind::Io.with_error(anyhow::anyhow!("read failed")))
    });
    Arc::new(storage)
}

async fn open_split_directory(
    builder: SplitPayloadBuilder,
    hotcache_bytes: &[u8],
    storage_override: Option<Arc<dyn Storage>>,
    short_lived_cache: ShortLivedCache,
) -> (SplitDirectory, Arc<DownloadCounters>) {
    let split_bytes = builder
        .finalize(hotcache_bytes)
        .unwrap()
        .read_all()
        .await
        .unwrap();
    let backend: Arc<dyn Storage> = storage_override.unwrap_or_else(|| {
        Arc::new(
            RamStorageBuilder::default()
                .put("split", &split_bytes)
                .build(),
        )
    });
    let reader = SplitStorageReader::new(backend);
    let counters = reader.download_counters().clone();
    let (bundle, hotcache) =
        SplitBundle::open_from_split_bytes(reader, PathBuf::from("split"), split_bytes).unwrap();
    let split_dir = SplitDirectory::open(bundle, hotcache, short_lived_cache).unwrap();
    (split_dir, counters)
}

async fn build_single_file_split_directory(
    content: &[u8],
    storage_override: Option<Arc<dyn Storage>>,
    short_lived_cache: ShortLivedCache,
) -> (SplitDirectory, Arc<DownloadCounters>) {
    let hotcache_bytes =
        crate::hotcache::empty_hotcache_for_files(&[(PathBuf::from("test"), content.len() as u64)]);
    let mut builder = SplitPayloadBuilder::default();
    builder.add_payload("test".to_string(), Box::new(content.to_vec()));
    open_split_directory(
        builder,
        &hotcache_bytes,
        storage_override,
        short_lived_cache,
    )
    .await
}

async fn pack_ram_index_into_split_directory(
    ram_directory: &RamDirectory,
    short_lived_cache: ShortLivedCache,
) -> (SplitDirectory, Arc<DownloadCounters>) {
    let mut hotcache_bytes = Vec::new();
    write_hotcache(ram_directory.clone(), &mut hotcache_bytes).unwrap();

    let index = Index::open(ram_directory.clone()).unwrap();
    let metas = index.load_metas().unwrap();
    let mut file_paths: Vec<PathBuf> = metas.list_segment_files().into_iter().collect();
    file_paths.push(PathBuf::from("meta.json"));
    file_paths.push(PathBuf::from(".managed.json"));

    let mut builder = SplitPayloadBuilder::default();
    for path in file_paths {
        if let Ok(bytes) = ram_directory.atomic_read(&path) {
            builder.add_payload(path.to_string_lossy().into_owned(), Box::new(bytes));
        }
    }
    open_split_directory(builder, &hotcache_bytes, None, short_lived_cache).await
}

#[tokio::test]
async fn test_split_directory_releases_memory_on_error_panic_and_drop() {
    let memory_reserver = LimitedMemoryReserver::new(100);
    let cache_cfg = ShortLivedCache::Enabled {
        memory_reserver: Some(memory_reserver.clone()),
    };

    // Error releases reservation.
    let (dir, _) = build_single_file_split_directory(
        b"hello world",
        Some(mock_failing_storage(false)),
        cache_cfg.clone(),
    )
    .await;
    let file_handle = dir.get_file_handle(Path::new("test")).unwrap();
    assert!(file_handle.read_bytes_async(0..5).await.is_err());
    assert_eq!(memory_reserver.reserved(), 0);

    // Panic releases reservation.
    let (dir, _) = build_single_file_split_directory(
        b"hello world",
        Some(mock_failing_storage(true)),
        cache_cfg.clone(),
    )
    .await;
    let file_handle = dir.get_file_handle(Path::new("test")).unwrap();
    let join_res = tokio::spawn(async move { file_handle.read_bytes_async(0..5).await }).await;
    assert!(join_res.unwrap_err().is_panic());
    assert_eq!(memory_reserver.reserved(), 0);

    // Dropping an in-flight read future releases reservation.
    let pending_storage: Arc<dyn Storage> = Arc::new(PendingSliceStorage {
        uri: Uri::for_test("ram:///pending"),
    });
    let (dir, _) =
        build_single_file_split_directory(b"hello world", Some(pending_storage), cache_cfg).await;
    let file_handle = dir.get_file_handle(Path::new("test")).unwrap();
    let mut read_future = Box::pin(file_handle.read_bytes_async(0..5));
    assert!(futures::poll!(read_future.as_mut()).is_pending());
    assert_eq!(memory_reserver.reserved(), 5);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), read_future)
            .await
            .is_err()
    );
    assert_eq!(memory_reserver.reserved(), 0);
}

#[tokio::test]
async fn test_split_directory_short_lived_cache_and_memory_reservation() {
    let memory_reserver = LimitedMemoryReserver::new(10);
    let (dir, counters) = build_single_file_split_directory(
        b"hello world",
        None,
        ShortLivedCache::Enabled {
            memory_reserver: Some(memory_reserver.clone()),
        },
    )
    .await;
    let file_handle = dir.get_file_handle(Path::new("test")).unwrap();

    // Miss reserves memory; repeat read hits cache without another backend request.
    file_handle.read_bytes_async(0..5).await.unwrap();
    assert_eq!(memory_reserver.reserved(), 5);
    file_handle.read_bytes_async(0..5).await.unwrap();
    assert_eq!(memory_reserver.reserved(), 5);
    assert_eq!(counters.snapshot().1, 1);

    // Overlapping miss: 3..5 is already cached, only 5..8 stays reserved.
    file_handle.read_bytes_async(3..8).await.unwrap();
    assert_eq!(counters.snapshot().1, 2);
    assert_eq!(dir.short_lived_cache_num_bytes(), 8);
    assert_eq!(memory_reserver.reserved(), 8);

    // Warmed ranges can be read synchronously; unwarmed sync reads fail.
    assert_eq!(
        file_handle.read_bytes(0..8).unwrap().as_slice(),
        b"hello wo"
    );
    assert!(file_handle.read_bytes(0..11).is_err());

    // Exceeding the memory limit returns OutOfMemory without touching storage.
    let io_error = file_handle.read_bytes_async(8..11).await.unwrap_err();
    assert_eq!(io_error.kind(), io::ErrorKind::OutOfMemory);
    assert_eq!(io_error.to_string(), "out of warmup memory");
    assert_eq!(counters.snapshot().1, 2);
    assert_eq!(memory_reserver.reserved(), 8);
}

#[tokio::test]
async fn test_split_directory_short_lived_cache_disabled_reads_directly() {
    let (dir, counters) =
        build_single_file_split_directory(b"hello world", None, ShortLivedCache::Disabled).await;
    let file_handle = dir.get_file_handle(Path::new("test")).unwrap();

    assert_eq!(
        file_handle.read_bytes_async(0..5).await.unwrap().as_slice(),
        b"hello"
    );
    assert_eq!(
        file_handle.read_bytes_async(0..5).await.unwrap().as_slice(),
        b"hello"
    );
    assert_eq!(counters.snapshot().1, 2);
}

#[tokio::test]
async fn test_automaton_bitset_bypasses_short_lived_cache_and_memory_budget() -> tantivy::Result<()>
{
    let ram_dir = RamDirectory::create();
    let mut schema = Schema::builder();
    let field = schema.add_text_field("field", STRING);
    let index = Index::create(ram_dir.clone(), schema.build(), Default::default())?;
    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    for value in ["a", "m", "z"] {
        writer.add_document(doc!(field => value))?;
    }
    writer.commit()?;

    let budget_bytes = 32 * 1024 * 1024;
    let reserver = LimitedMemoryReserver::new(budget_bytes);
    let (split_dir, counters) = pack_ram_index_into_split_directory(
        &ram_dir,
        ShortLivedCache::Enabled {
            memory_reserver: Some(reserver.clone()),
        },
    )
    .await;

    let index = Index::open(split_dir.clone())?;
    let searcher = index.reader()?.searcher();
    let segment = searcher.segment_reader(0);
    let inverted_index = segment.inverted_index(field)?;
    // Opening the index uses only hotcache; exhaust remaining warmup budget before streaming.
    assert_eq!(counters.snapshot().1, 0);
    let initial_cached_bytes = split_dir.short_lived_cache_num_bytes();
    let _reservation = reserver
        .reserve_memory(budget_bytes - reserver.reserved())
        .await
        .unwrap();
    let executor = |task: Box<dyn FnOnce() -> io::Result<()> + Send>| async move { task() };
    let subset_bitset = inverted_index
        .create_bitset_for_automaton(Regex::new("a|z").unwrap(), segment.max_doc(), executor)
        .await?;
    assert!(subset_bitset.len() == 2 && subset_bitset.contains(0) && subset_bitset.contains(2));
    let all_docs_bitset = inverted_index
        .create_bitset_for_automaton(AlwaysMatch, segment.max_doc(), executor)
        .await?;
    assert_eq!(all_docs_bitset.len(), 3);
    assert_eq!(
        split_dir.short_lived_cache_num_bytes(),
        initial_cached_bytes
    );
    // Streaming reads go through `get_slice_stream`, bypassing the short-lived cache and budget.
    assert!(counters.snapshot().1 > 0);
    Ok(())
}

async fn create_split_dir_with_hotcache<'a, V>(
    field_entry: FieldEntry,
    field_value: V,
) -> (SplitDirectory, usize)
where
    V: Value<'a>,
{
    let field_name = field_entry.name().to_string();
    let mut schema_builder = Schema::builder();
    schema_builder.add_field(field_entry);
    let schema = schema_builder.build();

    let ram_directory = RamDirectory::create();
    let index = Index::open_or_create(ram_directory.clone(), schema.clone()).unwrap();
    let mut index_writer = index.writer(15_000_000).unwrap();
    let field = schema.get_field(&field_name).unwrap();
    let mut new_doc = TantivyDocument::default();
    new_doc.add_field_value(field, field_value);
    index_writer.add_document(new_doc).unwrap();
    index_writer.commit().unwrap();

    let (split_dir, _) =
        pack_ram_index_into_split_directory(&ram_directory, ShortLivedCache::Disabled).await;
    (split_dir, ram_directory.total_mem_usage())
}

#[tokio::test]
async fn test_num_bytes_without_doc_store() {
    // Stored bytes are excluded from `num_bytes_without_doc_store`.
    let mut payload = vec![0u8; 1024];
    rand::rng().fill(&mut payload[..]);
    let (dir_stored, total_stored) = create_split_dir_with_hotcache(
        FieldEntry::new_bytes("payload".to_string(), BytesOptions::default().set_stored()),
        &payload,
    )
    .await;
    let (dir_unstored, total_unstored) = create_split_dir_with_hotcache(
        FieldEntry::new_bytes("payload".to_string(), BytesOptions::default()),
        &payload,
    )
    .await;
    assert!(total_stored > total_unstored + 1000);
    assert!(
        dir_stored
            .num_bytes_without_doc_store()
            .abs_diff(dir_unstored.num_bytes_without_doc_store())
            < 10
    );

    // Indexed text grows `num_bytes_without_doc_store`.
    let indexing_options =
        TextOptions::default().set_indexing_options(TextFieldIndexing::default());
    let (dir_larger, total_larger) = create_split_dir_with_hotcache(
        FieldEntry::new_text("text".to_string(), indexing_options.clone()),
        "Sed ut perspiciatis unde omnis iste natus error sit voluptatem accusantium doloremque \
         laudantium, totam rem aperiam, eaque ipsa quae ab illo inventore veritatis et quasi \
         architecto beatae vitae dicta sunt explicabo. Nemo enim ipsam voluptatem quia voluptas \
         sit aspernatur aut odit aut fugit, sed quia consequuntur magni dolores eos qui ratione \
         voluptatem sequi nesciunt.",
    )
    .await;
    let (dir_smaller, total_smaller) = create_split_dir_with_hotcache(
        FieldEntry::new_text("text".to_string(), indexing_options),
        "hi",
    )
    .await;
    assert!(total_larger > total_smaller + 100);
    assert!(
        dir_larger.num_bytes_without_doc_store() > dir_smaller.num_bytes_without_doc_store() + 100
    );
}
