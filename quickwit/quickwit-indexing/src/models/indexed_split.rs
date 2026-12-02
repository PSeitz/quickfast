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

use std::fmt;
use std::mem::size_of;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use quickwit_common::io::IoControls;
use quickwit_common::metrics::index_label;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_config::{DocsClusteringConfig, IndexingSettings};
use quickwit_doc_mapper::{DocMapper, MappedDoc, QuickwitDoc, QuickwitDocData};
use quickwit_metrics::{histogram, label_values};
use quickwit_proto::indexing::IndexingPipelineId;
use quickwit_proto::types::{DocMappingUid, SplitId};
use quickwit_query::get_quickwit_fastfield_normalizer_manager;
use tantivy::directory::{Advice, RamDirectory};
use tantivy::store::{Compressor, ZstdCompressor};
use tantivy::{DateTime, IndexBuilder, IndexSettings, SingleSegmentIndexWriter};
use tracing::instrument;

use crate::controlled_directory::ControlledDirectory;
use crate::docs_clustering::DocClusterer;
use crate::metrics::{DOCS_CLUSTER_GROUP_SIZE, INDEX_SOURCE};
use crate::models::{ProcessedDoc, SplitAttrs};
use crate::no_fsync_mmap_directory::open_split_scratch_directory;

pub struct IndexedSplitBuilder {
    pub split_attrs: SplitAttrs,
    index_builder: IndexBuilder,
    pub split_scratch_directory: TempDirectory,
    pub controlled_directory: ControlledDirectory,
    pub doc_clusterer_opt: Option<DocClusterer>,
    buffered_docs: Vec<MappedDoc>,
    buffered_docs_mem_usage: usize,
    ram_directory_opt: Option<RamDirectory>,
}

pub struct IndexedSplit {
    pub split_attrs: SplitAttrs,
    pub index: tantivy::Index,
    pub split_scratch_directory: TempDirectory,
    pub controlled_directory: ControlledDirectory,
}

impl IndexedSplit {
    pub fn split_id(&self) -> &SplitId {
        &self.split_attrs.split_id
    }
}

impl fmt::Debug for IndexedSplit {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("IndexedSplit")
            .field("split_id", &self.split_attrs.split_id)
            .field("dir", &self.split_scratch_directory.path())
            .field("num_docs", &self.split_attrs.num_docs)
            .finish()
    }
}

impl fmt::Debug for IndexedSplitBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("IndexedSplitBuilder")
            .field("split_id", &self.split_attrs.split_id)
            .field("dir", &self.split_scratch_directory.path())
            .field("num_docs", &self.split_attrs.num_docs)
            .field("doc_clusterer_opt", &self.doc_clusterer_opt.is_some())
            .finish()
    }
}

impl IndexedSplitBuilder {
    /// Creates a split using the mapper's schema, tokenizers, and mapping UID.
    #[allow(clippy::too_many_arguments)]
    pub fn from_doc_mapper(
        pipeline_id: IndexingPipelineId,
        partition_id: u64,
        last_delete_opstamp: u64,
        doc_mapper: &DocMapper,
        indexing_settings: &IndexingSettings,
        scratch_directory: TempDirectory,
        io_controls: IoControls,
        clustering_config: Option<&DocsClusteringConfig>,
    ) -> anyhow::Result<Self> {
        let docstore_compression = Compressor::Zstd(ZstdCompressor {
            compression_level: Some(indexing_settings.docstore_compression_level),
        });
        let docstore_version = if indexing_settings.docstore_dict_encoded
            || quickwit_common::get_bool_from_env("QW_DOCSTORE_DICT_ENCODED", false)
        {
            tantivy::store::DocStoreVersion::DictEncoded
        } else {
            tantivy::store::DocStoreVersion::V2
        };
        let index_settings = IndexSettings {
            sort_by_field: None,
            docstore_blocksize: indexing_settings.docstore_blocksize,
            docstore_compression,
            docstore_compress_dedicated_thread: true,
            manual_doc_id_mapping: false,
            docstore_version,
        };
        let doc_clusterer_opt = clustering_config.map(DocClusterer::new).transpose()?;
        let index_builder = IndexBuilder::new()
            .settings(index_settings)
            .schema(doc_mapper.schema())
            .tokenizers(doc_mapper.tokenizer_manager().tantivy_manager().clone())
            .fast_field_tokenizers(
                get_quickwit_fastfield_normalizer_manager()
                    .tantivy_manager()
                    .clone(),
            );
        Self::new_in_dir(
            pipeline_id,
            partition_id,
            last_delete_opstamp,
            doc_mapper.doc_mapping_uid(),
            scratch_directory,
            index_builder,
            io_controls,
            doc_clusterer_opt,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_in_dir(
        pipeline_id: IndexingPipelineId,
        partition_id: u64,
        last_delete_opstamp: u64,
        doc_mapping_uid: DocMappingUid,
        scratch_directory: TempDirectory,
        index_builder: IndexBuilder,
        io_controls: IoControls,
        doc_clusterer_opt: Option<DocClusterer>,
    ) -> anyhow::Result<Self> {
        // We avoid intermediary merge, and instead merge all segments in the packager.
        // The benefit is that we don't have to wait for potentially existing merges,
        // and avoid possible race conditions.
        let split_id = SplitId::new();
        let split_scratch_directory_prefix = format!("split-{split_id}-");
        let split_scratch_directory =
            scratch_directory.named_temp_child(&split_scratch_directory_prefix)?;
        let use_ram_directory =
            quickwit_common::get_bool_from_env_cached!("QW_ENABLE_IN_MEMORY_INDEXING", false);
        let ram_directory_opt = use_ram_directory.then(RamDirectory::default);
        let split_scratch_mmap_directory =
            open_split_scratch_directory(split_scratch_directory.path(), Advice::Normal)?;
        let controlled_directory =
            ControlledDirectory::new(split_scratch_mmap_directory, io_controls);
        Ok(Self {
            split_attrs: SplitAttrs {
                node_id: pipeline_id.node_id,
                index_uid: pipeline_id.index_uid,
                source_id: pipeline_id.source_id,
                doc_mapping_uid,
                partition_id,
                split_id,
                num_docs: 0,
                replaced_split_ids: Vec::new(),
                uncompressed_docs_size_in_bytes: 0,
                time_range: None,
                delete_opstamp: last_delete_opstamp,
                num_merge_ops: 0,
            },
            index_builder,
            doc_clusterer_opt,
            buffered_docs: Vec::new(),
            buffered_docs_mem_usage: 0,
            split_scratch_directory,
            controlled_directory,
            ram_directory_opt,
        })
    }

    /// Adds a document and updates the split's metadata and clustering.
    /// The document must use this split's schema and belong to `doc_data`, which must remain the
    /// same instance across all calls until [`finalize`](Self::finalize). The caller handles
    /// partition routing.
    pub fn add_document(
        &mut self,
        processed_doc: ProcessedDoc,
        doc_data: &QuickwitDocData,
    ) -> anyhow::Result<()> {
        let ProcessedDoc {
            doc,
            timestamp_opt,
            num_bytes,
            ..
        } = processed_doc;
        self.split_attrs.uncompressed_docs_size_in_bytes += num_bytes as u64;
        self.split_attrs.num_docs += 1;
        if let Some(timestamp) = timestamp_opt {
            record_timestamp(timestamp, &mut self.split_attrs.time_range);
        }
        if let Some(doc_clusterer) = self.doc_clusterer_opt.as_mut() {
            doc_clusterer.push(doc, doc_data);
        } else {
            self.buffered_docs_mem_usage += doc.bindings_mem_usage();
            let capacity = self.buffered_docs.capacity();
            self.buffered_docs.push(doc);
            self.buffered_docs_mem_usage +=
                (self.buffered_docs.capacity() - capacity) * size_of::<MappedDoc>();
        }
        Ok(())
    }

    #[instrument(name="serialize_split",
        skip_all,
        fields(
            node_id=%self.split_attrs.node_id,
            index_uid=%self.split_attrs.index_uid,
            source_id=%self.split_attrs.source_id,
            split_id=%self.split_attrs.split_id,
            partition_id=%self.split_attrs.partition_id,
            num_docs=%self.split_attrs.num_docs,
            uncompressed_docs_size_in_bytes=%self.split_attrs.uncompressed_docs_size_in_bytes,
            delete_opstamp=%self.split_attrs.delete_opstamp,
            num_merge_ops=%self.split_attrs.num_merge_ops,
        )
    )]
    pub fn finalize(mut self, doc_data: Arc<QuickwitDocData>) -> anyhow::Result<IndexedSplit> {
        let split_attrs = self.split_attrs;
        let indexing_directory: Box<dyn tantivy::Directory> =
            if let Some(ram_directory) = &self.ram_directory_opt {
                Box::new(ram_directory.clone())
            } else {
                Box::new(self.controlled_directory.clone())
            };
        let mut index_writer: SingleSegmentIndexWriter<QuickwitDoc> = self
            .index_builder
            .single_segment_index_writer(indexing_directory, 15_000_000)?;
        let mut quickwit_doc = QuickwitDoc::with_data(doc_data);
        if let Some(doc_clusterer) = self.doc_clusterer_opt.take() {
            let index_label = index_label(&split_attrs.index_uid.index_id);
            let labels = label_values!(
                INDEX_SOURCE => index_label.to_string(),
                split_attrs.source_id.to_string()
            );
            let histogram = histogram!(parent: DOCS_CLUSTER_GROUP_SIZE, labels: [labels]);
            doc_clusterer.drain(&mut |docs| {
                histogram.observe(docs.len() as f64);
                for doc in docs {
                    quickwit_doc.set_doc(doc);
                    index_writer.add_document_ref(&quickwit_doc)?;
                }
                Ok::<(), tantivy::TantivyError>(())
            })?;
        } else {
            for doc in self.buffered_docs.drain(..) {
                quickwit_doc.set_doc(doc);
                index_writer
                    .add_document_ref(&quickwit_doc)
                    .context("failed to add document")?;
            }
        }
        // Buffered indexing errors propagate before the split can be packaged or uploaded.
        let index = index_writer.finalize()?;
        let index = if let Some(ram_directory) = self.ram_directory_opt {
            ram_directory.persist(&self.controlled_directory)?;
            // Persist copies files but leaves RAM intact. Return a disk-backed index so packaging
            // does not retain the RAM files. The builder's RAM handle drops at this block's end;
            // the original RAM-backed `index` (shadowed by this binding) drops when
            // finalize returns.
            tantivy::Index::open(self.controlled_directory.clone())?
        } else {
            index
        };
        Ok(IndexedSplit {
            split_attrs,
            index,
            split_scratch_directory: self.split_scratch_directory,
            controlled_directory: self.controlled_directory,
        })
    }

    pub fn path(&self) -> &Path {
        self.split_scratch_directory.path()
    }

    pub fn mem_usage(&self) -> usize {
        self.buffered_docs_mem_usage
            + self
                .doc_clusterer_opt
                .as_ref()
                .map(DocClusterer::mem_usage)
                .unwrap_or(0)
            + self
                .ram_directory_opt
                .as_ref()
                .map(RamDirectory::total_mem_usage)
                .unwrap_or(0)
    }

    pub fn split_id(&self) -> &SplitId {
        &self.split_attrs.split_id
    }
}

fn record_timestamp(timestamp: DateTime, time_range: &mut Option<RangeInclusive<DateTime>>) {
    let new_timestamp_range = match time_range {
        Some(range) => timestamp.min(*range.start())..=timestamp.max(*range.end()),
        None => timestamp..=timestamp,
    };
    *time_range = Some(new_timestamp_range);
}

#[cfg(test)]
mod tests {
    use quickwit_doc_mapper::{DocMapper, QuickwitDocBatch};
    use quickwit_proto::types::{IndexUid, NodeId};
    use tantivy::{Directory, DocAddress, TantivyDocument, doc};

    use super::*;

    #[test]
    fn test_record_timestamp() {
        let mut time_range = None;
        record_timestamp(DateTime::from_timestamp_secs(1628664679), &mut time_range);
        assert_eq!(
            time_range,
            Some(
                DateTime::from_timestamp_secs(1628664679)
                    ..=DateTime::from_timestamp_secs(1628664679)
            )
        );
        record_timestamp(DateTime::from_timestamp_secs(1628664112), &mut time_range);
        assert_eq!(
            time_range,
            Some(
                DateTime::from_timestamp_secs(1628664112)
                    ..=DateTime::from_timestamp_secs(1628664679)
            )
        );
        record_timestamp(DateTime::from_timestamp_secs(1628665112), &mut time_range);
        assert_eq!(
            time_range,
            Some(
                DateTime::from_timestamp_secs(1628664112)
                    ..=DateTime::from_timestamp_secs(1628665112)
            )
        )
    }

    #[test]
    fn test_finalize_ram_split_uses_disk() -> anyhow::Result<()> {
        let mapper: DocMapper = serde_json::from_str(
            r#"{"field_mappings":[{"name":"id","type":"u64","stored":true}]}"#,
        )?;
        let ram_directory = RamDirectory::default();
        let index_builder = IndexBuilder::new().schema(mapper.schema());
        let mut batch = QuickwitDocBatch::default();
        batch.parse(br#"{"id":42}"#)?;
        let (_, doc) = batch.map_pending(&mapper).into_iter().next().unwrap().1?;
        let doc_data = batch.take_data();
        let split_scratch_directory = TempDirectory::for_test();
        let controlled_directory = ControlledDirectory::new(
            open_split_scratch_directory(split_scratch_directory.path(), Advice::Normal)?,
            IoControls::default(),
        );
        // Select RAM directly: the production environment flag is cached process-wide.
        let builder = IndexedSplitBuilder {
            split_attrs: SplitAttrs {
                node_id: NodeId::from_str("test-node"),
                index_uid: IndexUid::new_with_random_ulid("test-index"),
                source_id: "test-source".to_string(),
                doc_mapping_uid: DocMappingUid::default(),
                split_id: SplitId::new(),
                partition_id: 0,
                num_docs: 1,
                uncompressed_docs_size_in_bytes: 0,
                time_range: None,
                replaced_split_ids: Vec::new(),
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            index_builder,
            split_scratch_directory,
            controlled_directory,
            doc_clusterer_opt: None,
            buffered_docs: vec![doc],
            buffered_docs_mem_usage: 0,
            ram_directory_opt: Some(ram_directory.clone()),
        };
        let split = builder.finalize(doc_data)?;
        // A file added only after persistence must not be visible through the returned index.
        let marker = Path::new("ram-only");
        ram_directory.atomic_write(marker, b"not persisted")?;
        assert!(!split.index.directory().exists(marker)?);
        drop(ram_directory);

        let reader = split.index.reader()?;
        let searcher = reader.searcher();
        assert_eq!(searcher.num_docs(), 1);
        let id = split.index.schema().get_field("id")?;
        let document: TantivyDocument = searcher.doc(DocAddress::new(0, 0))?;
        assert_eq!(document, doc!(id => 42u64));
        Ok(())
    }
}
