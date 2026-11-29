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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::{BoxFuture, FutureExt, Shared};
use quickwit_cluster::{Cluster, ListenerHandle};
use quickwit_common::thread_pool::run_cpu_intensive;
use quickwit_common::uri::Uri;
use quickwit_config::{
    INGEST_V2_SOURCE_ID, IndexTemplate, SourceConfig, SourceInputFormat, SourceParams,
    build_doc_mapper,
};
use quickwit_doc_mapper::DocMapper;
use quickwit_metastore::{
    CreateIndexRequestExt, CreateIndexResponseExt, IndexMetadata, IndexMetadataResponseExt,
};
use quickwit_proto::ServiceError;
use quickwit_proto::ingest::IngestFailureReason;
use quickwit_proto::metastore::{
    CreateIndexRequest, EntityKind, IndexMetadataRequest, ListIndexTemplatesRequest,
    MetastoreError, MetastoreService, MetastoreServiceClient, serde_utils,
};
use quickwit_proto::types::IndexUid;
use tonic::Status;

/// Metastore nodes change this gossip value after index/source mutations. Each change
/// invalidates intake metadata. The value is a notification token, not an ordered revision.
pub const METADATA_CHANGE_KEY: &str = "ingesthree_metadata_change";
const MAX_CACHED_INDEXES: usize = 1_024;
const METADATA_TTL: Duration = Duration::from_secs(60);

/// An index incarnation and its compiled document mapper.
pub(super) struct IntakeIndex {
    pub index_uid: IndexUid,
    pub mapper: Option<Arc<DocMapper>>,
}

#[derive(Clone)]
pub(super) enum ResolveError {
    Failure(IngestFailureReason),
    Status(Status),
}

impl From<Status> for ResolveError {
    fn from(status: Status) -> Self {
        Self::Status(status)
    }
}

type Lookup = Shared<BoxFuture<'static, Result<Arc<IntakeIndex>, ResolveError>>>;

struct IndexLookup {
    lookup: Arc<Lookup>,
    created_at: Instant,
    last_used: Instant,
}

/// Shares initialization and retains successful lookups across service clones.
#[derive(Clone, Default)]
pub(super) struct MetadataCache {
    indexes: Arc<Mutex<HashMap<String, IndexLookup>>>,
}

impl MetadataCache {
    pub async fn resolve(
        &self,
        index_id: &str,
        metastore: MetastoreServiceClient,
    ) -> Result<Arc<IntakeIndex>, ResolveError> {
        let lookup = {
            let mut indexes = self.indexes.lock().unwrap();
            let now = Instant::now();
            if let Some(index) = indexes.get_mut(index_id)
                && now.saturating_duration_since(index.created_at) < METADATA_TTL
            {
                index.last_used = now;
                index.lookup.clone()
            } else {
                indexes.remove(index_id);
                if indexes.len() >= MAX_CACHED_INDEXES {
                    let oldest = indexes
                        .iter()
                        .filter(|(_, index)| index.lookup.peek().is_some())
                        .min_by_key(|(_, index)| index.last_used)
                        .map(|(index_id, _)| index_id.clone());
                    let Some(oldest) = oldest else {
                        return Err(Status::resource_exhausted(
                            "too many ingesthree metadata lookups",
                        )
                        .into());
                    };
                    indexes.remove(&oldest);
                }
                let index_id_owned = index_id.to_string();
                // Complete metadata work even if the first caller is cancelled. A
                // suspended shared future must not retain a metastore permit forever.
                let lookup = Arc::new(
                    async move {
                        tokio::time::timeout(
                            Duration::from_secs(30),
                            load_index(&index_id_owned, metastore),
                        )
                        .await
                        .map_err(|_| {
                            ResolveError::Status(Status::unavailable(
                                "index metadata lookup timed out",
                            ))
                        })?
                        .map(Arc::new)
                    }
                    .boxed()
                    .shared(),
                );
                indexes.insert(
                    index_id.to_string(),
                    IndexLookup {
                        lookup: lookup.clone(),
                        created_at: now,
                        last_used: now,
                    },
                );
                let completion = lookup.clone();
                let cache = Arc::downgrade(&self.indexes);
                let index_id = index_id.to_string();
                tokio::spawn(async move {
                    // Drive the Shared itself, so completed lookups remain evictable
                    // after caller cancellation and failed lookups are removed.
                    if completion.as_ref().clone().await.is_err()
                        && let Some(cache) = cache.upgrade()
                    {
                        let mut indexes = cache.lock().unwrap();
                        if indexes
                            .get(&index_id)
                            .map(|index| Arc::ptr_eq(&index.lookup, &completion))
                            .unwrap_or(false)
                        {
                            indexes.remove(&index_id);
                        }
                    }
                });
                lookup
            }
        };
        let result = lookup.as_ref().clone().await;
        let mut indexes = self.indexes.lock().unwrap();
        if result.is_err() {
            if indexes
                .get(index_id)
                .map(|index| Arc::ptr_eq(&index.lookup, &lookup))
                .unwrap_or(false)
            {
                indexes.remove(index_id);
            }
            return result;
        }
        // An invalidated lookup may finish, but it cannot install or return its old
        // configuration. Pointer identity also fences eviction followed by recreation.
        if !indexes
            .get(index_id)
            .map(|index| Arc::ptr_eq(&index.lookup, &lookup))
            .unwrap_or(false)
        {
            return Err(
                Status::unavailable("index metadata changed during resolution; retry").into(),
            );
        }
        result
    }

    pub fn invalidate(&self) {
        self.indexes.lock().unwrap().clear();
    }

    pub async fn watch(&self, cluster: &Cluster) -> ListenerHandle {
        let cache = self.clone();
        cluster
            .subscribe(METADATA_CHANGE_KEY, move |_| cache.invalidate())
            .await
    }
}

async fn load_index(
    index_id: &str,
    metastore: MetastoreServiceClient,
) -> Result<IntakeIndex, ResolveError> {
    let response = match metastore
        .index_metadata(IndexMetadataRequest::for_index_id(index_id.to_string()))
        .await
    {
        Ok(response) => response,
        Err(MetastoreError::NotFound(EntityKind::Index { .. })) => {
            return Err(ResolveError::Failure(IngestFailureReason::IndexNotFound));
        }
        Err(error) => return Err(metastore_error_to_status(error).into()),
    };
    let metadata = response
        .deserialize_index_metadata()
        .map_err(|error| Status::internal(error.to_string()))?;
    intake_index_from_metadata(metadata).await
}

/// Attempts to create an index from the highest-priority matching index template.
/// Runs outside the cached lookup so the `CreateIndexRequest` gossip notification cannot
/// invalidate the lookup that triggered creation.
pub(super) async fn create_index_from_template(
    index_id: &str,
    metastore: &MetastoreServiceClient,
    default_index_root_uri: &Uri,
) -> Result<Arc<IntakeIndex>, ResolveError> {
    let list_response = metastore
        .list_index_templates(ListIndexTemplatesRequest {})
        .await
        .map_err(metastore_error_to_status)?;
    let templates: Vec<IndexTemplate> = list_response
        .index_templates_json
        .into_iter()
        .map(|json| serde_utils::from_json_str(&json))
        .collect::<Result<_, _>>()
        .map_err(metastore_error_to_status)?;
    let Some(template) = IndexTemplate::find_match(&templates, index_id) else {
        return Err(ResolveError::Failure(IngestFailureReason::IndexNotFound));
    };
    let index_config = template
        .apply_template(index_id.to_string(), default_index_root_uri)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let source_configs = [SourceConfig::ingest(), SourceConfig::cli()];
    let create_request =
        CreateIndexRequest::try_from_index_and_source_configs(&index_config, &source_configs)
            .map_err(metastore_error_to_status)?;
    let metadata = match metastore.create_index(create_request).await {
        Ok(response) => response
            .deserialize_index_metadata()
            .map_err(|error| Status::internal(error.to_string()))?,
        Err(MetastoreError::AlreadyExists(EntityKind::Index { .. })) => {
            let response = metastore
                .index_metadata(IndexMetadataRequest::for_index_id(index_id.to_string()))
                .await
                .map_err(metastore_error_to_status)?;
            response
                .deserialize_index_metadata()
                .map_err(|error| Status::internal(error.to_string()))?
        }
        Err(error) => return Err(metastore_error_to_status(error).into()),
    };
    intake_index_from_metadata(metadata).await.map(Arc::new)
}

fn metastore_error_to_status(error: MetastoreError) -> Status {
    Status::new(error.error_code().grpc_status_code(), error.to_string())
}

async fn intake_index_from_metadata(metadata: IndexMetadata) -> Result<IntakeIndex, ResolveError> {
    let Some(source) = metadata
        .sources
        .get(INGEST_V2_SOURCE_ID)
        .filter(|source| source.enabled && matches!(source.source_params, SourceParams::Ingest))
    else {
        return Err(ResolveError::Failure(IngestFailureReason::SourceNotFound));
    };
    if source.input_format != SourceInputFormat::Json || source.transform_config.is_some() {
        return Err(Status::invalid_argument(
            "ingesthree requires a JSON ingest source without a transform",
        )
        .into());
    }
    let index_config = metadata.index_config;
    let mapper = if index_config.ingest_settings.validate_docs {
        Some(
            run_cpu_intensive(move || {
                build_doc_mapper(&index_config.doc_mapping, &index_config.search_settings)
            })
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .map_err(|error| Status::internal(error.to_string()))?,
        )
    } else {
        None
    };
    Ok(IntakeIndex {
        index_uid: metadata.index_uid,
        mapper,
    })
}
