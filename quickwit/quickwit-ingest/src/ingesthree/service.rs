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

use std::collections::HashSet;
use std::sync::Arc;

use quickwit_cluster::{Cluster, ListenerHandle};
use quickwit_common::tower::GrpcMetricsLayer;
use quickwit_common::uri::Uri;
use quickwit_config::INGEST_V2_SOURCE_ID;
use quickwit_proto::ingest::ingesthree::ingesthree_service_server::{
    IngesthreeService as GrpcIngesthreeService, IngesthreeServiceServer,
};
use quickwit_proto::ingest::{
    CommitTypeV2, IngestFailure, IngestFailureReason, IngestRequestV2, IngestResponseV2,
    IngestSubrequest, IngestSuccess,
};
use quickwit_proto::metastore::MetastoreServiceClient;
use tonic::{Request, Response, Status};

use super::metadata_cache::{MetadataCache, ResolveError, create_index_from_template};
use super::{IngestError, WriteQueue};
use crate::IngestServiceError;

/// Caches each index incarnation, its source checks, and its document mapper.
/// Document validation follows the index's ingest settings.
/// The supplied queue owns recovery, admission limits, upload, and shutdown.
#[derive(Clone)]
pub struct IngesthreeService {
    metastore: MetastoreServiceClient,
    queue: WriteQueue,
    grpc_metrics: GrpcMetricsLayer,
    metadata_cache: MetadataCache,
    default_index_root_uri: Option<Uri>,
    _metadata_listener: Option<Arc<ListenerHandle>>,
}

impl IngesthreeService {
    pub fn new(metastore: MetastoreServiceClient, queue: WriteQueue) -> Self {
        Self {
            metastore,
            queue,
            grpc_metrics: GrpcMetricsLayer::new("ingesthree", "server"),
            metadata_cache: MetadataCache::default(),
            default_index_root_uri: None,
            _metadata_listener: None,
        }
    }

    /// Enables auto-creating missing indexes from matching index templates.
    pub fn with_default_index_root_uri(mut self, default_index_root_uri: Uri) -> Self {
        self.default_index_root_uri = Some(default_index_root_uri);
        self
    }

    /// Install lifecycle notifications before exposing production intake.
    pub async fn with_metadata_updates(mut self, cluster: &Cluster) -> Self {
        self._metadata_listener = Some(Arc::new(self.metadata_cache.watch(cluster).await));
        self
    }

    /// Mount separately from the public router and v2 ingester services.
    pub fn into_grpc_server(self) -> IngesthreeServiceServer<Self> {
        IngesthreeServiceServer::new(self)
    }

    async fn append(&self, subrequest: IngestSubrequest) -> Result<IngestResponseV2, Status> {
        let reject = |reason| {
            Ok(IngestResponseV2 {
                successes: Vec::new(),
                failures: vec![failure(&subrequest, reason)],
            })
        };
        if subrequest.source_id != INGEST_V2_SOURCE_ID {
            return reject(IngestFailureReason::SourceNotFound);
        }
        let metadata = match self
            .metadata_cache
            .resolve(&subrequest.index_id, self.metastore.clone())
            .await
        {
            Ok(metadata) => metadata,
            Err(ResolveError::Failure(IngestFailureReason::IndexNotFound)) => {
                let Some(default_index_root_uri) = self.default_index_root_uri.as_ref() else {
                    return reject(IngestFailureReason::IndexNotFound);
                };
                match create_index_from_template(
                    &subrequest.index_id,
                    &self.metastore,
                    default_index_root_uri,
                )
                .await
                {
                    Ok(metadata) => metadata,
                    Err(ResolveError::Failure(reason)) => return reject(reason),
                    Err(ResolveError::Status(status)) => return Err(status),
                }
            }
            Err(ResolveError::Failure(reason)) => return reject(reason),
            Err(ResolveError::Status(status)) => return Err(status),
        };
        let batch = subrequest
            .doc_batch
            .expect("request shape checked before append");
        let appended = self
            .queue
            .append(metadata.index_uid.clone(), batch, metadata.mapper.clone())
            .await
            .map_err(|error| match error {
                IngestError::QueueFull | IngestError::StorageFull | IngestError::OpenFileLimit => {
                    Status::resource_exhausted(error.to_string())
                }
                IngestError::Unavailable => Status::unavailable(error.to_string()),
                IngestError::InvalidRequest(message) => Status::invalid_argument(message),
                IngestError::Internal(error) => Status::internal(error.to_string()),
            })?;
        Ok(IngestResponseV2 {
            successes: vec![IngestSuccess {
                subrequest_id: subrequest.subrequest_id,
                index_uid: Some(metadata.index_uid.clone()),
                source_id: subrequest.source_id,
                num_ingested_docs: appended.num_docs as u32,
                parse_failures: appended.parse_failures,
            }],
            failures: Vec::new(),
        })
    }

    async fn ingest_request(
        &self,
        request: Request<IngestRequestV2>,
    ) -> Result<Response<IngestResponseV2>, Status> {
        let request = request.into_inner();
        validate_request(&request).map_err(|error| Status::invalid_argument(error.to_string()))?;
        // The router splits a public request into individual index batches. A status
        // therefore never hides successful writes to another index in the same RPC.
        if request.subrequests.len() != 1 {
            return Err(Status::invalid_argument(
                "internal intake requires exactly one subrequest",
            ));
        }
        let subrequest = request.subrequests.into_iter().next().unwrap();
        self.append(subrequest).await.map(Response::new)
    }
}

#[async_trait::async_trait]
impl GrpcIngesthreeService for IngesthreeService {
    async fn ingest(
        &self,
        request: Request<IngestRequestV2>,
    ) -> Result<Response<IngestResponseV2>, Status> {
        self.grpc_metrics
            .instrument_rpc("ingest", self.ingest_request(request))
            .await
    }
}

pub(super) fn failure(subrequest: &IngestSubrequest, reason: IngestFailureReason) -> IngestFailure {
    IngestFailure {
        subrequest_id: subrequest.subrequest_id,
        index_id: subrequest.index_id.clone(),
        source_id: subrequest.source_id.clone(),
        reason: reason as i32,
    }
}

/// Reject request-wide errors before any index can accept data.
pub(super) fn validate_request(request: &IngestRequestV2) -> Result<(), IngestServiceError> {
    if request.commit_type != CommitTypeV2::Auto as i32 {
        return Err(IngestServiceError::BadRequest(
            "ingesthree supports only Auto commits; Force and WaitFor are unsupported".into(),
        ));
    }
    let mut subrequest_ids = HashSet::new();
    for subrequest in &request.subrequests {
        if !subrequest_ids.insert(subrequest.subrequest_id) {
            return Err(IngestServiceError::BadRequest(
                "duplicate subrequest ID".into(),
            ));
        }
        let Some(batch) = &subrequest.doc_batch else {
            return Err(IngestServiceError::BadRequest(
                "missing document batch".into(),
            ));
        };
        let document_bytes = batch
            .doc_lengths
            .iter()
            .try_fold(0usize, |sum, len| sum.checked_add(*len as usize));
        if batch.is_empty()
            || batch.doc_lengths.len() != batch.doc_uids.len()
            || document_bytes != Some(batch.doc_buffer.len())
        {
            return Err(IngestServiceError::BadRequest(
                "empty or inconsistent document batch".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use quickwit_config::{IndexConfig, SourceConfig, SourceInputFormat, SourceParams};
    use quickwit_metastore::{IndexMetadata, IndexMetadataResponseExt};
    use quickwit_metrics::{Counter, Gauge, counter, gauge, labels};
    use quickwit_proto::ingest::DocBatchV2;
    use quickwit_proto::metastore::{
        EntityKind, IndexMetadataRequest, IndexMetadataResponse, MetastoreError,
        MockMetastoreService,
    };
    use quickwit_proto::types::IndexUid;
    use quickwit_proto::{ServiceError, ServiceErrorCode};

    use super::*;
    use crate::ingesthree::DocumentFileReader;

    fn payload() -> IngestRequestV2 {
        IngestRequestV2 {
            commit_type: CommitTypeV2::Auto as i32,
            subrequests: vec![IngestSubrequest {
                subrequest_id: 7,
                index_id: "logs".into(),
                source_id: INGEST_V2_SOURCE_ID.into(),
                doc_batch: Some(DocBatchV2::for_test([r#"{"body":"hello"}"#])),
            }],
        }
    }

    fn metadata() -> IndexMetadata {
        let mut config = IndexConfig::for_test("logs", "ram:///logs");
        config.doc_mapping.timestamp_field = None;
        let mut metadata =
            IndexMetadata::new_with_index_uid(IndexUid::for_test("logs", 123), config);
        metadata
            .add_source(SourceConfig::for_test(
                INGEST_V2_SOURCE_ID,
                SourceParams::Ingest,
            ))
            .unwrap();
        metadata
    }

    fn metastore(metadata: IndexMetadata, calls: usize) -> MetastoreServiceClient {
        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .times(calls)
            .returning(move |request| {
                assert_eq!(request, IndexMetadataRequest::for_index_id("logs".into()));
                IndexMetadataResponse::try_from_index_metadata(&metadata)
            });
        MetastoreServiceClient::from_mock(mock)
    }

    fn service_metrics(service: &mut IngesthreeService, test: &'static str) -> (Counter, Gauge) {
        service.grpc_metrics =
            GrpcMetricsLayer::new_with_labels("ingesthree", "server", labels!("test" => test));
        let requests = counter!(
            name: "requests_total",
            description: "Total number of gRPC requests processed.",
            subsystem: "grpc",
            "service" => "ingesthree", "grpc_service" => "ingesthree", "kind" => "server", "rpc" => "ingest",
        );
        let in_flight = gauge!(
            name: "requests_in_flight",
            description: "Number of gRPC requests in-flight.",
            subsystem: "grpc",
            "service" => "ingesthree", "grpc_service" => "ingesthree", "kind" => "server", "rpc" => "ingest",
        );
        (
            counter!(parent: requests, "test" => test),
            gauge!(parent: in_flight, "test" => test),
        )
    }

    #[tokio::test]
    async fn test_ingesthree_service_cancellation_releases_grpc_in_flight() {
        let directory = tempfile::tempdir().unwrap();
        let queue = WriteQueue::open(directory.path().into(), 100_000, 100_000, None)
            .await
            .unwrap();
        let metastore = MetastoreServiceClient::mocked()
            .intercept_index_metadata(|_inner, _request| std::future::pending());
        let mut service = IngesthreeService::new(metastore, queue.clone());
        let (requests, in_flight) = service_metrics(&mut service, "service_cancellation");
        let mut response = Box::pin(service.ingest(Request::new(payload())));
        assert!(futures::poll!(&mut response).is_pending());
        assert_eq!(in_flight.get(), 1.0);
        drop(response);
        assert_eq!(in_flight.get(), 0.0);
        assert_eq!(
            counter!(parent: requests, "status" => "cancelled", "code" => "cancelled").get(),
            1
        );
        assert!(queue.finish().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_ingesthree_rejects_commit_modes_and_malformed_batches_before_writes() {
        let directory = tempfile::tempdir().unwrap();
        let queue = WriteQueue::open(directory.path().into(), 100_000, 100_000, None)
            .await
            .unwrap();
        let service = IngesthreeService::new(
            MetastoreServiceClient::from_mock(MockMetastoreService::new()),
            queue.clone(),
        );
        for commit_type in [
            CommitTypeV2::Force as i32,
            CommitTypeV2::WaitFor as i32,
            0,
            99,
        ] {
            let mut payload = payload();
            payload.commit_type = commit_type;
            assert_eq!(
                service
                    .ingest(Request::new(payload))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        let mut malformed = payload();
        malformed.subrequests[0]
            .doc_batch
            .as_mut()
            .unwrap()
            .doc_lengths[0] = 999;
        assert_eq!(
            service
                .ingest(Request::new(malformed))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let mut multiple = payload();
        let mut second = multiple.subrequests[0].clone();
        second.subrequest_id += 1;
        multiple.subrequests.push(second);
        assert_eq!(
            service
                .ingest(Request::new(multiple))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(queue.finish().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_ingesthree_resolves_incarnation_and_applies_validation_setting() {
        let valid = r#"{"body":"hello"}"#;
        let invalid = "invalid JSON";
        for (validate_docs, documents, expected_document) in [
            (true, vec![valid, invalid], valid),
            (false, vec![invalid], invalid),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let queue = WriteQueue::open(directory.path().into(), 100_000, 100_000, None)
                .await
                .unwrap();
            let mut metadata = metadata();
            metadata.index_config.ingest_settings.validate_docs = validate_docs;
            let mut service = IngesthreeService::new(metastore(metadata, 1), queue.clone());
            let (requests, in_flight) = service_metrics(
                &mut service,
                if validate_docs {
                    "validation_enabled"
                } else {
                    "validation_disabled"
                },
            );
            let mut payload = payload();
            payload.subrequests[0].doc_batch = Some(DocBatchV2::for_test(documents));
            let response = service
                .ingest(Request::new(payload))
                .await
                .unwrap()
                .into_inner();
            assert!(response.failures.is_empty());
            assert_eq!(response.successes.len(), 1);
            let success = &response.successes[0];
            assert_eq!(success.index_uid, Some(IndexUid::for_test("logs", 123)));
            assert_eq!(success.source_id, INGEST_V2_SOURCE_ID);
            assert_eq!(success.num_ingested_docs, 1);
            assert_eq!(success.parse_failures.len(), usize::from(validate_docs));
            assert_eq!(
                counter!(parent: requests, "status" => "success", "code" => "ok").get(),
                1
            );
            assert_eq!(in_flight.get(), 0.0);
            let files = queue.finish().await.unwrap();
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].index_uid, IndexUid::for_test("logs", 123));
            assert_eq!(files[0].num_docs, 1);
            let mut reader =
                DocumentFileReader::open(&files[0].path, &files[0].index_uid, files[0].num_bytes)
                    .unwrap();
            assert_eq!(reader.read_document().unwrap().unwrap(), expected_document);
            assert!(reader.read_document().unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn test_ingesthree_source_checks_and_missing_index_do_not_write() {
        let directory = tempfile::tempdir().unwrap();
        let queue = WriteQueue::open(directory.path().into(), 100_000, 100_000, None)
            .await
            .unwrap();
        let service = IngesthreeService::new(
            MetastoreServiceClient::from_mock(MockMetastoreService::new()),
            queue.clone(),
        );
        let mut wrong_source = payload();
        wrong_source.subrequests[0].source_id = "other".into();
        let response = service
            .ingest(Request::new(wrong_source))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response.failures[0].reason(),
            IngestFailureReason::SourceNotFound
        );

        let mut disabled = metadata();
        disabled
            .sources
            .get_mut(INGEST_V2_SOURCE_ID)
            .unwrap()
            .enabled = false;
        let service = IngesthreeService::new(metastore(disabled, 1), queue.clone());
        let response = service
            .ingest(Request::new(payload()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response.failures[0].reason(),
            IngestFailureReason::SourceNotFound
        );

        let mut missing = MockMetastoreService::new();
        missing.expect_index_metadata().times(1).returning(|_| {
            Err(MetastoreError::NotFound(EntityKind::Index {
                index_id: "logs".into(),
            }))
        });
        let service =
            IngesthreeService::new(MetastoreServiceClient::from_mock(missing), queue.clone());
        let response = service
            .ingest(Request::new(payload()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response.failures[0].reason(),
            IngestFailureReason::IndexNotFound
        );

        let mut non_json = metadata();
        non_json
            .sources
            .get_mut(INGEST_V2_SOURCE_ID)
            .unwrap()
            .input_format = SourceInputFormat::PlainText;
        let service = IngesthreeService::new(metastore(non_json, 1), queue.clone());
        assert_eq!(
            service
                .ingest(Request::new(payload()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(queue.finish().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_ingesthree_capacity_and_draining_are_honest_errors() {
        for (queue_bytes, disk_bytes) in [(1, 100_000), (100_000, 1)] {
            let directory = tempfile::tempdir().unwrap();
            let queue = WriteQueue::open(directory.path().into(), queue_bytes, disk_bytes, None)
                .await
                .unwrap();
            let service = IngesthreeService::new(metastore(metadata(), 1), queue.clone());
            assert_eq!(
                service
                    .ingest(Request::new(payload()))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::ResourceExhausted
            );
            assert!(queue.finish().await.unwrap().is_empty());
            assert_eq!(
                service
                    .ingest(Request::new(payload()))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unavailable
            );
        }
        let mut invalid = payload();
        invalid.commit_type = CommitTypeV2::Force as i32;
        assert!(matches!(
            validate_request(&invalid).unwrap_err().error_code(),
            ServiceErrorCode::BadRequest
        ));
    }

    #[tokio::test]
    async fn test_ingesthree_auto_creates_index_from_template() {
        use quickwit_config::IndexTemplate;
        use quickwit_proto::metastore::{
            CreateIndexResponse, ListIndexTemplatesResponse, serde_utils,
        };

        let directory = tempfile::tempdir().unwrap();
        let queue = WriteQueue::open(directory.path().into(), 100_000, 100_000, None)
            .await
            .unwrap();
        let template = IndexTemplate::for_test("logs-template", &["logs*"], 100);
        let template_json = serde_utils::to_json_str(&template).unwrap();
        let created = metadata();
        let created_json = serde_utils::to_json_str(&created).unwrap();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata().times(1).returning(|_| {
            Err(MetastoreError::NotFound(EntityKind::Index {
                index_id: "logs".into(),
            }))
        });
        mock.expect_list_index_templates()
            .times(1)
            .returning(move |_| {
                Ok(ListIndexTemplatesResponse {
                    index_templates_json: vec![template_json.clone()],
                })
            });
        let created_uid = created.index_uid.clone();
        mock.expect_create_index().times(1).returning(move |_| {
            Ok(CreateIndexResponse {
                index_uid: Some(created_uid.clone()),
                index_metadata_json: created_json.clone(),
            })
        });

        let service =
            IngesthreeService::new(MetastoreServiceClient::from_mock(mock), queue.clone())
                .with_default_index_root_uri(Uri::for_test("ram:///indexes"));
        let response = service
            .ingest(Request::new(payload()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.successes.len(), 1);
        assert_eq!(response.successes[0].num_ingested_docs, 1);
        assert!(response.failures.is_empty());

        let files = queue.finish().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].index_uid, created.index_uid);
    }
}
