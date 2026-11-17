// Copyright (c) Zefchain Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A fake committee for benchmarking the client alone (`linera-lite-benchmark` in its default
//! `--client-mode lite`). One process serves every validator of a committee, each on its own
//! public gRPC port, and answers just the three round trips the lite client makes per block:
//!
//! - a block proposal gets a `ConfirmedBlock` vote, without any check, execution or storage;
//! - a chain info query returns the chain's tip and, if asked, the block value last voted on;
//! - a (lite or full) confirmed certificate advances the tip and is acknowledged with a
//!   `ChainInfoResponse` signed by that validator's real key, which the client verifies.
//!
//! The confirmed block is built once per proposal with an empty execution outcome and shared by
//! all validators, and votes carry a fixed signature, which the lite client copies into the
//! certificate without verifying. So the per-block work here is one block hash plus one
//! signature per validator for the certificate acknowledgements, and the client is what gets
//! measured. Every other RPC is unimplemented.
//!
//! With `--lagging K`, the first `K` validators keep their own height per chain and miss a
//! fraction `--lag-miss-rate` of the certificates for blocks they voted on: the certificate is
//! never answered (as if lost or delayed past the client's quorum), so the validator stays one
//! block behind. It then rejects the chain's next proposal with `UnexpectedBlockHeight`, and the
//! client has to send it the missed certificate again before it votes, which is the extra work
//! a client does for lagging validators. Missed and re-sent certificates are counted and
//! reported every `--report-interval` seconds.

use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use clap::Parser as _;
use futures::{future::try_join_all, stream};
use linera_base::{
    crypto::{CryptoHash, ValidatorSecretKey, ValidatorSignature},
    data_types::{Amount, BlockHeight, Epoch, Round, Timestamp},
    identifiers::ChainId,
};
use linera_chain::{
    data_types::{
        BlockExecutionOutcome, BlockProposal, LiteValue, LiteVote, OperationResult, ProposedBlock,
    },
    manager::ChainManagerInfo,
    types::{Block, CertificateKind, CertificateValue as _, ConfirmedBlock},
};
use linera_client::config::ValidatorServerConfig;
use linera_core::{
    data_types::{ChainInfo, ChainInfoQuery, ChainInfoResponse},
    node::NodeError,
};
use linera_rpc::{
    grpc::{
        api::{
            self,
            validator_node_server::{ValidatorNode, ValidatorNodeServer},
            BlobContent, BlobId, BlobIds, Certificate, CertificatesBatchRequest,
            CertificatesBatchResponse, ChainInfoResult, HandlePendingBlobRequest,
            NetworkDescription, Notification, PendingBlobRequest, PendingBlobResult,
            SubscriptionRequest, VersionInfo,
        },
        GRPC_MAX_MESSAGE_SIZE,
    },
    HandleConfirmedCertificateRequest, HandleLiteCertRequest,
};
use tonic::{transport::Server, Request, Response, Status};

/// Serves a fake committee for client-only benchmarks.
#[derive(clap::Parser)]
#[command(name = "linera-mock-validator")]
struct Args {
    /// The validators' server configurations (from `linera-server generate`): each validator's
    /// secret key and the public port it listens on.
    #[arg(long, num_args = 1.., required = true)]
    server_configs: Vec<PathBuf>,
    /// The address to listen on.
    #[arg(long, default_value = "0.0.0.0")]
    listen: String,
    /// The number of Tokio worker threads.
    #[arg(long)]
    tokio_threads: Option<usize>,
    /// How many validators (the first ones in `--server-configs`) lag behind.
    #[arg(long, default_value_t = 0)]
    lagging: usize,
    /// The fraction of certificates, for blocks it voted on, that a lagging validator misses.
    #[arg(long, default_value_t = 0.0)]
    lag_miss_rate: f64,
    /// How long a lagging validator holds a missed certificate before failing it, in seconds
    /// (the client stops waiting long before, once it has a quorum).
    #[arg(long, default_value_t = 60)]
    lag_hold_seconds: u64,
    /// How often to print the lagging validators' counters, in seconds (0: never).
    #[arg(long, default_value_t = 10)]
    report_interval: u64,
}

/// What every validator knows about one chain.
#[derive(Default)]
struct ChainState {
    /// The height of the next block to commit, and the hash of the last committed one.
    next_block_height: BlockHeight,
    block_hash: Option<CryptoHash>,
    /// The last proposal voted on.
    voted: Option<Voted>,
}

/// A proposal voted on, with the replies every validator gives about it, encoded once.
struct Voted {
    /// The proposal's encoded content, to recognize it when it reaches the other validators.
    content: Vec<u8>,
    height: BlockHeight,
    value_hash: CryptoHash,
    /// The reply to the proposal: the vote.
    vote: ChainInfoResult,
    /// The reply to a chain info query asking for the value voted on.
    value: ChainInfoResult,
}

/// The state shared by all the fake validators, split into shards to reduce lock contention.
struct Chains {
    shards: Vec<Mutex<HashMap<ChainId, ChainState>>>,
}

impl Chains {
    fn new() -> Self {
        Self {
            shards: (0..256).map(|_| Mutex::new(HashMap::new())).collect(),
        }
    }

    fn with<T>(&self, chain_id: ChainId, f: impl FnOnce(&mut ChainState) -> T) -> T {
        let index = chain_id.0.as_bytes()[0] as usize % self.shards.len();
        let mut shard = self.shards[index].lock().unwrap();
        f(shard.entry(chain_id).or_default())
    }
}

#[derive(Clone)]
struct MockValidator {
    secret: Arc<ValidatorSecretKey>,
    vote_signature: ValidatorSignature,
    chains: Arc<Chains>,
    /// Set for a lagging validator.
    lag: Option<Arc<Lag>>,
}

/// A lagging validator's own view of every chain, and its counters.
struct Lag {
    /// This validator's index in the committee, mixed into which certificates it misses.
    index: u64,
    /// Missed certificates per 2^32, compared against a hash of the certificate.
    miss_threshold: u64,
    hold: Duration,
    /// The height of the next block this validator expects on each chain.
    heights: Vec<Mutex<HashMap<ChainId, BlockHeight>>>,
    /// Certificates missed on purpose.
    missed: AtomicU64,
    /// Proposals rejected because this validator was behind.
    behind: AtomicU64,
    /// Certificates for earlier blocks that the client sent again.
    resent: AtomicU64,
}

impl Lag {
    fn new(index: u64, miss_rate: f64, hold: Duration) -> Self {
        Self {
            index,
            miss_threshold: (miss_rate.clamp(0.0, 1.0) * (1u64 << 32) as f64) as u64,
            hold,
            heights: (0..256).map(|_| Mutex::new(HashMap::new())).collect(),
            missed: AtomicU64::new(0),
            behind: AtomicU64::new(0),
            resent: AtomicU64::new(0),
        }
    }

    fn with<T>(&self, chain_id: ChainId, f: impl FnOnce(&mut BlockHeight) -> T) -> T {
        let index = chain_id.0.as_bytes()[0] as usize % self.heights.len();
        let mut shard = self.heights[index].lock().unwrap();
        f(shard.entry(chain_id).or_default())
    }

    /// Whether to miss the certificate for `value_hash`: a fixed pseudo-random choice per
    /// (validator, block), so runs are reproducible and validators miss different blocks.
    fn misses(&self, value_hash: CryptoHash) -> bool {
        let bytes = value_hash.as_bytes();
        let mut x = u64::from_le_bytes(bytes[..8].try_into().unwrap())
            ^ self.index.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        // splitmix64 finalizer
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
        (x >> 32) < self.miss_threshold
    }
}

/// The empty outcome every proposal is voted on with (as in the server's consensus-only mode).
fn empty_outcome(block: &ProposedBlock) -> BlockExecutionOutcome {
    let transactions = block.transactions.len();
    BlockExecutionOutcome {
        messages: vec![Vec::new(); transactions],
        previous_message_blocks: Default::default(),
        previous_event_blocks: Default::default(),
        state_hash: CryptoHash::from([0u8; 32]),
        oracle_responses: vec![Vec::new(); transactions],
        events: vec![Vec::new(); transactions],
        blobs: vec![Vec::new(); transactions],
        operation_results: vec![OperationResult(Vec::new()); block.operations().count()],
    }
}

fn chain_info(chain_id: ChainId, state: &ChainState) -> ChainInfo {
    ChainInfo {
        chain_id,
        epoch: Epoch::ZERO,
        description: None,
        manager: Box::default(),
        chain_balance: Amount::ZERO,
        block_hash: state.block_hash,
        timestamp: Timestamp::now(),
        next_block_height: state.next_block_height,
        state_hash: None,
        requested_owner_balance: None,
        committee_hash: None,
        requested_pending_message_bundles: Vec::new(),
        requested_sent_certificate_hashes: Vec::new(),
        count_received_log: 0,
        requested_received_log: Vec::new(),
        requested_previous_event_blocks: Default::default(),
        requested_latest_checkpoint_height: None,
    }
}

fn invalid(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}

fn encode(response: ChainInfoResponse) -> Result<ChainInfoResult, Status> {
    ChainInfoResult::try_from(response).map_err(|error| Status::internal(error.to_string()))
}

fn result(response: ChainInfoResponse) -> Result<Response<ChainInfoResult>, Status> {
    Ok(Response::new(encode(response)?))
}

impl MockValidator {
    /// Records a committed block and returns this validator's signed acknowledgement.
    fn commit(&self, chain_id: ChainId, value_hash: CryptoHash) -> ChainInfoResponse {
        let info = self.chains.with(chain_id, |state| {
            if let Some(voted) = &state.voted {
                if voted.value_hash == value_hash && voted.height >= state.next_block_height {
                    state.next_block_height = voted.height.try_add_one().unwrap_or(voted.height);
                    state.block_hash = Some(value_hash);
                }
            }
            chain_info(chain_id, state)
        });
        ChainInfoResponse::new(info, Some(&self.secret))
    }

    /// The block height and value hash this validator last voted on for `chain_id`, if any.
    fn voted(&self, chain_id: ChainId) -> Option<(BlockHeight, CryptoHash)> {
        self.chains.with(chain_id, |state| {
            state
                .voted
                .as_ref()
                .map(|voted| (voted.height, voted.value_hash))
        })
    }

    /// A lagging validator's handling of the certificate for block `height` with `value_hash`
    /// (`height` is `None` for a lite certificate, which doesn't carry it). Returns the reply,
    /// after holding it for a while if the certificate is missed.
    async fn lagging_commit(
        &self,
        lag: &Lag,
        chain_id: ChainId,
        value_hash: CryptoHash,
        height: Option<BlockHeight>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        let voted = self.voted(chain_id);
        // The block this validator just voted on: the only certificate it may miss. A
        // certificate for an earlier block is the client catching it up.
        let current = voted.filter(|(_, hash)| *hash == value_hash);
        let Some(height) = height.or(current.map(|(height, _)| height)) else {
            // A lite certificate for a value this validator doesn't hold: the client then
            // sends the full certificate.
            return encode_error(NodeError::MissingCertificateValue);
        };
        let own = lag.with(chain_id, |own| *own);
        if height < own {
            return result(
                self.commit(chain_id, value_hash)
                    .with_height(own, &self.secret),
            );
        }
        if height > own {
            return encode_error(NodeError::UnexpectedBlockHeight {
                expected_block_height: own,
                found_block_height: height,
            });
        }
        if current.is_some() && lag.misses(value_hash) {
            lag.missed.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(lag.hold).await;
            return Err(Status::unavailable(
                "lagging validator missed the certificate",
            ));
        }
        if current.is_none() {
            lag.resent.fetch_add(1, Ordering::Relaxed);
        }
        let next = height.try_add_one().unwrap_or(height);
        lag.with(chain_id, |own| *own = (*own).max(next));
        result(
            self.commit(chain_id, value_hash)
                .with_height(next, &self.secret),
        )
    }

    /// Votes for a proposal (every validator votes for every proposal).
    fn vote(&self, request: api::BlockProposal) -> Result<Response<ChainInfoResult>, Status> {
        let chain_id = request
            .chain_id
            .clone()
            .ok_or_else(|| invalid("missing chain ID"))
            .and_then(|id| ChainId::try_from(id).map_err(invalid))?;
        // The first validator to see a proposal decodes it and builds the replies; the others
        // recognize its bytes and reuse them.
        let known = self.chains.with(chain_id, |state| {
            state
                .voted
                .as_ref()
                .filter(|voted| voted.content == request.content)
                .map(|voted| voted.vote.clone())
        });
        if let Some(vote) = known {
            return Ok(Response::new(vote));
        }
        let content = request.content.clone();
        let proposal = BlockProposal::try_from(request).map_err(invalid)?;
        let block = &proposal.content.block;
        let height = block.height;
        let value = ConfirmedBlock::new(Block::new(block.clone(), empty_outcome(block)));
        let value_hash = value.hash();
        let vote = LiteVote {
            value: LiteValue {
                value_hash,
                chain_id,
                kind: CertificateKind::Confirmed,
            },
            round: proposal.content.round,
            unlocking_round: None,
            first_round: proposal.content.round == Round::Fast,
            justification_commitment: None,
            signature: self.vote_signature,
        };
        let tip = self
            .chains
            .with(chain_id, |state| chain_info(chain_id, state));
        let mut vote_info = tip.clone();
        vote_info.manager = Box::new(ChainManagerInfo {
            pending: Some(vote),
            ..ChainManagerInfo::default()
        });
        let mut value_info = tip;
        value_info.manager = Box::new(ChainManagerInfo {
            requested_confirmed: Some(Box::new(value)),
            ..ChainManagerInfo::default()
        });
        let vote = encode(ChainInfoResponse::new(vote_info, None))?;
        let value = encode(ChainInfoResponse::new(value_info, None))?;
        self.chains.with(chain_id, |state| {
            state.voted = Some(Voted {
                content,
                height,
                value_hash,
                vote: vote.clone(),
                value,
            });
        });
        Ok(Response::new(vote))
    }
}

trait WithHeight {
    fn with_height(self, height: BlockHeight, secret: &ValidatorSecretKey) -> Self;
}

impl WithHeight for ChainInfoResponse {
    /// Re-signs the acknowledgement with this validator's own next block height.
    fn with_height(self, height: BlockHeight, secret: &ValidatorSecretKey) -> Self {
        let mut info = *self.info;
        info.next_block_height = height;
        ChainInfoResponse::new(info, Some(secret))
    }
}

fn encode_error(error: NodeError) -> Result<Response<ChainInfoResult>, Status> {
    let result =
        ChainInfoResult::try_from(error).map_err(|error| Status::internal(error.to_string()))?;
    Ok(Response::new(result))
}

#[async_trait]
impl ValidatorNode for MockValidator {
    type SubscribeStream = stream::Empty<Result<Notification, Status>>;
    type DownloadBlobsStream = stream::Empty<Result<BlobContent, Status>>;

    async fn handle_block_proposal(
        &self,
        request: Request<api::BlockProposal>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        let request = request.into_inner();
        let Some(lag) = &self.lag else {
            return self.vote(request);
        };
        let chain_id = request
            .chain_id
            .clone()
            .ok_or_else(|| invalid("missing chain ID"))
            .and_then(|id| ChainId::try_from(id).map_err(invalid))?;
        let vote = self.vote(request)?;
        let height = self
            .voted(chain_id)
            .map(|(height, _)| height)
            .unwrap_or_default();
        let own = lag.with(chain_id, |own| *own);
        if own < height {
            lag.behind.fetch_add(1, Ordering::Relaxed);
            return encode_error(NodeError::UnexpectedBlockHeight {
                expected_block_height: own,
                found_block_height: height,
            });
        }
        Ok(vote)
    }

    async fn handle_lite_certificate(
        &self,
        request: Request<api::LiteCertificate>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        let request = HandleLiteCertRequest::try_from(request.into_inner()).map_err(invalid)?;
        let value = request.certificate.value;
        match &self.lag {
            Some(lag) => {
                self.lagging_commit(lag, value.chain_id, value.value_hash, None)
                    .await
            }
            None => result(self.commit(value.chain_id, value.value_hash)),
        }
    }

    async fn handle_confirmed_certificate(
        &self,
        request: Request<api::HandleConfirmedCertificateRequest>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        let request =
            HandleConfirmedCertificateRequest::try_from(request.into_inner()).map_err(invalid)?;
        let certificate = request.certificate;
        let chain_id = certificate.inner().chain_id();
        match &self.lag {
            Some(lag) => {
                let height = certificate.block().header.height;
                self.lagging_commit(lag, chain_id, certificate.hash(), Some(height))
                    .await
            }
            None => result(self.commit(chain_id, certificate.hash())),
        }
    }

    async fn handle_validated_certificate(
        &self,
        _request: Request<api::HandleValidatedCertificateRequest>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        Err(Status::unimplemented("validated certificates"))
    }

    async fn handle_timeout_certificate(
        &self,
        _request: Request<api::HandleTimeoutCertificateRequest>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        Err(Status::unimplemented("timeout certificates"))
    }

    async fn handle_chain_info_query(
        &self,
        request: Request<api::ChainInfoQuery>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        let query = ChainInfoQuery::try_from(request.into_inner()).map_err(invalid)?;
        let chain_id = query.chain_id;
        let reply = self.chains.with(chain_id, |state| match &state.voted {
            Some(voted) if query.request_manager_values => Ok(voted.value.clone()),
            _ => Err(chain_info(chain_id, state)),
        });
        match reply {
            Ok(value) => Ok(Response::new(value)),
            Err(info) => result(ChainInfoResponse::new(info, None)),
        }
    }

    async fn subscribe(
        &self,
        _request: Request<SubscriptionRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("subscribe"))
    }

    async fn get_version_info(
        &self,
        _request: Request<()>,
    ) -> Result<Response<VersionInfo>, Status> {
        Ok(Response::new(linera_version::VersionInfo::default().into()))
    }

    async fn get_network_description(
        &self,
        _request: Request<()>,
    ) -> Result<Response<NetworkDescription>, Status> {
        Err(Status::unimplemented("get_network_description"))
    }

    async fn get_shard_info(
        &self,
        _request: Request<api::ChainId>,
    ) -> Result<Response<api::ShardInfo>, Status> {
        Err(Status::unimplemented("get_shard_info"))
    }

    async fn upload_blob(
        &self,
        _request: Request<BlobContent>,
    ) -> Result<Response<BlobId>, Status> {
        Err(Status::unimplemented("upload_blob"))
    }

    async fn download_blob(
        &self,
        _request: Request<BlobId>,
    ) -> Result<Response<BlobContent>, Status> {
        Err(Status::unimplemented("download_blob"))
    }

    async fn download_blobs(
        &self,
        _request: Request<BlobIds>,
    ) -> Result<Response<Self::DownloadBlobsStream>, Status> {
        Err(Status::unimplemented("download_blobs"))
    }

    async fn download_pending_blob(
        &self,
        _request: Request<PendingBlobRequest>,
    ) -> Result<Response<PendingBlobResult>, Status> {
        Err(Status::unimplemented("download_pending_blob"))
    }

    async fn handle_pending_blob(
        &self,
        _request: Request<HandlePendingBlobRequest>,
    ) -> Result<Response<ChainInfoResult>, Status> {
        Err(Status::unimplemented("handle_pending_blob"))
    }

    async fn download_certificate(
        &self,
        _request: Request<api::CryptoHash>,
    ) -> Result<Response<Certificate>, Status> {
        Err(Status::unimplemented("download_certificate"))
    }

    async fn download_certificates(
        &self,
        _request: Request<CertificatesBatchRequest>,
    ) -> Result<Response<CertificatesBatchResponse>, Status> {
        Err(Status::unimplemented("download_certificates"))
    }

    async fn download_certificates_by_heights(
        &self,
        _request: Request<api::DownloadCertificatesByHeightsRequest>,
    ) -> Result<Response<CertificatesBatchResponse>, Status> {
        Err(Status::unimplemented("download_certificates_by_heights"))
    }

    async fn download_raw_certificates_by_heights(
        &self,
        _request: Request<api::DownloadCertificatesByHeightsRequest>,
    ) -> Result<Response<api::RawCertificatesBatch>, Status> {
        Err(Status::unimplemented(
            "download_raw_certificates_by_heights",
        ))
    }

    async fn blob_last_used_by(
        &self,
        _request: Request<BlobId>,
    ) -> Result<Response<api::CryptoHash>, Status> {
        Err(Status::unimplemented("blob_last_used_by"))
    }

    async fn blob_last_used_by_certificate(
        &self,
        _request: Request<BlobId>,
    ) -> Result<Response<Certificate>, Status> {
        Err(Status::unimplemented("blob_last_used_by_certificate"))
    }

    async fn missing_blob_ids(
        &self,
        _request: Request<BlobIds>,
    ) -> Result<Response<BlobIds>, Status> {
        Err(Status::unimplemented("missing_blob_ids"))
    }

    async fn event_block_heights(
        &self,
        _request: Request<api::EventBlockHeightsRequest>,
    ) -> Result<Response<api::EventBlockHeightsResponse>, Status> {
        Err(Status::unimplemented("event_block_heights"))
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = args.tokio_threads {
        runtime.worker_threads(threads);
    }
    runtime.enable_all().build()?.block_on(run(args))
}

async fn run(args: Args) -> Result<()> {
    let chains = Arc::new(Chains::new());
    let mut servers = Vec::new();
    let mut vote_signature = None;
    let mut lags = Vec::new();
    for (index, path) in args.server_configs.iter().enumerate() {
        let config: ValidatorServerConfig = serde_json::from_reader(
            std::fs::File::open(path)
                .with_context(|| format!("failed to open {}", path.display()))?,
        )
        .with_context(|| format!("failed to parse {}", path.display()))?;
        let secret = Arc::new(config.validator_secret);
        // Any well-formed signature will do: the lite client does not verify votes.
        let vote_signature = *vote_signature.get_or_insert_with(|| {
            ValidatorSignature::new(
                &chain_info(ChainId(CryptoHash::from([0u8; 32])), &ChainState::default()),
                &secret,
            )
        });
        let address: SocketAddr =
            format!("{}:{}", args.listen, config.validator.network.port).parse()?;
        let lag = (index < args.lagging).then(|| {
            Arc::new(Lag::new(
                index as u64,
                args.lag_miss_rate,
                Duration::from_secs(args.lag_hold_seconds),
            ))
        });
        lags.extend(lag.clone());
        let service = ValidatorNodeServer::new(MockValidator {
            secret,
            vote_signature,
            chains: chains.clone(),
            lag,
        })
        .max_decoding_message_size(GRPC_MAX_MESSAGE_SIZE)
        .max_encoding_message_size(GRPC_MAX_MESSAGE_SIZE);
        tracing::info!(%address, "serving a mock validator");
        servers.push(Server::builder().add_service(service).serve(address));
    }
    eprintln!(
        "serving {} mock validators, {} lagging (miss rate {})",
        servers.len(),
        lags.len(),
        args.lag_miss_rate
    );
    if !lags.is_empty() && args.report_interval > 0 {
        let interval = Duration::from_secs(args.report_interval);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let total = |counter: fn(&Lag) -> &AtomicU64| -> u64 {
                    lags.iter()
                        .map(|lag| counter(lag).load(Ordering::Relaxed))
                        .sum()
                };
                eprintln!(
                    "lagging validators (cumulative): missed {} certificates, rejected {} proposals as behind, received {} re-sent certificates",
                    total(|lag| &lag.missed),
                    total(|lag| &lag.behind),
                    total(|lag| &lag.resent),
                );
            }
        });
    }
    try_join_all(servers).await?;
    Ok(())
}
