// Copyright (c) Zefchain Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The validator manager: monitors per-worker load and adapts the
//! chain-to-worker assignment (and, optionally, the set of running workers) to
//! the current demand.
//!
//! The policy is deliberately standard: threshold-based greedy rebalancing
//! with hysteresis. Every polling round the manager collects per-chain request
//! counters from all workers and then:
//!
//! 1. *Scales up* when some worker is above the high watermark and no active
//!    worker has spare capacity: it starts the worker for the next inactive
//!    elastic shard slot (see `base_shards` in the network configuration).
//! 2. *Rebalances* by greedily migrating the hottest chains from overloaded
//!    workers to the least-loaded worker, but only when doing so strictly
//!    reduces the imbalance — this rules out ping-ponging a chain between two
//!    workers.
//! 3. *Scales down* elastic workers that it started itself once they have been
//!    below the low watermark for several consecutive rounds and the remaining
//!    workers have capacity to absorb their load: their chains are migrated
//!    back to the chains' default shards and the process is stopped.
//!
//! A cooldown after every scale event prevents thrashing. Migrations use the
//! drain-based handover protocol (see `linera_rpc::routing`), so rebalancing a
//! chain does not interrupt other chains.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context as _;
use linera_base::identifiers::ChainId;
use linera_rpc::{
    config::{NetworkProtocol, ShardId, ValidatorInternalNetworkConfig},
    grpc::{
        api::{
            self, notifier_service_client::NotifierServiceClient,
            validator_worker_client::ValidatorWorkerClient,
        },
        GRPC_MAX_MESSAGE_SIZE,
    },
};
use tokio::process::{Child, Command};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use tracing::{error, info, warn};

/// A worker whose load stays below `HIGH * SPARE_FRACTION` is considered to
/// have spare capacity, so no new worker needs to be started.
const SPARE_FRACTION: f64 = 0.5;
/// In utilization mode, a worker above this utilization is saturated: its measured load no
/// longer shows the demand behind it, so scale-up grows the pool by at least
/// `SATURATED_GROWTH` instead of trusting the proportional estimate alone.
const SATURATED_UTILIZATION: f64 = 0.9;
const SATURATED_GROWTH: f64 = 0.25;
/// In utilization mode, rebalancing starts only once a worker is this far above the target
/// (and moves chains only onto workers this far below it). The pool is sized so workers sit at
/// the target, and measured utilization fluctuates around it: without this deadband every
/// crossing moved a chain -- about 20,000 migrations per validator in a 400 s run, which stall
/// chains when the committee needs every live validator for a quorum.
const REBALANCE_MARGIN: f64 = 0.15;
/// When draining a worker, the busiest remaining worker must stay below
/// `HIGH * ABSORB_FRACTION` after absorbing the drained load.
const ABSORB_FRACTION: f64 = 0.8;
/// How long shutdown waits for in-flight migrations before draining workers.
const SHUTDOWN_MIGRATION_WAIT: Duration = Duration::from_secs(30);
/// How long to wait for a freshly spawned worker to answer its first RPC.
const SPAWN_READY_TIMEOUT: Duration = Duration::from_secs(30);
/// Per-request timeout when collecting load reports.
const REPORT_TIMEOUT: Duration = Duration::from_secs(2);

/// Configuration of the validator manager.
#[derive(Clone, Debug)]
pub struct ManagerConfig {
    /// How often load is collected and the policy is evaluated.
    pub interval: Duration,
    /// Per-worker request rate (requests/sec) above which a worker is
    /// considered overloaded.
    pub high_watermark: f64,
    /// Per-worker request rate below which an elastic worker is considered
    /// idle and eligible for scale-down.
    pub low_watermark: f64,
    /// Maximum number of chain migrations executed per round.
    pub max_migrations_per_round: usize,
    /// Maximum number of elastic workers drained per round. Unlike scale-up
    /// (bounded by `max_migrations_per_round`), every worker that has been
    /// idle for `scale_down_rounds` typically becomes eligible in the same
    /// round (they went idle together, e.g. when offered load drops sharply);
    /// without this cap, draining N workers at once migrates all of their
    /// resident chains back to the remaining workers within a single round,
    /// which can be a large, concentrated burst of migrations.
    pub max_drains_per_round: usize,
    /// Number of consecutive idle rounds before an elastic worker is drained.
    pub scale_down_rounds: usize,
    /// Number of rounds without scale actions after a scale event.
    pub cooldown_rounds: usize,
    /// Command template used to start the worker for an elastic shard slot;
    /// every occurrence of `{shard}` is replaced by the shard number. When
    /// absent, the manager only rebalances across already-running workers.
    pub spawn_command: Option<Vec<String>>,
    /// Target CPU utilization per worker (0..1). When set, the manager tracks utilization
    /// instead of request rates: each worker's chain rates are rescaled so that they sum to the
    /// worker's measured utilization (in thousandths), the watermarks become
    /// `1000 * target_utilization` (high) and a quarter of that (low), and scale-up is
    /// proportional -- the number of workers needed for the total load, all started at once
    /// (up to `max_spawns_per_round`) -- instead of one worker per round after a cooldown.
    pub target_utilization: Option<f64>,
    /// Maximum number of elastic workers started in one round (utilization mode only).
    pub max_spawns_per_round: usize,
    /// How many chain migrations run at the same time. A migration off a saturated worker
    /// mostly waits for the chain's queued work, so throughput is about this number divided by
    /// that worker's queueing delay.
    pub migration_concurrency: usize,
}

/// The load observed on one worker during the last round.
#[derive(Clone, Debug, Default)]
pub struct WorkerLoad {
    /// Requests per second, per chain served by this worker (in utilization mode, rescaled to
    /// thousandths of the worker's utilization).
    pub chain_rates: BTreeMap<ChainId, f64>,
    /// The worker process's cumulative CPU time in microseconds, if it reported one.
    pub cpu_micros: Option<u64>,
    /// How many cores the worker may run on.
    pub cores: u32,
}

impl WorkerLoad {
    /// Returns the total request rate of the worker.
    pub fn total(&self) -> f64 {
        self.chain_rates.values().sum()
    }
}

/// Moves a chain's tracked load estimate from one worker to another, so `loads` reflects a
/// migration immediately rather than waiting for next round's real poll to catch up. A chain
/// missing from `from` (e.g. it wasn't in the last load report, being new or idle) is recorded
/// at rate 0 on `to` rather than skipped, so it still counts as one more chain there for
/// least-loaded target selection even before it has a measured rate of its own.
fn move_chain_load(loads: &mut BTreeMap<ShardId, WorkerLoad>, chain_id: ChainId, from: ShardId, to: ShardId) {
    let rate = loads
        .get_mut(&from)
        .and_then(|load| load.chain_rates.remove(&chain_id))
        .unwrap_or(0.0);
    loads.entry(to).or_default().chain_rates.insert(chain_id, rate);
}

/// One planned management action.
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    /// Migrate a chain between two active workers.
    Migrate {
        /// The chain to migrate.
        chain_id: ChainId,
        /// The worker currently owning the chain.
        from: ShardId,
        /// The worker that should take the chain over.
        to: ShardId,
    },
    /// Start the worker for an inactive elastic shard slot.
    SpawnWorker {
        /// The elastic shard slot to activate.
        shard: ShardId,
    },
    /// Migrate all chains off an idle elastic worker, then stop it.
    DrainWorker {
        /// The elastic worker to drain and stop.
        shard: ShardId,
    },
}

/// Plans the scale-down part of `plan` (see the comments inside), removing the drained workers
/// from `rates` so that later planning no longer counts them.
fn plan_drains(
    rates: &mut BTreeMap<ShardId, f64>,
    killable: &BTreeSet<ShardId>,
    quiet_rounds: &HashMap<ShardId, usize>,
    migration_targets: &BTreeSet<ShardId>,
    config: &ManagerConfig,
    actions: &mut Vec<Action>,
) {
    // Scale down elastic workers that have been idle long enough,
    // capped at max_drains_per_round -- see its doc comment for why this cap
    // exists (draining is not naturally self-limiting the way scale-up is).
    // In utilization mode, proportional: the pool's surplus over what the load needs at the
    // target, least-loaded workers first, once the pool has been too large for
    // `scale_down_rounds` (the caller then sets every elastic worker's quiet count to that).
    // Otherwise, every worker that is itself below the low watermark.
    let mut drains_planned = 0;
    let mut surplus = match config.target_utilization {
        Some(target) => rates
            .len()
            .saturating_sub(desired_workers(rates.values(), target)),
        None => usize::MAX,
    };
    let mut candidates: Vec<ShardId> = killable.iter().copied().collect();
    candidates.sort_by(|a, b| {
        let rate = |shard| rates.get(shard).copied().unwrap_or(0.0);
        rate(a).total_cmp(&rate(b))
    });
    for shard in &candidates {
        if drains_planned >= config.max_drains_per_round || surplus == 0 {
            break;
        }
        if migration_targets.contains(shard) {
            continue;
        }
        let Some(&rate) = rates.get(shard) else {
            continue;
        };
        if config.target_utilization.is_none() && rate > config.low_watermark {
            continue;
        }
        if quiet_rounds.get(shard).copied().unwrap_or(0) < config.scale_down_rounds {
            continue;
        }
        // The busiest remaining worker must have room to absorb the drained
        // load even in the worst case (all of it landing on one worker).
        let max_other = rates
            .iter()
            .filter(|(other, _)| *other != shard)
            .map(|(_, rate)| *rate)
            .fold(f64::NEG_INFINITY, f64::max);
        if max_other + rate > config.high_watermark * ABSORB_FRACTION {
            continue;
        }
        actions.push(Action::DrainWorker { shard: *shard });
        rates.remove(shard);
        drains_planned += 1;
        surplus -= 1;
    }

}

/// Utilization mode: how many workers the given load (in thousandths of a worker)
/// needs at the target utilization.
fn desired_workers<'a>(rates: impl Iterator<Item = &'a f64>, target: f64) -> usize {
    let total = rates.sum::<f64>() / 1000.0;
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "small, non-negative")]
    let desired = (total / target).ceil() as usize;
    desired.max(1)
}

/// Plans management actions from the current per-worker load.
///
/// `loads` contains the workers that answered the last load poll. Slots in
/// `inactive_elastic` may be activated by a `SpawnWorker` action; workers in
/// `killable` may be shut down by a `DrainWorker` action once they have been
/// idle for `config.scale_down_rounds` rounds (per `quiet_rounds`). The caller
/// enforces cooldowns by passing empty `inactive_elastic`/`killable` sets.
pub fn plan(
    loads: &BTreeMap<ShardId, WorkerLoad>,
    inactive_elastic: &[ShardId],
    killable: &BTreeSet<ShardId>,
    quiet_rounds: &HashMap<ShardId, usize>,
    config: &ManagerConfig,
) -> Vec<Action> {
    let mut actions = Vec::new();
    // Simulated per-worker rates, updated as migrations are planned.
    let mut rates: BTreeMap<ShardId, f64> = loads
        .iter()
        .map(|(shard, load)| (*shard, load.total()))
        .collect();
    // Chains already planned for migration this round; a chain moves at most
    // once per round.
    let mut moved_chains = BTreeSet::new();
    // Workers receiving migrations this round must not be drained this round.
    let mut migration_targets = BTreeSet::new();

    // Step 1: scale up.
    if let Some(target) = config.target_utilization {
        // Proportional: as many workers as the total load needs at the target utilization
        // (rates are in thousandths of a worker), or, if some worker is saturated and so hides
        // the real demand, at least SATURATED_GROWTH more than now.
        let active = rates.len();
        let mut desired = desired_workers(rates.values(), target);
        // Growth on saturation only while no worker has spare capacity: a half-empty worker
        // (typically one still being filled by migrations) is capacity already on its way.
        let has_spare = rates
            .values()
            .any(|rate| *rate < config.high_watermark * SPARE_FRACTION);
        if !has_spare && rates.values().any(|rate| *rate > SATURATED_UTILIZATION * 1000.0) {
            #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "small, non-negative")]
            let grown = (active as f64 * (1.0 + SATURATED_GROWTH)).ceil() as usize;
            desired = desired.max(grown);
        }
        let to_spawn = desired
            .saturating_sub(active)
            .min(config.max_spawns_per_round);
        for shard in inactive_elastic.iter().take(to_spawn) {
            actions.push(Action::SpawnWorker { shard: *shard });
            rates.insert(*shard, 0.0);
        }
    } else {
        // One worker at a time, when someone is overloaded and nobody has spare capacity.
        let overloaded = rates.values().any(|rate| *rate > config.high_watermark);
        let has_spare = rates
            .values()
            .any(|rate| *rate < config.high_watermark * SPARE_FRACTION);
        if overloaded && !has_spare {
            if let Some(shard) = inactive_elastic.first() {
                actions.push(Action::SpawnWorker { shard: *shard });
                // Plan migrations onto the new worker right away.
                rates.insert(*shard, 0.0);
            }
        }
    }

    // In utilization mode the surplus workers are chosen before rebalancing, so that no chain
    // is moved onto a worker that is about to be drained.
    if config.target_utilization.is_some() {
        plan_drains(&mut rates, killable, quiet_rounds, &migration_targets, config, &mut actions);
    }

    // Step 2: greedy rebalancing, hottest chain first. In utilization mode with a deadband:
    // start only above `high * (1 + REBALANCE_MARGIN)`, then move chains until the source is
    // back at `high`, and only onto workers below `high * (1 - REBALANCE_MARGIN)`.
    let margin = if config.target_utilization.is_some() { REBALANCE_MARGIN } else { 0.0 };
    for round_move in 0..config.max_migrations_per_round {
        if rates.len() < 2 {
            break;
        }
        let (&source, &source_rate) = rates
            .iter()
            .max_by(|a, b| a.1.total_cmp(b.1))
            .expect("rates is non-empty");
        let trigger = if round_move == 0 { 1.0 + margin } else { 1.0 };
        if source_rate <= config.high_watermark * trigger {
            break;
        }
        let (&target, &target_rate) = rates
            .iter()
            .filter(|(shard, _)| **shard != source)
            .min_by(|a, b| a.1.total_cmp(b.1))
            .expect("rates has at least two entries");
        if target_rate >= config.high_watermark * (1.0 - margin) {
            break;
        }
        // Pick the hottest chain whose move strictly reduces the imbalance.
        // (This also rejects moves that would just swap the roles of the two
        // workers, preventing ping-pong migrations.)
        let candidate = loads.get(&source).and_then(|load| {
            load.chain_rates
                .iter()
                .filter(|(chain_id, rate)| {
                    !moved_chains.contains(*chain_id)
                        && **rate > 0.0
                        && target_rate + **rate < source_rate - **rate
                })
                .max_by(|a, b| a.1.total_cmp(b.1))
        });
        let Some((&chain_id, &chain_rate)) = candidate else {
            break;
        };
        actions.push(Action::Migrate {
            chain_id,
            from: source,
            to: target,
        });
        moved_chains.insert(chain_id);
        migration_targets.insert(target);
        *rates.get_mut(&source).expect("source is present") -= chain_rate;
        *rates.get_mut(&target).expect("target is present") += chain_rate;
    }

    if config.target_utilization.is_none() {
        plan_drains(&mut rates, killable, quiet_rounds, &migration_targets, config, &mut actions);
    }

    actions
}

/// Orchestrates the runtime migration of a chain between two shards (workers)
/// of the same validator.
///
/// The protocol is: (1) the source worker drains in-flight work for the chain
/// and releases ownership, (2) the target worker takes ownership and persists
/// the new assignment to the validator's shared storage, (3) the remaining
/// workers and the proxies are notified of the routing change. Workers forward
/// misrouted requests to the current owner, so a failed notification degrades
/// performance for the affected chain but not correctness. Migrations are
/// expected to be issued one at a time.
pub async fn migrate_chain(
    network: &ValidatorInternalNetworkConfig,
    chain_id: ChainId,
    to_shard: usize,
    from_shard: Option<usize>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        matches!(network.protocol, NetworkProtocol::Grpc(_)),
        "chain migration requires the gRPC internal protocol"
    );
    anyhow::ensure!(
        to_shard < network.shards.len(),
        "shard {to_shard} does not exist; validator has {} shards",
        network.shards.len()
    );

    // Resolve the source shard from the target worker's routing table if it was
    // not provided explicitly.
    let from_shard = match from_shard {
        Some(shard) => shard,
        None => {
            let mut client = worker_client(network, to_shard).await?;
            let assignment = client
                .get_shard_assignment(api::ChainId::from(chain_id))
                .await
                .context("failed to query current shard assignment")?
                .into_inner();
            usize::try_from(assignment.shard_id)
                .context("target worker reported an invalid shard assignment")?
        }
    };
    anyhow::ensure!(
        from_shard != to_shard,
        "chain {chain_id} is already assigned to shard {to_shard}"
    );
    anyhow::ensure!(
        from_shard < network.shards.len(),
        "shard {from_shard} does not exist; validator has {} shards",
        network.shards.len()
    );
    info!("Migrating chain {chain_id} from shard {from_shard} to shard {to_shard}");

    let update = api::ShardAssignmentUpdate {
        chain_id: Some(chain_id.into()),
        shard_id: to_shard as u64,
    };

    // Step 0: the target starts accepting the chain's requests but holds them until the
    // handover completes, so requests the source forwards while it releases the chain wait
    // instead of failing. If the release fails, the target restores the source as the owner
    // on its own after a timeout.
    let mut target = worker_client(network, to_shard).await?;
    target
        .prepare_acquire_chain(update.clone())
        .await
        .context("target worker failed to prepare acquiring the chain")?;

    // Step 1: the source worker drains and releases the chain.
    let mut source = worker_client(network, from_shard).await?;
    source
        .release_chain(update.clone())
        .await
        .context("source worker failed to release the chain")?;
    info!("Shard {from_shard} released chain {chain_id}");

    // Step 2: the target worker completes the handover and persists the assignment.
    target
        .acquire_chain(update.clone())
        .await
        .context("target worker failed to acquire the chain")?;
    info!("Shard {to_shard} acquired chain {chain_id}");

    // Step 3: notify the remaining workers, for cross-chain request routing.
    for shard in 0..network.shards.len() {
        if shard == from_shard || shard == to_shard {
            continue;
        }
        let result = async {
            let mut client = worker_client(network, shard).await?;
            client.update_shard_assignment(update.clone()).await?;
            anyhow::Ok(())
        }
        .await;
        if let Err(error) = result {
            warn!(
                "Failed to notify shard {shard} of the new assignment: {error}. \
                 Its requests for chain {chain_id} will be forwarded by shard {from_shard}."
            );
        }
    }

    // Step 4: notify the proxies, for client request routing.
    for (id, proxy) in network.proxies.iter().enumerate() {
        let address = proxy.internal_address(&network.protocol);
        let result = async {
            let mut client = NotifierServiceClient::connect(address.clone())
                .await
                .with_context(|| format!("failed to connect to proxy {id} at {address}"))?;
            client.update_shard_assignment(update.clone()).await?;
            anyhow::Ok(())
        }
        .await;
        if let Err(error) = result {
            error!(
                "Failed to notify proxy {id} of the new assignment: {error}. \
                 Its requests for chain {chain_id} will be forwarded by shard {from_shard}."
            );
        }
    }

    info!("Chain {chain_id} migrated to shard {to_shard}");
    Ok(())
}

async fn worker_client(
    network: &ValidatorInternalNetworkConfig,
    shard: ShardId,
) -> anyhow::Result<ValidatorWorkerClient<Channel>> {
    let address = network.shard(shard).http_address();
    let client = ValidatorWorkerClient::connect(address.clone())
        .await
        .with_context(|| format!("failed to connect to worker for shard {shard} at {address}"))?;
    Ok(client
        .max_encoding_message_size(GRPC_MAX_MESSAGE_SIZE)
        .max_decoding_message_size(GRPC_MAX_MESSAGE_SIZE))
}

/// The long-running validator manager.
pub struct Manager {
    network: ValidatorInternalNetworkConfig,
    config: ManagerConfig,
    /// Migrations started by earlier rounds and still running, chain -> (from, to). Migrations
    /// run in the background: off a saturated worker one waits for the chain's queued work,
    /// tens of seconds under load, and a round that waited for its migrations stalled every
    /// scaling decision for that long.
    in_flight: Arc<Mutex<HashMap<ChainId, (ShardId, ShardId)>>>,
    migration_permits: Arc<tokio::sync::Semaphore>,
    /// Each worker's CPU time and the time it was read, from the previous round.
    previous_cpu: HashMap<ShardId, (u64, std::time::Instant)>,
    /// Utilization mode: consecutive rounds in which the pool was larger than the load needs.
    oversized_rounds: usize,
    /// Elastic workers being drained in the background: their chains are migrating away and
    /// the process is stopped once that is done. Until then they are neither planned on nor
    /// treated as free slots.
    draining: Arc<Mutex<BTreeSet<ShardId>>>,
    /// Drained workers whose migrations have finished, waiting for the manager to stop their
    /// process (the process handle stays in `children`, so shutdown still stops it if the
    /// drain has not finished by then).
    drained: Arc<Mutex<Vec<ShardId>>>,
    /// Elastic worker processes started (and owned) by this manager.
    children: HashMap<ShardId, Child>,
    /// Consecutive rounds each elastic worker has spent below the low
    /// watermark.
    quiet_rounds: HashMap<ShardId, usize>,
    /// Remaining rounds during which no scale actions are taken.
    cooldown: usize,
}

impl Manager {
    /// Creates a new manager for the given validator network.
    pub fn new(
        network: ValidatorInternalNetworkConfig,
        config: ManagerConfig,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            matches!(network.protocol, NetworkProtocol::Grpc(_)),
            "the validator manager requires the gRPC internal protocol"
        );
        anyhow::ensure!(
            config.high_watermark > 0.0 && config.low_watermark < config.high_watermark,
            "watermarks must satisfy 0 < low < high"
        );
        if config.spawn_command.is_some() {
            anyhow::ensure!(
                network.num_base_shards() < network.shards.len(),
                "the configuration has no elastic shard slots (base_shards must be smaller \
                 than the number of shards to allow spawning workers)"
            );
        }
        let migration_permits = Arc::new(tokio::sync::Semaphore::new(
            config.migration_concurrency.max(1),
        ));
        Ok(Self {
            network,
            config,
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            migration_permits,
            previous_cpu: HashMap::new(),
            oversized_rounds: 0,
            draining: Arc::new(Mutex::new(BTreeSet::new())),
            drained: Arc::new(Mutex::new(Vec::new())),
            children: HashMap::new(),
            quiet_rounds: HashMap::new(),
            cooldown: 0,
        })
    }

    /// Runs the manager until the shutdown token is cancelled. On shutdown,
    /// all elastic workers started by this manager are drained and stopped.
    pub async fn run(mut self, shutdown: CancellationToken) -> anyhow::Result<()> {
        info!(
            base_shards = self.network.num_base_shards(),
            total_shards = self.network.shards.len(),
            interval = ?self.config.interval,
            high_watermark = self.config.high_watermark,
            low_watermark = self.config.low_watermark,
            spawning = self.config.spawn_command.is_some(),
            "starting validator manager"
        );
        let mut interval = tokio::time::interval(self.config.interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The first tick fires immediately; skip it so that the first load
        // report covers a full interval.
        interval.tick().await;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = self.round().await {
                        warn!(%error, "management round failed");
                    }
                }
            }
        }
        self.shutdown_drain().await;
        Ok(())
    }

    /// The configuration the policy runs with: in utilization mode, the watermarks are in
    /// thousandths of a worker's utilization, derived from the target.
    fn effective_config(&self) -> ManagerConfig {
        let mut config = self.config.clone();
        if let Some(target) = config.target_utilization {
            config.high_watermark = target * 1000.0;
            config.low_watermark = config.high_watermark / 4.0;
        }
        config
    }

    /// Executes one management round: collect load, plan, act.
    async fn round(&mut self) -> anyhow::Result<()> {
        self.reap_children();
        self.stop_drained_workers().await;
        let mut loads = self.collect_loads().await;
        // Per-worker request rates and chain counts, the inputs to every scaling decision.
        info!(
            loads = ?loads
                .iter()
                .map(|(shard, load)| (*shard, load.total().round(), load.chain_rates.len()))
                .collect::<Vec<_>>(),
            "worker loads"
        );
        if loads.is_empty() {
            warn!("no worker answered the load poll; skipping round");
            return Ok(());
        }
        let draining = self.draining.lock().expect("draining lock").clone();
        loads.retain(|shard, _| !draining.contains(shard));
        // Utilization mode: rescale each worker's chain rates to thousandths of its measured
        // utilization (CPU time used since the previous round / elapsed time / cores), so the
        // watermarks and the rebalancing below work in utilization. A worker without a previous
        // sample (just started) counts as idle for this round.
        let config = self.effective_config();
        if self.config.target_utilization.is_some() {
            let now = std::time::Instant::now();
            let mut utilization = Vec::new();
            for (shard, load) in loads.iter_mut() {
                let util = match (load.cpu_micros, self.previous_cpu.get(shard)) {
                    (Some(cpu), Some(&(previous, at))) if cpu >= previous => {
                        let elapsed = now.saturating_duration_since(at).as_secs_f64();
                        #[expect(clippy::cast_precision_loss, reason = "CPU micros are far below 2^52")]
                        let used = (cpu - previous) as f64 / 1e6;
                        (elapsed > 0.0).then(|| (used / elapsed / f64::from(load.cores)).min(1.0))
                    }
                    _ => None,
                };
                if let Some(cpu) = load.cpu_micros {
                    self.previous_cpu.insert(*shard, (cpu, now));
                }
                let total = load.total();
                let scale = match util {
                    Some(util) if total > 0.0 => util * 1000.0 / total,
                    _ => 0.0,
                };
                load.chain_rates.values_mut().for_each(|rate| *rate *= scale);
                utilization.push((*shard, util.map(|u| (u * 100.0).round())));
            }
            self.previous_cpu.retain(|shard, _| loads.contains_key(shard));
            info!(?utilization, "worker utilization (%)");
        }
        // Plan on the load as it will be once running migrations land: a worker being filled
        // must not count as spare capacity (that would block scale-up while a migration off a
        // saturated worker waits for its queue), nor its sources as still holding those chains.
        let busy = self.in_flight.lock().expect("in_flight lock").clone();
        for (chain_id, (from, to)) in &busy {
            if loads
                .get(from)
                .is_some_and(|load| load.chain_rates.contains_key(chain_id))
            {
                move_chain_load(&mut loads, *chain_id, *from, *to);
            }
        }

        // Track idle rounds for elastic workers. In utilization mode, the pool as a whole: how
        // many consecutive rounds it has been larger than the load needs.
        let num_base = self.network.num_base_shards();
        if let Some(target) = config.target_utilization {
            let desired = desired_workers(loads.values().flat_map(|load| load.chain_rates.values()), target);
            self.oversized_rounds = if loads.len() > desired { self.oversized_rounds + 1 } else { 0 };
            for shard in loads.keys().filter(|shard| **shard >= num_base) {
                self.quiet_rounds.insert(*shard, self.oversized_rounds);
            }
        } else {
            for (shard, load) in &loads {
                if *shard >= num_base {
                    if load.total() <= config.low_watermark {
                        *self.quiet_rounds.entry(*shard).or_insert(0) += 1;
                    } else {
                        self.quiet_rounds.insert(*shard, 0);
                    }
                }
            }
        }

        // During a cooldown only rebalancing is allowed, no scale actions -- except scale-up in
        // utilization mode, which is proportional and must not wait out a load spike.
        let (inactive_elastic, killable) = if self.cooldown > 0 {
            self.cooldown -= 1;
            let inactive_elastic: Vec<ShardId> =
                if self.config.target_utilization.is_some() && self.config.spawn_command.is_some() {
                    (num_base..self.network.shards.len())
                        .filter(|shard| !loads.contains_key(shard) && !draining.contains(shard))
                        .collect()
                } else {
                    Vec::new()
                };
            (inactive_elastic, BTreeSet::new())
        } else {
            let inactive_elastic: Vec<ShardId> = if self.config.spawn_command.is_some() {
                (num_base..self.network.shards.len())
                    .filter(|shard| !loads.contains_key(shard) && !draining.contains(shard))
                    .collect()
            } else {
                Vec::new()
            };
            let killable: BTreeSet<ShardId> = self
                .children
                .keys()
                .filter(|shard| loads.contains_key(shard))
                .copied()
                .collect();
            (inactive_elastic, killable)
        };

        let actions = plan(
            &loads,
            &inactive_elastic,
            &killable,
            &self.quiet_rounds,
            &config,
        );
        // Workers this round is about to drain are never valid targets for another action in
        // the same round -- in particular for the chains *other* drains in this round send
        // back home (see drain_worker's doc comment).
        let draining_this_round: BTreeSet<ShardId> = actions
            .iter()
            .filter_map(|action| match action {
                Action::DrainWorker { shard } => Some(*shard),
                _ => None,
            })
            .collect();
        let mut loads = loads;
        // Spawns first, so migrations planned onto a new worker find it running; then the
        // migrations, started in the background (see `in_flight`) so this round ends on time;
        // then drains. A chain still migrating is not moved again, and a worker that a running
        // migration is moving a chain onto is not drained.
        // A worker receiving a running migration must not be drained (the chain could land on
        // it after it stopped); one only sending chains away can be.
        let busy_workers: BTreeSet<ShardId> = busy.values().map(|(_, to)| *to).collect();
        let (migrations, others): (Vec<_>, Vec<_>) = actions
            .into_iter()
            .partition(|action| matches!(action, Action::Migrate { .. }));
        let (spawns, drains): (Vec<_>, Vec<_>) = others
            .into_iter()
            .partition(|action| matches!(action, Action::SpawnWorker { .. }));
        for action in spawns {
            if let Err(error) = self
                .execute(action.clone(), &mut loads, &draining_this_round)
                .await
            {
                warn!(?action, %error, "management action failed");
            }
        }
        let mut started_workers = BTreeSet::new();
        for action in migrations {
            let Action::Migrate { chain_id, from, to } = action else {
                continue;
            };
            if busy.contains_key(&chain_id) {
                continue;
            }
            started_workers.insert(to);
            self.in_flight
                .lock()
                .expect("in_flight lock")
                .insert(chain_id, (from, to));
            let network = self.network.clone();
            let in_flight = self.in_flight.clone();
            let permits = self.migration_permits.clone();
            tokio::spawn(async move {
                let _permit = permits.acquire_owned().await;
                info!(%chain_id, from, to, "rebalancing chain");
                if let Err(error) = migrate_chain(&network, chain_id, to, Some(from)).await {
                    warn!(%chain_id, from, to, %error, "management action failed");
                }
                in_flight.lock().expect("in_flight lock").remove(&chain_id);
            });
        }
        for action in drains {
            if let Action::DrainWorker { shard } = action {
                if busy_workers.contains(&shard) || started_workers.contains(&shard) {
                    continue;
                }
            }
            if let Err(error) = self
                .execute(action.clone(), &mut loads, &draining_this_round)
                .await
            {
                warn!(?action, %error, "management action failed");
            }
        }
        Ok(())
    }

    /// Collects load reports from all configured shards. Shards that do not
    /// answer within the timeout are treated as inactive.
    async fn collect_loads(&self) -> BTreeMap<ShardId, WorkerLoad> {
        let interval_secs = self.config.interval.as_secs_f64();
        let reports = futures::future::join_all((0..self.network.shards.len()).map(|shard| {
            let network = &self.network;
            async move {
                let report = tokio::time::timeout(REPORT_TIMEOUT, async {
                    let mut client = worker_client(network, shard).await?;
                    anyhow::Ok(client.get_load_report(()).await?.into_inner())
                })
                .await;
                (shard, report)
            }
        }))
        .await;

        let mut loads = BTreeMap::new();
        for (shard, report) in reports {
            match report {
                Ok(Ok(report)) => {
                    let mut chain_rates = BTreeMap::new();
                    for load in report.loads {
                        let Some(chain_id) = load.chain_id else {
                            continue;
                        };
                        let Ok(chain_id) = ChainId::try_from(chain_id) else {
                            continue;
                        };
                        #[expect(
                            clippy::cast_precision_loss,
                            reason = "request counts are far below 2^52"
                        )]
                        chain_rates.insert(chain_id, load.requests as f64 / interval_secs);
                    }
                    loads.insert(
                        shard,
                        WorkerLoad {
                            chain_rates,
                            cpu_micros: (report.cpu_micros > 0).then_some(report.cpu_micros),
                            cores: report.cores.max(1),
                        },
                    );
                }
                Ok(Err(_)) | Err(_) => {
                    // Not running (an inactive elastic slot) or unreachable.
                }
            }
        }
        loads
    }

    /// Executes a single planned action. `loads` is updated in place as chains move, so that
    /// later actions in the same round (in particular a later drain's target choice) see the
    /// effect of earlier ones rather than the round's original snapshot.
    async fn execute(
        &mut self,
        action: Action,
        loads: &mut BTreeMap<ShardId, WorkerLoad>,
        draining_this_round: &BTreeSet<ShardId>,
    ) -> anyhow::Result<()> {
        match action {
            Action::Migrate { chain_id, from, to } => {
                info!(%chain_id, from, to, "rebalancing chain");
                migrate_chain(&self.network, chain_id, to, Some(from)).await?;
                move_chain_load(loads, chain_id, from, to);
                Ok(())
            }
            Action::SpawnWorker { shard } => {
                self.spawn_worker(shard)?;
                self.wait_until_ready(shard).await?;
                info!(shard, "elastic worker is ready");
                self.quiet_rounds.insert(shard, 0);
                self.cooldown = self.config.cooldown_rounds;
                Ok(())
            }
            Action::DrainWorker { shard } => {
                self.start_drain(shard, loads, draining_this_round).await?;
                self.cooldown = self.config.cooldown_rounds;
                Ok(())
            }
        }
    }

    /// Starts the worker process for an elastic shard slot.
    fn spawn_worker(&mut self, shard: ShardId) -> anyhow::Result<()> {
        let template = self
            .config
            .spawn_command
            .as_ref()
            .context("no spawn command configured")?;
        let args: Vec<String> = template
            .iter()
            .map(|token| token.replace("{shard}", &shard.to_string()))
            .collect();
        anyhow::ensure!(!args.is_empty(), "empty spawn command");
        info!(shard, command = ?args, "starting elastic worker");
        let mut command = Command::new(&args[0]);
        command.args(&args[1..]);
        // If the manager dies unexpectedly, its workers die with it; a
        // restarted manager will spawn them again on demand. Chains assigned
        // to a dead worker are unreachable until then, so run the manager
        // under supervision in production settings.
        command.kill_on_drop(true);
        let child = command
            .spawn()
            .with_context(|| format!("failed to start worker for shard {shard}"))?;
        self.children.insert(shard, child);
        Ok(())
    }

    /// Waits until a freshly spawned worker answers its first load report.
    async fn wait_until_ready(&self, shard: ShardId) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + SPAWN_READY_TIMEOUT;
        loop {
            let ready = tokio::time::timeout(REPORT_TIMEOUT, async {
                let mut client = worker_client(&self.network, shard).await?;
                anyhow::Ok(client.get_load_report(()).await?)
            })
            .await;
            if matches!(ready, Ok(Ok(_))) {
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "worker for shard {shard} did not become ready in time"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Starts draining an elastic worker without blocking the round: its chains' targets are
    /// chosen now (as in `drain_worker`), the migrations run concurrently in the background
    /// with the other migrations (see `in_flight`), and the process is stopped once they are
    /// all done. A round that drained synchronously waited for every chain of the worker one
    /// after another -- minutes when the committee is slow -- and made no decision meanwhile.
    async fn start_drain(
        &mut self,
        shard: ShardId,
        loads: &mut BTreeMap<ShardId, WorkerLoad>,
        draining_this_round: &BTreeSet<ShardId>,
    ) -> anyhow::Result<()> {
        info!(shard, "draining elastic worker");
        let mut client = worker_client(&self.network, shard).await?;
        let assignments = client
            .list_shard_assignments(())
            .await
            .context("failed to list the worker's chain assignments")?
            .into_inner();
        let mut moves = Vec::new();
        for entry in assignments.entries {
            if usize::try_from(entry.shard_id) != Ok(shard) {
                continue;
            }
            let Some(chain_id) = entry.chain_id.and_then(|id| ChainId::try_from(id).ok()) else {
                continue;
            };
            let target = self.pick_drain_target(loads, draining_this_round, shard, chain_id);
            move_chain_load(loads, chain_id, shard, target);
            moves.push((chain_id, target));
        }
        {
            let mut in_flight = self.in_flight.lock().expect("in_flight lock");
            for (chain_id, target) in &moves {
                in_flight.insert(*chain_id, (shard, *target));
            }
        }
        self.draining.lock().expect("draining lock").insert(shard);
        self.quiet_rounds.remove(&shard);
        let network = self.network.clone();
        let in_flight = self.in_flight.clone();
        let drained = self.drained.clone();
        let permits = self.migration_permits.clone();
        tokio::spawn(async move {
            futures::future::join_all(moves.into_iter().map(|(chain_id, target)| {
                let network = network.clone();
                let in_flight = in_flight.clone();
                let permits = permits.clone();
                async move {
                    let _permit = permits.acquire_owned().await;
                    if let Err(error) = migrate_chain(&network, chain_id, target, Some(shard)).await {
                        warn!(%chain_id, %error, "failed to migrate chain off drained worker");
                    }
                    in_flight.lock().expect("in_flight lock").remove(&chain_id);
                }
            }))
            .await;
            drained.lock().expect("drained lock").push(shard);
        });
        Ok(())
    }

    /// Stops the processes of workers whose background drain has finished.
    async fn stop_drained_workers(&mut self) {
        let finished = std::mem::take(&mut *self.drained.lock().expect("drained lock"));
        for shard in finished {
            if let Some(mut child) = self.children.remove(&shard) {
                if let Err(error) = child.kill().await {
                    warn!(shard, %error, "failed to stop elastic worker process");
                } else {
                    info!(shard, "elastic worker stopped");
                }
            }
            self.draining.lock().expect("draining lock").remove(&shard);
        }
    }

    /// Migrates all chains off an elastic worker, then stops its process.
    ///
    /// Each chain goes to the currently least-loaded worker still active after this round
    /// (excluding any other worker also being drained this round), not unconditionally back to
    /// its static default shard. Sending every chain home used to mean a batch of drains (e.g.
    /// several elastic workers going idle together, which is the common case: they went idle
    /// together in the first place) dumped all of their chains onto just the `base_shards`
    /// base workers at once -- a real, sudden overload with few base shards, which then had to
    /// be rebalanced right back out onto the *other* elastic workers this same drain pass was
    /// trying to also idle out, repeatedly resetting their own idle counters and delaying the
    /// rest of the drain by minutes (confirmed experimentally: 68 of 71 rebalances during one
    /// such stall came from a single overloaded base shard, landing on the exact elastic
    /// workers waiting to go idle). Spreading the load instead avoids creating that overload in
    /// the first place. `loads` is updated as each chain moves so that a worker chosen for one
    /// chain is correctly seen as busier for the next.
    async fn drain_worker(
        &mut self,
        shard: ShardId,
        loads: &mut BTreeMap<ShardId, WorkerLoad>,
        draining_this_round: &BTreeSet<ShardId>,
    ) -> anyhow::Result<()> {
        info!(shard, "draining elastic worker");
        let mut client = worker_client(&self.network, shard).await?;
        let assignments = client
            .list_shard_assignments(())
            .await
            .context("failed to list the worker's chain assignments")?
            .into_inner();
        for entry in assignments.entries {
            if usize::try_from(entry.shard_id) != Ok(shard) {
                continue;
            }
            let Some(chain_id) = entry.chain_id else {
                continue;
            };
            let Ok(chain_id) = ChainId::try_from(chain_id) else {
                continue;
            };
            let target = self.pick_drain_target(loads, draining_this_round, shard, chain_id);
            if let Err(error) = migrate_chain(&self.network, chain_id, target, Some(shard)).await
            {
                warn!(%chain_id, %error, "failed to migrate chain off drained worker");
                continue;
            }
            move_chain_load(loads, chain_id, shard, target);
        }
        if let Some(mut child) = self.children.remove(&shard) {
            if let Err(error) = child.kill().await {
                warn!(shard, %error, "failed to stop elastic worker process");
            } else {
                info!(shard, "elastic worker stopped");
            }
        }
        self.quiet_rounds.remove(&shard);
        Ok(())
    }

    /// Picks the least-loaded worker eligible to receive a chain being migrated off a draining
    /// worker: every base shard, plus every currently-active elastic worker other than `shard`
    /// itself and any other worker being drained in the same round. Falls back to the chain's
    /// static default shard if (unexpectedly) no other candidate is active.
    fn pick_drain_target(
        &self,
        loads: &BTreeMap<ShardId, WorkerLoad>,
        draining_this_round: &BTreeSet<ShardId>,
        shard: ShardId,
        chain_id: ChainId,
    ) -> ShardId {
        let num_base = self.network.num_base_shards();
        let draining = self.draining.lock().expect("draining lock").clone();
        let candidates = (0..num_base).chain(self.children.keys().copied()).filter(|candidate| {
            *candidate != shard
                && !draining_this_round.contains(candidate)
                && !draining.contains(candidate)
        });
        candidates
            .min_by(|a, b| {
                let rate = |s: &ShardId| loads.get(s).map_or(0.0, WorkerLoad::total);
                rate(a).total_cmp(&rate(b))
            })
            .unwrap_or_else(|| self.network.get_shard_id(chain_id))
    }

    /// Removes children whose processes have already exited.
    fn reap_children(&mut self) {
        self.children.retain(|shard, child| match child.try_wait() {
            Ok(Some(status)) => {
                warn!(shard, %status, "elastic worker exited unexpectedly");
                false
            }
            Ok(None) => true,
            Err(error) => {
                warn!(shard, %error, "failed to poll elastic worker process");
                true
            }
        });
    }

    /// Drains and stops all elastic workers started by this manager.
    async fn shutdown_drain(&mut self) {
        // Let running migrations finish first, so a chain is not mid-move onto a worker that
        // is about to be drained.
        let deadline = tokio::time::Instant::now() + SHUTDOWN_MIGRATION_WAIT;
        while !self.in_flight.lock().expect("in_flight lock").is_empty()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        self.stop_drained_workers().await;
        let shards: Vec<ShardId> = self.children.keys().copied().collect();
        if shards.is_empty() {
            return;
        }
        info!(?shards, "shutting down: draining elastic workers");
        // Every elastic worker is being drained in this same sweep, so none of them are valid
        // targets for each other -- chains all land on the base shards, spread across them via
        // the same running `loads` estimate (starting empty: no live load data needed to know
        // shutdown is spreading chains across base shards, not concentrating them on one).
        let draining_this_round: BTreeSet<ShardId> = shards.iter().copied().collect();
        let mut loads = BTreeMap::new();
        for shard in shards {
            if let Err(error) = self
                .drain_worker(shard, &mut loads, &draining_this_round)
                .await
            {
                warn!(shard, %error, "failed to drain elastic worker during shutdown");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use linera_base::crypto::CryptoHash;

    use super::*;

    fn chain(index: u8) -> ChainId {
        ChainId(CryptoHash::test_hash(format!("chain{index}")))
    }

    fn config() -> ManagerConfig {
        ManagerConfig {
            interval: Duration::from_secs(1),
            high_watermark: 100.0,
            low_watermark: 25.0,
            max_migrations_per_round: 8,
            max_drains_per_round: 8,
            scale_down_rounds: 3,
            cooldown_rounds: 2,
            spawn_command: Some(vec!["true".to_string()]),
            target_utilization: None,
            max_spawns_per_round: 1,
            migration_concurrency: 8,
        }
    }

    fn load(rates: &[(ChainId, f64)]) -> WorkerLoad {
        WorkerLoad {
            chain_rates: rates.iter().copied().collect(),
            ..WorkerLoad::default()
        }
    }

    #[test]
    fn test_no_actions_when_balanced() {
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 50.0)])),
            (1, load(&[(chain(1), 60.0)])),
        ]);
        let actions = plan(&loads, &[2], &BTreeSet::new(), &HashMap::new(), &config());
        assert_eq!(actions, Vec::new());
    }

    #[test]
    fn test_rebalances_hot_chain_to_least_loaded_worker() {
        let loads = BTreeMap::from([
            (
                0,
                load(&[(chain(0), 90.0), (chain(1), 40.0), (chain(2), 10.0)]),
            ),
            (1, load(&[(chain(3), 10.0)])),
        ]);
        let actions = plan(&loads, &[], &BTreeSet::new(), &HashMap::new(), &config());
        // The hottest chain that strictly reduces the imbalance is moved:
        // moving chain 0 (90) would leave 50 vs 100 — allowed (100 < 140-?)...
        // moving it gives source 50, target 100: 10 + 90 = 100 < 140 - 90 = 50
        // is false, so chain 1 (40) is chosen: 10 + 40 = 50 < 140 - 40 = 100.
        assert_eq!(
            actions,
            vec![Action::Migrate {
                chain_id: chain(1),
                from: 0,
                to: 1,
            }]
        );
    }

    #[test]
    fn test_spawns_worker_when_no_spare_capacity() {
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 80.0), (chain(1), 70.0)])),
            (1, load(&[(chain(2), 90.0)])),
        ]);
        let actions = plan(
            &loads,
            &[2, 3],
            &BTreeSet::new(),
            &HashMap::new(),
            &config(),
        );
        assert_eq!(actions[0], Action::SpawnWorker { shard: 2 });
        // And chains are rebalanced onto the new worker in the same round.
        assert!(actions
            .iter()
            .any(|action| matches!(action, Action::Migrate { to: 2, .. })));
    }

    /// Utilization mode: rates are thousandths of a worker, watermarks follow the target.
    fn utilization_config(target: f64, max_spawns: usize) -> ManagerConfig {
        ManagerConfig {
            high_watermark: target * 1000.0,
            low_watermark: target * 250.0,
            target_utilization: Some(target),
            max_spawns_per_round: max_spawns,
            ..config()
        }
    }

    #[test]
    fn test_utilization_spawns_proportionally() {
        // 1.7 workers' worth of load at a 0.5 target needs 4 workers: two more, at once.
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 500.0), (chain(1), 400.0)])),
            (1, load(&[(chain(2), 400.0), (chain(3), 400.0)])),
        ]);
        let actions = plan(
            &loads,
            &[2, 3, 4, 5],
            &BTreeSet::new(),
            &HashMap::new(),
            &utilization_config(0.5, 8),
        );
        let spawned: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                Action::SpawnWorker { shard } => Some(*shard),
                _ => None,
            })
            .collect();
        assert_eq!(spawned, vec![2, 3]);
        assert!(actions
            .iter()
            .any(|action| matches!(action, Action::Migrate { to: 2 | 3, .. })));
    }

    #[test]
    fn test_utilization_saturated_grows_by_a_quarter_capped() {
        // Saturated workers hide the demand: grow by at least a quarter, capped per round.
        let loads: BTreeMap<_, _> = (0..8u8)
            .map(|i| (usize::from(i), load(&[(chain(i), 950.0)])))
            .collect();
        let spawns = |max_spawns| {
            plan(
                &loads,
                &[8, 9, 10, 11, 12, 13],
                &BTreeSet::new(),
                &HashMap::new(),
                &utilization_config(0.95, max_spawns),
            )
            .iter()
            .filter(|action| matches!(action, Action::SpawnWorker { .. }))
            .count()
        };
        // 7.6 workers' worth at 0.95 needs 8 (no more than now), but saturation asks for 10.
        assert_eq!(spawns(8), 2);
        assert_eq!(spawns(1), 1);
    }

    #[test]
    fn test_utilization_no_saturated_growth_while_a_worker_is_being_filled() {
        // Two saturated workers and a new one still nearly empty: 2.0 workers' worth at 0.95
        // needs 3, which already exist, so nothing is started despite the saturation.
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 600.0), (chain(1), 380.0)])),
            (1, load(&[(chain(2), 600.0), (chain(3), 370.0)])),
            (2, load(&[(chain(4), 50.0)])),
        ]);
        let actions = plan(
            &loads,
            &[3, 4, 5],
            &BTreeSet::new(),
            &HashMap::new(),
            &utilization_config(0.95, 8),
        );
        assert!(actions
            .iter()
            .all(|action| !matches!(action, Action::SpawnWorker { .. })));
    }

    #[test]
    fn test_utilization_rebalancing_deadband() {
        // Around the 0.65 target (650): a worker at 700 is within the deadband, no move.
        let near = BTreeMap::from([
            (0, load(&[(chain(0), 400.0), (chain(1), 300.0)])),
            (1, load(&[(chain(2), 600.0)])),
        ]);
        let moves = |loads: &BTreeMap<ShardId, WorkerLoad>| {
            plan(loads, &[], &BTreeSet::new(), &HashMap::new(), &utilization_config(0.65, 8))
                .iter()
                .filter(|action| matches!(action, Action::Migrate { .. }))
                .count()
        };
        assert_eq!(moves(&near), 0);
        // Well above it, with a worker well below, chains move.
        let far = BTreeMap::from([
            (0, load(&[(chain(0), 400.0), (chain(1), 300.0), (chain(3), 200.0)])),
            (1, load(&[(chain(2), 300.0)])),
        ]);
        assert!(moves(&far) > 0);
    }

    #[test]
    fn test_utilization_drains_surplus_least_loaded_first() {
        // 0.6 workers' worth of load at a 0.5 target needs 2 of the 5 workers: drain 3, the
        // least-loaded elastic ones, once the pool has been too large long enough.
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 150.0)])),
            (1, load(&[(chain(1), 150.0)])),
            (2, load(&[(chain(2), 100.0)])),
            (3, load(&[(chain(3), 50.0)])),
            (4, load(&[(chain(4), 150.0)])),
        ]);
        let killable = BTreeSet::from([2, 3, 4]);
        let quiet = HashMap::from([(2, 3), (3, 3), (4, 3)]);
        let drained: Vec<_> = plan(&loads, &[], &killable, &quiet, &utilization_config(0.5, 8))
            .into_iter()
            .filter_map(|action| match action {
                Action::DrainWorker { shard } => Some(shard),
                _ => None,
            })
            .collect();
        assert_eq!(drained, vec![3, 2, 4]);
        // Not before the pool has been too large for scale_down_rounds.
        let quiet = HashMap::from([(2, 2), (3, 2), (4, 2)]);
        assert!(plan(&loads, &[], &killable, &quiet, &utilization_config(0.5, 8))
            .iter()
            .all(|action| !matches!(action, Action::DrainWorker { .. })));
    }

    #[test]
    fn test_does_not_spawn_during_light_load() {
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 30.0)])),
            (1, load(&[(chain(1), 20.0)])),
        ]);
        let actions = plan(&loads, &[2], &BTreeSet::new(), &HashMap::new(), &config());
        assert_eq!(actions, Vec::new());
    }

    #[test]
    fn test_drains_idle_elastic_worker_after_quiet_period() {
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 30.0)])),
            (2, load(&[(chain(1), 5.0)])),
        ]);
        let killable = BTreeSet::from([2]);
        // Not yet quiet for long enough.
        let quiet = HashMap::from([(2, 1)]);
        assert_eq!(plan(&loads, &[], &killable, &quiet, &config()), Vec::new());
        // Quiet for long enough.
        let quiet = HashMap::from([(2, 3)]);
        assert_eq!(
            plan(&loads, &[], &killable, &quiet, &config()),
            vec![Action::DrainWorker { shard: 2 }]
        );
    }

    #[test]
    fn test_does_not_drain_when_remaining_workers_are_busy() {
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 79.0)])),
            (2, load(&[(chain(1), 5.0)])),
        ]);
        let killable = BTreeSet::from([2]);
        let quiet = HashMap::from([(2, 10)]);
        // 79 + 5 > 100 * 0.8, so worker 2 must stay.
        assert_eq!(plan(&loads, &[], &killable, &quiet, &config()), Vec::new());
    }

    #[test]
    fn test_no_ping_pong_for_single_hot_chain() {
        // One chain produces all the load; moving it cannot reduce the
        // imbalance, so nothing should happen — in this round or the next.
        let loads = BTreeMap::from([(0, load(&[(chain(0), 150.0)])), (1, load(&[]))]);
        let actions = plan(&loads, &[], &BTreeSet::new(), &HashMap::new(), &config());
        assert_eq!(actions, Vec::new());
    }

    #[test]
    fn test_migration_limit_per_round() {
        let chains: Vec<(ChainId, f64)> = (0..32).map(|i| (chain(i), 20.0)).collect();
        let loads = BTreeMap::from([(0, load(&chains)), (1, load(&[]))]);
        let mut config = config();
        config.max_migrations_per_round = 4;
        let actions = plan(&loads, &[], &BTreeSet::new(), &HashMap::new(), &config);
        assert_eq!(actions.len(), 4);
    }

    #[test]
    fn test_drain_limit_per_round() {
        // Three idle elastic workers all become eligible in the same round (e.g. offered
        // load just dropped sharply) -- without a cap, all three would drain (and migrate
        // their resident chains) in one round.
        let loads = BTreeMap::from([
            (0, load(&[(chain(0), 10.0)])),
            (2, load(&[(chain(1), 5.0)])),
            (3, load(&[(chain(2), 5.0)])),
            (4, load(&[(chain(3), 5.0)])),
        ]);
        let killable = BTreeSet::from([2, 3, 4]);
        let quiet = HashMap::from([(2, 3), (3, 3), (4, 3)]);
        let mut config = config();
        config.max_drains_per_round = 2;
        let actions = plan(&loads, &[], &killable, &quiet, &config);
        assert_eq!(actions.len(), 2);
    }
}
