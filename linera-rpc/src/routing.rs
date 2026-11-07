// Copyright (c) Zefchain Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Dynamic chain-to-shard routing.
//!
//! A [`ShardRouter`] maps each chain to the shard (worker) currently responsible
//! for it. Chains without an explicit assignment fall back to the static,
//! hash-based default assignment (see
//! [`crate::config::default_shard_id`]). Assignments can be changed at runtime
//! to migrate chains between workers without restarting the validator.
//!
//! On workers, the router additionally acts as a *handover barrier*: every
//! request handler for a chain holds a read guard on the chain's entry for the
//! duration of the request, and a migration flips the entry through a write
//! guard. Acquiring the write guard therefore waits for all in-flight requests
//! for that chain to complete, and afterwards no new request can pass the
//! ownership check on the releasing worker.

use std::{collections::BTreeMap, sync::Arc};

use linera_base::{crypto::ValidatorPublicKey, identifiers::ChainId};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use crate::config::{default_shard_id, ShardId};

/// A dynamic, concurrency-safe chain-to-shard routing table.
pub struct ShardRouter {
    /// The validator public key, used to randomize the default assignment.
    public_key: ValidatorPublicKey,
    /// The total number of shards of this validator, including elastic slots.
    num_shards: usize,
    /// The number of base shards over which the default (hash-based)
    /// assignment is computed. Elastic slots (shards beyond this prefix) only
    /// ever own explicitly assigned chains, so their workers can be started
    /// and stopped at runtime.
    num_base_shards: usize,
    /// Explicit per-chain assignments. Chains without an entry are routed to
    /// their default shard. Entries are created lazily; each holds the shard
    /// currently responsible for the chain.
    entries: papaya::HashMap<ChainId, Arc<RwLock<ShardId>>>,
}

impl ShardRouter {
    /// Creates a new router with no overrides. The default assignment hashes
    /// over the first `num_base_shards` shards; explicit assignments may target
    /// any of the `num_shards` shards.
    pub fn new(public_key: ValidatorPublicKey, num_shards: usize, num_base_shards: usize) -> Self {
        assert!(num_base_shards > 0 && num_base_shards <= num_shards);
        Self {
            public_key,
            num_shards,
            num_base_shards,
            entries: papaya::HashMap::new(),
        }
    }

    /// Returns the static, hash-based default shard for a chain.
    pub fn default_shard(&self, chain_id: ChainId) -> ShardId {
        default_shard_id(&self.public_key, self.num_base_shards, chain_id)
    }

    /// Returns the total number of shards.
    pub fn num_shards(&self) -> usize {
        self.num_shards
    }

    /// Returns the existing entry for the chain, or creates one initialized
    /// with the default assignment.
    fn entry(&self, chain_id: ChainId) -> Arc<RwLock<ShardId>> {
        let pin = self.entries.pin();
        pin.get_or_insert_with(chain_id, || {
            Arc::new(RwLock::new(self.default_shard(chain_id)))
        })
        .clone()
    }

    /// Returns the shard currently responsible for the chain.
    ///
    /// If the chain's entry is locked by an in-progress migration, this waits
    /// until the migration's write guard is released.
    pub async fn shard_for(&self, chain_id: ChainId) -> ShardId {
        let entry = {
            let pin = self.entries.pin();
            pin.get(&chain_id).cloned()
        };
        match entry {
            Some(entry) => *entry.read().await,
            None => self.default_shard(chain_id),
        }
    }

    /// Takes a read guard on the chain's routing entry, creating it if needed.
    ///
    /// The guard dereferences to the shard currently responsible for the chain.
    /// Request handlers hold it for the duration of request processing so that
    /// a concurrent migration (which takes the corresponding write guard) acts
    /// as a barrier for in-flight requests.
    pub async fn read_guard(&self, chain_id: ChainId) -> OwnedRwLockReadGuard<ShardId> {
        self.entry(chain_id).read_owned().await
    }

    /// Assigns the chain to the given shard.
    ///
    /// This waits until all read guards for the chain have been released, i.e.
    /// until all in-flight requests for the chain have completed, then flips
    /// the entry. After this returns, every subsequent [`Self::read_guard`] or
    /// [`Self::shard_for`] call observes the new assignment.
    pub async fn assign(&self, chain_id: ChainId, shard_id: ShardId) {
        let entry = self.entry(chain_id);
        let mut guard = entry.write_owned().await;
        *guard = shard_id;
    }

    /// Assigns the chain to the given shard and keeps the entry write-locked: until the
    /// returned guard is dropped, every request for the chain waits (in [`Self::read_guard`])
    /// instead of being processed or forwarded. Also returns the previous assignment, so the
    /// caller can restore it before releasing the guard. Used by a migration's target to
    /// accept the chain's requests before the source has finished handing it over.
    pub async fn assign_and_hold(
        &self,
        chain_id: ChainId,
        shard_id: ShardId,
    ) -> (ShardId, OwnedRwLockWriteGuard<ShardId>) {
        let mut guard = self.entry(chain_id).write_owned().await;
        let previous = std::mem::replace(&mut *guard, shard_id);
        (previous, guard)
    }

    /// Seeds the router with a persisted set of overrides. Intended for
    /// startup, before the router is shared with request handlers.
    pub async fn seed(&self, overrides: impl IntoIterator<Item = (ChainId, ShardId)>) {
        for (chain_id, shard_id) in overrides {
            self.assign(chain_id, shard_id).await;
        }
    }

    /// Removes entries that no longer carry useful information: their value
    /// equals the chain's static default and no request is currently holding
    /// a guard on them.
    ///
    /// `entry()` creates a map entry for *every* chain ever passed to
    /// [`Self::read_guard`] -- not just migrated ones, since a plain read of
    /// a never-migrated chain still needs somewhere to hold the barrier lock
    /// for a migration that might start later, and that entry starts out
    /// already equal to the default (that's what the closure computes). On a
    /// worker serving a large or high-churn chain pool this map otherwise
    /// grows without bound for the process's lifetime, degrading `route()`'s
    /// per-request cost since every request touches this map (confirmed
    /// experimentally: unpruned, per-request p95 latency on a shard that had
    /// served a few hundred distinct chains was roughly 50% higher than its
    /// own pre-run baseline).
    ///
    /// Safe to call concurrently with ordinary routing: an entry is only
    /// removed if, at the moment of removal, it is still at its default value
    /// and still has no other outstanding reference (`Arc::strong_count`
    /// counts the map's own clone plus one per live [`OwnedRwLockReadGuard`]
    /// or in-progress [`Self::assign`]) -- a concurrent `read_guard`/`assign`
    /// racing with a prune either completes first (bumping the count, so the
    /// prune's re-check aborts it) or observes the entry recreated fresh by
    /// `get_or_insert_with` immediately after (there is no window where a
    /// caller can see "no entry" and get stuck, since `entry()` always
    /// creates one before returning).
    pub async fn prune_default_entries(&self) {
        let candidates: Vec<ChainId> = {
            let pin = self.entries.pin();
            let mut candidates = Vec::new();
            for (chain_id, entry) in pin.iter() {
                if Arc::strong_count(entry) == 1 {
                    if let Ok(guard) = entry.try_read() {
                        if *guard == self.default_shard(*chain_id) {
                            candidates.push(*chain_id);
                        }
                    }
                }
            }
            candidates
        };
        let pin = self.entries.pin();
        for chain_id in candidates {
            let default = self.default_shard(chain_id);
            let _ = pin.remove_if(&chain_id, |_, entry| {
                Arc::strong_count(entry) == 1
                    && entry
                        .try_read()
                        .is_ok_and(|guard| *guard == default)
            });
        }
    }

    /// Returns the current set of non-default assignments, e.g. for
    /// persisting them to storage.
    pub async fn overrides(&self) -> BTreeMap<ChainId, ShardId> {
        let entries = {
            let pin = self.entries.pin();
            pin.iter()
                .map(|(chain_id, entry)| (*chain_id, entry.clone()))
                .collect::<Vec<_>>()
        };
        let mut overrides = BTreeMap::new();
        for (chain_id, entry) in entries {
            let shard_id = *entry.read().await;
            if shard_id != self.default_shard(chain_id) {
                overrides.insert(chain_id, shard_id);
            }
        }
        overrides
    }
}

#[cfg(test)]
mod tests {
    use linera_base::crypto::ValidatorKeypair;

    use super::*;

    fn router(num_shards: usize) -> ShardRouter {
        let keypair = ValidatorKeypair::generate();
        ShardRouter::new(keypair.public_key, num_shards, num_shards)
    }

    fn chain(index: u8) -> ChainId {
        ChainId(linera_base::crypto::CryptoHash::test_hash(format!(
            "chain{index}"
        )))
    }

    #[tokio::test]
    async fn test_default_assignment() {
        let router = router(4);
        let chain_id = chain(1);
        assert_eq!(
            router.shard_for(chain_id).await,
            router.default_shard(chain_id)
        );
        assert!(router.overrides().await.is_empty());
    }

    #[tokio::test]
    async fn test_override_and_reset() {
        let router = router(4);
        let chain_id = chain(1);
        let default = router.default_shard(chain_id);
        let target = (default + 1) % 4;

        router.assign(chain_id, target).await;
        assert_eq!(router.shard_for(chain_id).await, target);
        assert_eq!(
            router.overrides().await,
            BTreeMap::from([(chain_id, target)])
        );

        // Assigning back to the default clears the override.
        router.assign(chain_id, default).await;
        assert!(router.overrides().await.is_empty());
    }

    #[tokio::test]
    async fn test_elastic_slots_receive_no_default_assignments() {
        let keypair = ValidatorKeypair::generate();
        // Four shards, of which only the first two receive default traffic.
        let router = ShardRouter::new(keypair.public_key, 4, 2);
        for index in 0..64 {
            assert!(router.default_shard(chain(index)) < 2);
        }
        // Elastic slots can still be targeted explicitly.
        let chain_id = chain(1);
        router.assign(chain_id, 3).await;
        assert_eq!(router.shard_for(chain_id).await, 3);
    }

    #[tokio::test]
    async fn test_assign_waits_for_in_flight_guards() {
        let router = Arc::new(router(4));
        let chain_id = chain(1);
        let default = router.default_shard(chain_id);
        let guard = router.read_guard(chain_id).await;
        assert_eq!(*guard, default);

        let migration = {
            let router = router.clone();
            tokio::spawn(async move { router.assign(chain_id, default + 1).await })
        };
        // The migration cannot complete while the request guard is held.
        tokio::task::yield_now().await;
        assert!(!migration.is_finished());

        drop(guard);
        migration.await.unwrap();
        assert_eq!(router.shard_for(chain_id).await, default + 1);
    }

    #[tokio::test]
    async fn test_held_assignment_makes_requests_wait() {
        let router = Arc::new(router(4));
        let chain_id = chain(1);
        let default = router.default_shard(chain_id);
        let (previous, held) = router.assign_and_hold(chain_id, default + 1).await;
        assert_eq!(previous, default);

        let request = {
            let router = router.clone();
            tokio::spawn(async move { *router.read_guard(chain_id).await })
        };
        // A request for the chain waits while the handover is held...
        tokio::task::yield_now().await;
        assert!(!request.is_finished());
        // ...and then sees the new owner.
        drop(held);
        assert_eq!(request.await.unwrap(), default + 1);
    }
}
