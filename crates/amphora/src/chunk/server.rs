//! A chunk node: sealed shards and their CRC-32C digests, under a byte capacity, served behind the
//! cell-scoped role check of item 14.7 (a gateway or cache never writes, scrubs or lists a stripe,
//! a node of another cell never does so to this cell's), every request judged before its payload
//! is read.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

use amphora_erasure::crc32c;

use super::{ChunkError, ChunkKey, ChunkReply, ChunkRequest, ChunkTransport, SegmentId, StripeId};
use crate::identity::rbac::authorize_in_cell;
use crate::identity::spiffe::VerifiedSpiffePeer;
use crate::reshard::NodeId;

/// A stored shard: its bytes as sealed, and the digest it was stored with.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Stored {
    bytes: Vec<u8>,
    digest: u32,
}

/// One chunk node's shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkServer {
    node: NodeId,
    cell: u32,
    capacity: u64,
    used: u64,
    shards: BTreeMap<ChunkKey, Stored>,
}

impl ChunkServer {
    /// A node of cell `cell` holding at most `capacity` bytes of shards: the share of the node's
    /// memory or disk budget its operator gives the chunk role.
    #[must_use]
    pub fn new(node: NodeId, cell: u32, capacity: u64) -> Self {
        Self {
            node,
            cell,
            capacity,
            used: 0,
            shards: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn node(&self) -> NodeId {
        self.node
    }

    #[must_use]
    pub fn used(&self) -> u64 {
        self.used
    }

    /// Serves `request` from `peer`, refused unless `peer`'s role may perform it in this cell.
    ///
    /// # Errors
    /// [`ChunkError::Denied`] from the role check, then the request's own refusal.
    pub fn handle(
        &mut self,
        peer: &VerifiedSpiffePeer,
        request: ChunkRequest,
    ) -> Result<ChunkReply, ChunkError> {
        authorize_in_cell(peer, self.cell, request.op())?;
        match request {
            ChunkRequest::Put { key, bytes, digest } => self.put(key, bytes, digest),
            ChunkRequest::Get { key } => self.get(key),
            ChunkRequest::Delete { key } => Ok(self.delete(key)),
            ChunkRequest::Scrub => Ok(self.scrub()),
            ChunkRequest::Heal { key, bytes, digest } => self.heal(key, bytes, digest),
            ChunkRequest::List { segment } => Ok(self.list(segment)),
        }
    }

    /// Every key of `segment`'s chunks, read off the ordered map's range of that segment.
    fn list(&self, segment: SegmentId) -> ChunkReply {
        let first = ChunkKey {
            stripe: StripeId {
                segment,
                generation: u64::MIN,
                attempt: [u8::MIN; 16],
            },
            shard: u8::MIN,
        };
        let last = ChunkKey {
            stripe: StripeId {
                segment,
                generation: u64::MAX,
                attempt: [u8::MAX; 16],
            },
            shard: u8::MAX,
        };
        ChunkReply::Listed(
            self.shards
                .range(first..=last)
                .map(|(key, _)| *key)
                .collect(),
        )
    }

    fn put(
        &mut self,
        key: ChunkKey,
        bytes: Vec<u8>,
        digest: u32,
    ) -> Result<ChunkReply, ChunkError> {
        if bytes.is_empty() {
            return Err(ChunkError::EmptyShard { key });
        }
        if crc32c(&bytes) != digest {
            return Err(ChunkError::Corrupt { key });
        }
        if let Some(stored) = self.shards.get(&key) {
            return if stored.digest == digest && stored.bytes == bytes {
                Ok(ChunkReply::Stored)
            } else {
                Err(ChunkError::Conflict { key })
            };
        }
        self.charge(0, cost(&bytes))?;
        self.shards.insert(key, Stored { bytes, digest });
        Ok(ChunkReply::Stored)
    }

    fn get(&self, key: ChunkKey) -> Result<ChunkReply, ChunkError> {
        let stored = self.shards.get(&key).ok_or(ChunkError::Missing {
            node: self.node,
            key,
        })?;
        if crc32c(&stored.bytes) != stored.digest {
            return Err(ChunkError::Corrupt { key });
        }
        Ok(ChunkReply::Shard(stored.bytes.clone()))
    }

    fn delete(&mut self, key: ChunkKey) -> ChunkReply {
        let removed = self.shards.remove(&key);
        if let Some(stored) = &removed {
            self.used = self.used.saturating_sub(cost(&stored.bytes));
        }
        ChunkReply::Deleted {
            existed: removed.is_some(),
        }
    }

    fn scrub(&self) -> ChunkReply {
        ChunkReply::Scrubbed {
            damaged: self
                .shards
                .iter()
                .filter(|(_, stored)| crc32c(&stored.bytes) != stored.digest)
                .map(|(key, _)| *key)
                .collect(),
        }
    }

    /// Replaces a damaged shard's bytes with ones matching the digest it was stored with: a heal
    /// restores what the shard was, and never changes what it is. A shard that still matches its
    /// digest is intact and keeps its bytes; other bytes of the same CRC-32C are a conflict.
    fn heal(
        &mut self,
        key: ChunkKey,
        bytes: Vec<u8>,
        digest: u32,
    ) -> Result<ChunkReply, ChunkError> {
        if bytes.is_empty() {
            return Err(ChunkError::EmptyShard { key });
        }
        let released = match self.shards.get(&key) {
            None => {
                return Err(ChunkError::Missing {
                    node: self.node,
                    key,
                });
            }
            Some(stored) if stored.digest != digest => return Err(ChunkError::Conflict { key }),
            Some(stored) if crc32c(&stored.bytes) == stored.digest => {
                return if stored.bytes == bytes {
                    Ok(ChunkReply::Healed)
                } else {
                    Err(ChunkError::Conflict { key })
                };
            }
            Some(stored) => cost(&stored.bytes),
        };
        if crc32c(&bytes) != digest {
            return Err(ChunkError::Corrupt { key });
        }
        self.charge(released, cost(&bytes))?;
        self.shards.insert(key, Stored { bytes, digest });
        Ok(ChunkReply::Healed)
    }

    /// Charges an entry costing `asked` against the capacity in place of one costing `released`
    /// that it replaces.
    fn charge(&mut self, released: u64, asked: u64) -> Result<(), ChunkError> {
        let used = self
            .used
            .checked_sub(released)
            .and_then(|kept| kept.checked_add(asked))
            .filter(|used| *used <= self.capacity)
            .ok_or(ChunkError::Full {
                node: self.node,
                used: self.used,
                capacity: self.capacity,
                asked,
            })?;
        self.used = used;
        Ok(())
    }
}

/// What a stored shard costs its node: its bytes and its entry, the key and the record holding
/// them, saturating at `u64::MAX`, past any capacity.
fn cost(bytes: &[u8]) -> u64 {
    let entry = size_of::<ChunkKey>().saturating_add(size_of::<Stored>());
    u64::try_from(bytes.len().saturating_add(entry)).unwrap_or(u64::MAX)
}

/// A fault a simulation injects into the mesh: what a disk or a network does to a chunk node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Flips bit `bit` of a stored shard, its digest unchanged: silent corruption.
    FlipBit {
        node: NodeId,
        key: ChunkKey,
        bit: u64,
    },
    /// Loses a stored shard.
    Lose { node: NodeId, key: ChunkKey },
    /// Takes a node off the network.
    Down { node: NodeId },
    /// Brings it back.
    Up { node: NodeId },
}

/// Chunk nodes reached in memory, deterministically: the simulation's transport.
#[derive(Debug, Clone, Default)]
pub struct MemoryMesh {
    servers: BTreeMap<NodeId, ChunkServer>,
    down: BTreeSet<NodeId>,
}

impl MemoryMesh {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a node, up; a node already present is replaced.
    pub fn add(&mut self, server: ChunkServer) {
        self.down.remove(&server.node());
        self.servers.insert(server.node(), server);
    }

    #[must_use]
    pub fn server(&self, node: NodeId) -> Option<&ChunkServer> {
        self.servers.get(&node)
    }

    /// The transport as `peer` sees it: every request it sends carries its identity.
    pub fn session(&mut self, peer: VerifiedSpiffePeer) -> MemorySession<'_> {
        MemorySession { mesh: self, peer }
    }

    /// Applies `fault`.
    ///
    /// # Errors
    /// [`ChunkError::Unreachable`] for a node not in the mesh, [`ChunkError::Missing`] for a
    /// shard it does not hold, [`ChunkError::Overflow`] for a bit past the shard.
    pub fn inject(&mut self, fault: Fault) -> Result<(), ChunkError> {
        match fault {
            Fault::FlipBit { node, key, bit } => {
                let stored = self.stored_mut(node, key)?;
                let mask = u32::try_from(bit % 8)
                    .ok()
                    .and_then(|shift| 1u8.checked_shl(shift));
                let byte = usize::try_from(bit / 8)
                    .ok()
                    .and_then(|at| stored.bytes.get_mut(at));
                let (Some(byte), Some(mask)) = (byte, mask) else {
                    return Err(ChunkError::Overflow { what: "bit offset" });
                };
                *byte ^= mask;
            }
            Fault::Lose { node, key } => {
                let server = self
                    .servers
                    .get_mut(&node)
                    .ok_or(ChunkError::Unreachable { node })?;
                if let ChunkReply::Deleted { existed: false } = server.delete(key) {
                    return Err(ChunkError::Missing { node, key });
                }
            }
            Fault::Down { node } => {
                self.down.insert(node);
            }
            Fault::Up { node } => {
                self.down.remove(&node);
            }
        }
        Ok(())
    }

    fn stored_mut(&mut self, node: NodeId, key: ChunkKey) -> Result<&mut Stored, ChunkError> {
        self.servers
            .get_mut(&node)
            .ok_or(ChunkError::Unreachable { node })?
            .shards
            .get_mut(&key)
            .ok_or(ChunkError::Missing { node, key })
    }
}

/// [`MemoryMesh`] carrying one peer's identity.
pub struct MemorySession<'a> {
    mesh: &'a mut MemoryMesh,
    peer: VerifiedSpiffePeer,
}

impl ChunkTransport for MemorySession<'_> {
    fn call(&mut self, node: NodeId, request: ChunkRequest) -> Result<ChunkReply, ChunkError> {
        if self.mesh.down.contains(&node) {
            return Err(ChunkError::Unreachable { node });
        }
        self.mesh
            .servers
            .get_mut(&node)
            .ok_or(ChunkError::Unreachable { node })?
            .handle(&self.peer, request)
    }
}
