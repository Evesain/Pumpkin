//! Track each generated mob's last saved chunk until the mob unloads.
//! If it dies or moves again before that chunk activates, its old record
//! must disappear before the chunk can spawn it again.

use super::{
    World, entity_records, merge_entity_records, saved_chunk_pos, saving_vehicle,
    store_entity_records,
};
use crate::entity::EntityBase;
use pumpkin_nbt::compound::NbtCompound;
use pumpkin_world::{
    chunk::io::Dirtiable,
    chunk_system::ChunkPos,
    level::{EntityMove, Level, SyncEntityChunk},
};
use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

struct StoredSpawn {
    chunk: ChunkPos,
    entity: Weak<dyn EntityBase>,
}

impl StoredSpawn {
    fn current(&self) -> Option<Arc<dyn EntityBase>> {
        let mut entity = self.entity.upgrade()?;
        if entity.get_entity().is_removed() {
            return None;
        }
        while let Some(vehicle) = saving_vehicle(entity.as_ref()) {
            entity = vehicle;
        }
        Some(entity)
    }
}

#[derive(Default)]
pub(super) struct GeneratedSpawns {
    stored: Arc<Mutex<FxHashMap<Uuid, StoredSpawn>>>,
    // A cancelled save can leave a transfer finishing in a tracked level task.
    transfer: Arc<tokio::sync::Mutex<()>>,
}

struct Move {
    uuid: Uuid,
    origin: ChunkPos,
    destination: Option<(ChunkPos, Arc<dyn EntityBase>)>,
}

impl GeneratedSpawns {
    pub(super) fn track(&self, pos: ChunkPos, entities: &[Arc<dyn EntityBase>]) {
        let mut stored = self
            .stored
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for entity in entities {
            stored.insert(
                entity.get_entity().entity_uuid,
                StoredSpawn {
                    chunk: pos,
                    entity: Arc::downgrade(entity),
                },
            );
        }
    }

    pub(super) fn exclude_arrivals(&self, pos: ChunkPos, records: &mut Vec<NbtCompound>) {
        let stored = self
            .stored
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !stored.is_empty() {
            EntityMove::remove_from(records, |uuid| {
                stored.get(&uuid).is_some_and(|spawn| spawn.chunk == pos)
            });
        }
    }

    pub(super) fn forget_unloaded(&self, unloaded: &FxHashSet<ChunkPos>) {
        self.stored
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|_, spawn| !unloaded.contains(&spawn.chunk));
    }

    /// Check the positions captured for detachment. An entity may have
    /// crossed a chunk boundary while the previous records were saving.
    pub(super) fn can_detach(
        &self,
        chunks: &FxHashSet<ChunkPos>,
        selected: &[(ChunkPos, Arc<dyn EntityBase>)],
    ) -> bool {
        let stored = self
            .stored
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if stored.is_empty() {
            return true;
        }
        let mut remaining = stored
            .values()
            .filter(|spawn| chunks.contains(&spawn.chunk))
            .count();
        for (pos, entity) in selected {
            if let Some(spawn) = stored.get(&entity.get_entity().entity_uuid) {
                if spawn.chunk != *pos || !spawn.entity.ptr_eq(&Arc::downgrade(entity)) {
                    return false;
                }
                remaining -= 1;
            }
        }
        remaining == 0
    }

    fn moves(&self, chunks: &FxHashMap<ChunkPos, SyncEntityChunk>, all: bool) -> Vec<Move> {
        let stored = self
            .stored
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut moves = Vec::new();
        for (&uuid, spawn) in stored.iter() {
            let destination = spawn
                .current()
                .map(|entity| (entity.get_entity().chunk_pos.load(), entity));
            let pos = destination.as_ref().map(|(pos, _)| *pos);
            if pos != Some(spawn.chunk)
                && (all
                    || chunks.contains_key(&spawn.chunk)
                    || pos.is_some_and(|pos| chunks.contains_key(&pos)))
            {
                moves.push(Move {
                    uuid,
                    origin: spawn.chunk,
                    destination,
                });
            }
        }
        moves
    }

    pub(super) async fn sync(
        &self,
        level: &Arc<Level>,
        chunks: &FxHashMap<ChunkPos, SyncEntityChunk>,
        guards: Arc<[OwnedMutexGuard<()>]>,
        all: bool,
        blocked: &FxHashSet<Uuid>,
    ) -> Result<(), String> {
        let transfer = self.transfer.clone().lock_owned().await;
        let mut moves = self.moves(chunks, all);
        moves.retain(|movement| {
            !blocked.contains(&movement.uuid)
                && movement
                    .destination
                    .as_ref()
                    .is_none_or(|(_, entity)| !blocked.contains(&entity.get_entity().entity_uuid))
        });
        if moves.is_empty() {
            return level
                .sync_generated_entities(chunks.values())
                .await
                .map_err(|err| err.to_string());
        }
        let mut endpoints = FxHashMap::default();
        let mut extra_guards = Vec::new();
        for movement in &moves {
            for pos in std::iter::once(movement.origin)
                .chain(movement.destination.as_ref().map(|(pos, _)| *pos))
            {
                if endpoints.contains_key(&pos) {
                    continue;
                }
                let chunk = if let Some(chunk) = chunks.get(&pos) {
                    chunk.clone()
                } else {
                    let chunk = level.load_entity_chunk(pos).await.map_err(|err| {
                        format!("Cannot transfer generated entities at {pos:?}: {err}")
                    })?;
                    extra_guards.push(
                        chunk
                            .activation_lock
                            .clone()
                            .try_lock_owned()
                            .map_err(|_| format!("Entity chunk {pos:?} is being activated"))?,
                    );
                    if level.read_entity_chunk_sync(&pos, |current| Arc::ptr_eq(current, &chunk))
                        != Some(true)
                    {
                        return Err(format!("Entity chunk {pos:?} changed during save"));
                    }
                    chunk
                };
                endpoints.insert(pos, chunk);
            }
        }
        // The origin may still be live when the destination unloads first.
        level
            .sync_generated_entities(
                chunks.values().chain(
                    endpoints
                        .iter()
                        .filter_map(|(pos, chunk)| (!chunks.contains_key(pos)).then_some(chunk)),
                ),
            )
            .await
            .map_err(|err| err.to_string())?;
        let stored = self.stored.clone();
        let owner = level.clone();
        let task = level
            .spawn_task(async move {
                let _guards = (transfer, guards, extra_guards);
                persist_moves(&owner, &endpoints, &moves).await?;
                let mut stored = stored
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for movement in moves {
                    if let Some((pos, _)) = movement.destination {
                        if let Some(spawn) = stored.get_mut(&movement.uuid) {
                            spawn.chunk = pos;
                        }
                    } else {
                        stored.remove(&movement.uuid);
                    }
                }
                Ok::<_, String>(())
            })
            .ok_or("No runtime for generated entity transfer")?;
        task.await.map_err(|err| err.to_string())?
    }
}

async fn persist_moves(
    level: &Level,
    chunks: &FxHashMap<ChunkPos, SyncEntityChunk>,
    moves: &[Move],
) -> Result<(), String> {
    let transaction = Uuid::new_v4();
    let mut journal = Vec::new();
    let mut arrivals = FxHashMap::<_, Vec<_>>::default();
    let mut departures = FxHashMap::<_, FxHashSet<_>>::default();
    for movement in moves {
        departures
            .entry(movement.origin)
            .or_default()
            .insert(movement.uuid);
        let Some((pos, entity)) = &movement.destination else {
            continue;
        };
        let mut record = NbtCompound::new();
        entity.write_nbt(&mut record);
        if entity.get_entity().chunk_pos.load() != *pos
            || entity.get_entity().is_removed()
            || !EntityMove::contains(&record, movement.uuid)
        {
            return Err("Generated entity moved during serialization".into());
        }
        record.put_uuid("PumpkinMove", transaction);
        arrivals.entry(*pos).or_default().push(record);
        journal.push(EntityMove {
            origin: [movement.origin.x, movement.origin.y],
            destination: [pos.x, pos.y],
            uuid: movement.uuid,
            root: entity.get_entity().entity_uuid,
            transaction,
        });
    }

    let has_arrivals = !journal.is_empty();
    if has_arrivals {
        level
            .record_entity_moves(journal)
            .await
            .map_err(|err| err.to_string())?;
        let mut destinations = Vec::new();
        for (pos, records) in arrivals {
            let chunk = &chunks[&pos];
            let mut data = chunk
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            merge_entity_records(&mut data, false, records);
            chunk.mark_dirty(true);
            destinations.push((pos, chunk.clone()));
        }
        level
            .sync_entity_chunks(&destinations)
            .await
            .map_err(|err| err.to_string())?;
    }

    let mut origins = Vec::new();
    for (pos, ids) in departures {
        let chunk = &chunks[&pos];
        let mut records = chunk
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        EntityMove::remove_from(&mut records, |id| ids.contains(&id));
        chunk.mark_dirty(true);
        origins.push((pos, chunk.clone()));
    }
    level
        .sync_entity_chunks(&origins)
        .await
        .map_err(|err| err.to_string())?;
    if has_arrivals {
        level
            .finish_entity_moves()
            .await
            .map_err(|err| err.to_string())?;
    }
    Ok(())
}

impl World {
    pub(super) async fn save_entities_by_chunk(
        &self,
        entities: &[Arc<dyn EntityBase>],
        live: &FxHashMap<ChunkPos, (SyncEntityChunk, u64)>,
        all: bool,
    ) -> Result<bool, String> {
        let selected: Vec<_> = entities
            .iter()
            .filter(|entity| !entity.get_entity().is_removed())
            .map(|entity| (saved_chunk_pos(entity.as_ref()), entity))
            .collect();
        let mut records = entity_records(selected.iter().copied());
        let mut chunks: FxHashMap<_, _> = live
            .iter()
            .map(|(&pos, (chunk, _))| (pos, chunk.clone()))
            .collect();
        let mut blocked_chunks = FxHashSet::default();
        let mut errors = Vec::new();
        for &pos in records.keys() {
            if !live.contains_key(&pos) {
                match self.level.load_entity_chunk(pos).await {
                    Ok(chunk) => {
                        chunks.insert(pos, chunk);
                    }
                    Err(err) => {
                        blocked_chunks.insert(pos);
                        errors.push(format!("{pos:?}: {err}"));
                    }
                }
            }
        }
        let mut blocked = FxHashSet::default();
        if !blocked_chunks.is_empty() {
            for (pos, entity) in &selected {
                if blocked_chunks.contains(pos) {
                    blocked.insert(entity.get_entity().entity_uuid);
                }
            }
        }
        let mut guards = Vec::with_capacity(chunks.len());
        for (pos, chunk) in &chunks {
            let Ok(guard) = chunk.activation_lock.clone().try_lock_owned() else {
                return Ok(false);
            };
            if self
                .level
                .read_entity_chunk_sync(pos, |current| Arc::ptr_eq(current, chunk))
                != Some(true)
                || chunk.live_revision() != live.get(pos).map(|(_, revision)| *revision)
            {
                return Ok(false);
            }
            guards.push(guard);
        }
        let guards: Arc<[_]> = guards.into();
        self.generated_spawns
            .sync(&self.level, &chunks, guards.clone(), all, &blocked)
            .await?;
        if selected.iter().any(|(pos, entity)| {
            entity.get_entity().is_removed() || saved_chunk_pos(entity.as_ref()) != *pos
        }) {
            return Ok(false);
        }
        for (pos, chunk) in &chunks {
            // A failed destination cannot authorize removal of its old copy.
            let mut fresh = records.remove(pos).unwrap_or_default();
            if !blocked.is_empty() {
                let data = chunk
                    .data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                fresh.extend(
                    data.iter()
                        .filter(|record| {
                            record
                                .get_uuid("UUID")
                                .is_some_and(|id| blocked.contains(&id))
                        })
                        .cloned(),
                );
            }
            store_entity_records(chunk, fresh);
        }
        drop(guards);
        if !errors.is_empty() {
            return Err(format!(
                "Could not save all entity chunks: {}",
                errors.join(", ")
            ));
        }
        Ok(true)
    }
}
