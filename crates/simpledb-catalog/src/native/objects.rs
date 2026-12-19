//! Serialize pins, retirements and deletion permits in M. A released owner token
//! cannot be reused, even if an old Pin message arrives after its Release.
use super::*;
use simpledb_common::native::ObjectVersion;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectAction {
    pub object: ObjectVersion,
    pub operation: Operation,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Operation {
    Pin(Uuid),
    Release(Uuid),
    Retire {
        position: Position,
        epoch: u64,
    },
    Drained {
        peer: u64,
        position: Position,
        epoch: u64,
    },
    DeleteIntent {
        retired: Position,
        epoch: u64,
    },
    Deleted {
        permit: Position,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectState {
    pub object: ObjectVersion,
    pub pins: BTreeSet<Uuid>,
    released: BTreeSet<Uuid>,
    pub retired: Option<Position>,
    epoch: u64,
    drained: BTreeSet<u64>,
    pub permit: Option<Position>,
    pub deleted: bool,
}
#[derive(Default, Clone, Debug)]
pub struct Objects {
    entries: BTreeMap<String, ObjectState>,
    deleted_order: BTreeSet<((u64, u64), String)>,
    deleted_indexed: bool,
}
impl Serialize for Objects {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.entries.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Objects {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self {
            entries: BTreeMap::deserialize(deserializer)?,
            deleted_order: BTreeSet::new(),
            deleted_indexed: false,
        })
    }
}
fn reject() -> DbError {
    DbError::WriteConflict("object version, pin or ownership conflict".into())
}
impl Objects {
    pub fn get(&self, path: &str) -> Option<&ObjectState> {
        self.entries.get(path)
    }
    fn ensure_deleted_index(&mut self) {
        if self.deleted_indexed {
            return;
        }
        self.deleted_order.clear();
        for (k, s) in &self.entries {
            if s.deleted {
                let p = s.permit.map_or((0, 0), |pos| (pos.term, pos.index));
                self.deleted_order.insert((p, k.clone()));
            }
        }
        self.deleted_indexed = true;
    }
    pub fn apply(
        &mut self,
        dir: &Directory,
        at: Position,
        op: ObjectAction,
    ) -> DbResult<ObjectState> {
        let v = &op.object;
        let placement = dir
            .placements
            .values()
            .find(|p| p.group.uuid == v.owner && p.group.id != META)
            .ok_or_else(reject)?;
        if v.bytes == 0
            || v.path.is_empty()
            || !v.path.starts_with("sst/")
            || v.path
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(reject());
        }
        let mut state = self.get(&v.path).cloned().unwrap_or_else(|| ObjectState {
            object: v.clone(),
            pins: Default::default(),
            released: Default::default(),
            retired: None,
            epoch: 0,
            drained: Default::default(),
            permit: None,
            deleted: false,
        });
        if state.object != *v {
            return Err(reject());
        }
        match op.operation {
            Operation::Pin(owner) => {
                if owner.is_nil() || state.permit.is_some() || state.released.contains(&owner) {
                    return Err(reject());
                }
                state.pins.insert(owner);
            }
            Operation::Release(owner) => {
                if !state.pins.remove(&owner) && !state.released.contains(&owner) {
                    return Err(reject());
                }
                state.released.insert(owner);
            }
            Operation::Retire { position, epoch } => {
                if position.group != v.owner
                    || position.term == 0
                    || position.index == 0
                    || epoch != placement.epoch
                    || state.permit.is_some()
                    || state.retired.is_some_and(|r| r != position)
                {
                    return Err(reject());
                }
                if epoch != state.epoch {
                    state.drained.clear();
                }
                state.retired = Some(position);
                state.epoch = epoch;
            }
            Operation::Drained {
                peer,
                position,
                epoch,
            } => {
                if !placement.peers.contains_key(&peer)
                    || epoch != state.epoch
                    || epoch != placement.epoch
                    || state.retired.is_none_or(|r| {
                        position.group != r.group
                            || position.index < r.index
                            || position.term < r.term
                    })
                {
                    return Err(reject());
                }
                state.drained.insert(peer);
            }
            Operation::DeleteIntent { retired, epoch } => {
                if state.retired != Some(retired)
                    || epoch != placement.epoch
                    || epoch != state.epoch
                    || !state.pins.is_empty()
                    || !placement.peers.keys().all(|p| state.drained.contains(p))
                {
                    return Err(reject());
                }
                state.permit.get_or_insert(at);
            }
            Operation::Deleted { permit } => {
                if state.permit != Some(permit) {
                    return Err(reject());
                }
                state.deleted = true;
                state.pins.clear();
                state.released.clear();
            }
        }
        self.entries.insert(v.path.clone(), state.clone());
        if state.deleted {
            const MAX_DELETED_OBJECTS: usize = 4_096;
            self.ensure_deleted_index();
            let p = state.permit.map_or((0, 0), |pos| (pos.term, pos.index));
            self.deleted_order.insert((p, v.path.clone()));
            while self.deleted_order.len() > MAX_DELETED_OBJECTS {
                let Some((_, k)) = self.deleted_order.pop_first() else {
                    break;
                };
                self.entries.remove(&k);
            }
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_readers_and_pins_must_retire_before_irreversible_delete() {
        let s = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let at = Position {
            group: s.groups().next().unwrap().uuid,
            index: 3,
            term: 1,
        };
        let d = Directory::initial(&s, at);
        let owner = d.placements[&2].group.uuid;
        let mut table = Objects::default();
        let mut step = |operation| {
            table.apply(
                &d,
                at,
                ObjectAction {
                    object: ObjectVersion {
                        owner,
                        path: "sst/ls/file".into(),
                        digest: [1; 32],
                        bytes: 23,
                    },
                    operation,
                },
            )
        };
        let token = Uuid::new_v4();
        let pos = Position { group: owner, ..at };
        let delete = Operation::DeleteIntent {
            retired: pos,
            epoch: 1,
        };
        step(Operation::Retire {
            position: pos,
            epoch: 1,
        })
        .unwrap();
        assert!(step(delete.clone()).is_err());
        for peer in 1..=3 {
            step(Operation::Drained {
                peer,
                position: pos,
                epoch: 1,
            })
            .unwrap();
        }
        step(Operation::Pin(token)).unwrap();
        assert!(step(delete.clone()).is_err());
        step(Operation::Release(token)).unwrap();
        assert!(step(Operation::Pin(token)).is_err());
        assert_eq!(step(delete.clone()).unwrap().permit, Some(at));
        assert!(step(Operation::Pin(Uuid::new_v4())).is_err());
        assert!(step(Operation::Deleted { permit: pos }).is_err());
        assert!(step(Operation::Deleted { permit: at }).unwrap().deleted);
        assert_eq!(step(delete).unwrap().permit, Some(at));
    }
}
