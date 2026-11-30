//! An ordered wire arena with a first-occurrence index for compiler lookups.
//! Decoding preserves every entry, including duplicates and their IDs.
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fmt,
    hash::Hash,
    ops::{Deref, DerefMut},
};

pub trait ArenaEntry {
    type Key: Clone + Eq + Hash;
    fn key(&self) -> &Self::Key;
}

#[derive(Deserialize, Serialize)]
#[serde(transparent)]
pub struct IndexedArena<T: ArenaEntry> {
    entries: Vec<T>,
    #[serde(skip)]
    first: HashMap<T::Key, usize>,
    #[serde(skip)]
    indexed: usize,
}

impl<T: ArenaEntry> IndexedArena<T> {
    /// Return the first matching entry, including any pushed since the last lookup.
    pub fn position(&mut self, key: &T::Key) -> Option<usize> {
        for (index, value) in self.entries.iter().enumerate().skip(self.indexed) {
            self.first.entry(value.key().clone()).or_insert(index);
        }
        self.indexed = self.entries.len();
        self.first.get(key).copied()
    }

    pub fn push(&mut self, value: T) {
        self.entries.push(value);
    }

    pub fn truncate(&mut self, len: usize) {
        if len < self.indexed {
            for value in &self.entries[len..self.indexed] {
                if self.first.get(value.key()).is_some_and(|&slot| slot >= len) {
                    self.first.remove(value.key());
                }
            }
            self.indexed = len;
        }
        self.entries.truncate(len);
    }
}

impl<T: ArenaEntry> From<Vec<T>> for IndexedArena<T> {
    fn from(entries: Vec<T>) -> Self {
        Self {
            entries,
            first: HashMap::new(),
            indexed: 0,
        }
    }
}

impl<T: ArenaEntry> FromIterator<T> for IndexedArena<T> {
    fn from_iter<I: IntoIterator<Item = T>>(entries: I) -> Self {
        entries.into_iter().collect::<Vec<_>>().into()
    }
}

impl<T: ArenaEntry + Clone> Clone for IndexedArena<T> {
    fn clone(&self) -> Self {
        self.entries.clone().into()
    }
}

impl<T: ArenaEntry + fmt::Debug> fmt::Debug for IndexedArena<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.entries.fmt(f)
    }
}

impl<T: ArenaEntry + PartialEq> PartialEq for IndexedArena<T> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl<T: ArenaEntry + Eq> Eq for IndexedArena<T> {}

impl<T: ArenaEntry> Deref for IndexedArena<T> {
    type Target = Vec<T>;
    fn deref(&self) -> &Vec<T> {
        &self.entries
    }
}

impl<T: ArenaEntry> DerefMut for IndexedArena<T> {
    fn deref_mut(&mut self) -> &mut Vec<T> {
        self.indexed = 0;
        self.first.clear();
        &mut self.entries
    }
}

impl<'a, T: ArenaEntry> IntoIterator for &'a IndexedArena<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

impl<T: ArenaEntry> IntoIterator for IndexedArena<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;
    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter()
    }
}

impl<'a, T: ArenaEntry> IntoIterator for &'a mut IndexedArena<T> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.deref_mut().iter_mut()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{IntegerWidth, SqlType};

    #[test]
    fn lookup_tracks_edits_and_rollback_without_merging_duplicate_ids() {
        let a = SqlType::signed_integer(IntegerWidth::I32, false);
        let b = SqlType::signed_integer(IntegerWidth::I64, true);
        let mut arena = IndexedArena::from(vec![a.clone(), a.clone(), b.clone()]);
        assert_eq!(arena.position(&a), Some(0));
        assert_eq!(arena.position(&b), Some(2));
        arena.truncate(1);
        assert_eq!(arena.position(&a), Some(0));
        assert_eq!(arena.position(&b), None);
        arena.push(b.clone());
        assert_eq!(arena.position(&b), Some(1));
        arena[0] = b.clone();
        assert_eq!(arena.position(&b), Some(0));
        assert_eq!(arena.position(&a), None);
        assert_eq!(
            serde_json::to_value(arena).unwrap(),
            serde_json::json!([b, b])
        );
    }
}
