use error_stack::ResultExt;
use slab::Slab;

use crate::op::CqeEntry;
use crate::{Error, Result};

#[derive(Clone, Copy, Debug)]
pub(crate) struct SlabListIndex {
    begin: usize,
    end: usize,
}

impl Default for SlabListIndex {
    fn default() -> Self {
        Self {
            begin: usize::MAX,
            end: usize::MAX,
        }
    }
}

impl SlabListIndex {
    pub(crate) fn is_empty(&self) -> bool {
        self.end == usize::MAX
    }
}

pub(crate) struct SlabList<'a> {
    index: &'a mut SlabListIndex,
    slab: &'a mut Slab<CqeEntry>,
}

impl<'a> SlabList<'a> {
    pub(crate) fn new(index: &'a mut SlabListIndex, slab: &'a mut Slab<CqeEntry>) -> Self {
        Self { index, slab }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.index.begin == usize::MAX
    }

    pub(crate) fn insert(&mut self, mut item: CqeEntry) -> Result<usize> {
        item.next = usize::MAX;

        let index = self.slab.insert(item);
        let old = self.index.end;
        self.index.end = index;

        if self.index.begin == usize::MAX {
            self.index.begin = self.index.end;
        } else {
            // Append to the existing tail of the list.
            let item = self
                .slab
                .get_mut(old)
                .ok_or(Error::Internal)
                .attach("Invalid index")?;
            item.next = index;
        }

        Ok(index)
    }

    pub(crate) fn pop(&mut self) -> Option<CqeEntry> {
        if self.index.begin != usize::MAX {
            let entry = self.slab.remove(self.index.begin);
            self.index.begin = entry.next;
            if self.index.begin == usize::MAX {
                self.index.end = usize::MAX;
            }
            Some(entry)
        } else {
            None
        }
    }

    pub(crate) fn last_mut(&mut self) -> Option<&mut CqeEntry> {
        if self.index.end != usize::MAX {
            self.slab.get_mut(self.index.end)
        } else {
            None
        }
    }

    pub(crate) fn clear(&mut self) {
        while self.index.begin != usize::MAX {
            self.pop();
        }
    }
}
