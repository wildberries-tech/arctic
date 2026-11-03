use std::{cell::RefCell, ptr::NonNull, rc::Rc};

use crate::task::{Header, TaskRef};

#[derive(Default)]
pub(crate) struct List {
    head: Option<NonNull<Header>>,
    tail: Option<NonNull<Header>>,
}

impl List {
    pub(crate) fn head(&self) -> Option<NonNull<Header>> {
        self.head
    }

    pub(super) fn push(&mut self, header: NonNull<Header>) {
        let node = unsafe { header.as_ref() }.links();
        if node.prev.get().is_some() || node.next.get().is_some() {
            panic!("node is already linked");
        }

        match self.tail {
            Some(tail) => {
                unsafe { tail.as_ref() }.links().next.set(Some(header));
                node.prev.set(Some(tail));
            }
            None => self.head = Some(header),
        }
        self.tail = Some(header);
    }

    pub(super) fn remove(&mut self, node: NonNull<Header>) {
        let links = unsafe { node.as_ref() }.links();
        let prev = links.prev.take();
        let next = links.next.take();

        if let Some(prev) = prev {
            unsafe { prev.as_ref() }.links().next.set(next);
        } else {
            self.head = next;
        }

        if let Some(next) = next {
            unsafe { next.as_ref() }.links().prev.set(prev);
        } else {
            self.tail = prev;
        }
    }
}

pub(super) struct ListGuard {
    list: Rc<RefCell<List>>,
    node: TaskRef,
}

impl ListGuard {
    pub(super) fn new(list: Rc<RefCell<List>>, node: TaskRef) -> Self {
        Self { list, node }
    }
}

impl Drop for ListGuard {
    fn drop(&mut self) {
        let mut b = self.list.borrow_mut();
        b.remove(self.node.header);
    }
}
