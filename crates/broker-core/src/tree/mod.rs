//! Ordered topic routing and partial path resolution.

mod expr;
mod remove;
#[cfg(test)]
mod tests;

use std::{collections::BTreeMap, fmt};

/// An error returned when registering a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeError {
    /// The expression exceeds the limits or has invalid syntax.
    InvalidExpression,
    /// A route list already exists at the requested topic.
    DuplicateEntry,
    /// A table registration conflicts with a sibling topic.
    ProtocolError,
    /// An argument does not identify a known route or topic.
    InvalidArg,
}

impl TreeError {
    /// Returns the corresponding rbus error code.
    pub fn code(self) -> i32 {
        match self {
            Self::InvalidExpression => 12,
            Self::DuplicateEntry => 1001,
            Self::ProtocolError => 1003,
            Self::InvalidArg => 3,
        }
    }
}

impl fmt::Display for TreeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidExpression => "invalid expression",
            Self::DuplicateEntry => "duplicate entry",
            Self::ProtocolError => "protocol error",
            Self::InvalidArg => "invalid argument",
        })
    }
}

impl std::error::Error for TreeError {}

/// Which list of a node a [`ListRef`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListKind {
    Routes,
    Below,
}

/// A handle to one route list selected by a lookup. It resolves only while that
/// exact list still exists: not after its node was pruned (even if the slot was
/// reused) and not after an emptied route list was destroyed and recreated.
///
/// A handle is only meaningful for the tree that issued it. Passing it to another
/// `RoutingTree` is a logic error: node ids are assigned per tree, so it may resolve
/// to an unrelated list there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListRef {
    slot: usize,
    node_id: u64,
    kind: ListKind,
    list_id: u64,
}

struct Node<R> {
    id: u64,
    routes_id: u64,
    parent: Option<usize>,
    name: Vec<u8>,
    full_name: Vec<u8>,
    children: Vec<usize>,
    routes: Option<Vec<R>>,
    below: Option<Vec<R>>,
    is_table: bool,
}

/// An ordered routing tree mapping topic expressions to routes.
pub struct RoutingTree<R: Copy + Ord> {
    next_id: u64,
    nodes: Vec<Option<Node<R>>>,
    free: Vec<usize>,
    records: BTreeMap<R, Vec<usize>>,
}

impl<R: Copy + Ord> Default for RoutingTree<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R: Copy + Ord> RoutingTree<R> {
    /// Creates an empty routing tree.
    pub fn new() -> Self {
        Self {
            next_id: 1,
            nodes: vec![Some(Node {
                id: 0,
                routes_id: 0,
                parent: None,
                name: Vec::new(),
                full_name: Vec::new(),
                children: Vec::new(),
                routes: None,
                below: None,
                is_table: false,
            })],
            free: Vec::new(),
            records: BTreeMap::new(),
        }
    }

    // rbus src/rtmessage/rtRoutingTree.c:219
    fn child(&self, parent: usize, name: &[u8]) -> Option<(usize, bool)> {
        let node = self.nodes.get(parent)?.as_ref()?;
        for &index in &node.children {
            let child = self.nodes.get(index)?.as_ref()?;
            if child.name == name {
                return Some((index, false));
            }
            let brace = child.name.first() == Some(&b'{');
            if brace
                && name
                    .first()
                    .is_some_and(|b| b.is_ascii_digit() || *b == b'[' || *b == b'*')
            {
                return Some((index, false));
            }
            if brace || name.first() == Some(&b'{') {
                return Some((index, true));
            }
        }
        None
    }

    // rbus src/rtmessage/rtRoutingTree.c:59
    fn create_child(&mut self, parent: usize, name: &[u8]) -> usize {
        let parent_node = self.nodes[parent].as_mut().expect("live parent");
        let mut full_name = parent_node.full_name.clone();
        if parent != 0 {
            full_name.push(b'.');
        }
        full_name.extend_from_slice(name);
        if name.first() == Some(&b'{') {
            parent_node.is_table = true;
        }
        let node = Node {
            id: self.next_id,
            routes_id: 0,
            parent: Some(parent),
            name: name.to_vec(),
            full_name,
            children: Vec::new(),
            routes: None,
            below: None,
            is_table: false,
        };
        self.next_id += 1;
        let index = if let Some(index) = self.free.pop() {
            self.nodes[index] = Some(node);
            index
        } else {
            self.nodes.push(Some(node));
            self.nodes.len() - 1
        };
        self.nodes[parent]
            .as_mut()
            .expect("live parent")
            .children
            .push(index);
        index
    }

    /// Registers a route for an expression, optionally rejecting duplicates.
    ///
    /// An error other than `InvalidExpression` leaves a previously unknown route
    /// recorded, so `route_topics` returns `Some`. A caller abandoning a new
    /// registration must call `remove_route`, as rtrouted does.
    /// rbus src/rtmessage/rtRoutingTree.c:547; rbus src/rtmessage/rtrouted.c:434-440
    // rbus src/rtmessage/rtRoutingTree.c:525
    pub fn add(&mut self, expr: &[u8], route: R, err_on_dup: bool) -> Result<(), TreeError> {
        let expr = expr::c_str(expr);
        if !expr::validate(expr) {
            return Err(TreeError::InvalidExpression);
        }
        let tokens = expr::tokenize(expr).ok_or(TreeError::InvalidExpression)?;
        if tokens.is_empty() {
            return Ok(());
        }
        self.records.entry(route).or_default();
        let mut index = 0;
        let mut created = false;
        for token in tokens {
            match self.child(index, token) {
                Some((_, true)) => return Err(TreeError::ProtocolError),
                Some((child, false)) => {
                    index = child;
                    created = false;
                }
                None => {
                    index = self.create_child(index, token);
                    created = true;
                }
            }
        }
        let node = self.nodes[index].as_mut().expect("live topic");
        if err_on_dup && !created && node.routes.is_some() && expr != b"_RTROUTED.ADVISORY" {
            return Err(TreeError::DuplicateEntry);
        }
        if node.routes.is_none() {
            node.routes_id = self.next_id;
            self.next_id += 1;
        }
        node.routes.get_or_insert_with(Vec::new).push(route);
        // rbus src/rtmessage/rtRoutingTree.c:304
        let record = self.records.get_mut(&route).expect("recorded route");
        if !record.contains(&index) {
            record.push(index);
        }
        // rbus src/rtmessage/rtRoutingTree.c:324
        let mut ancestor = node.parent;
        while let Some(parent) = ancestor.filter(|&parent| parent != 0) {
            let node = self.nodes[parent].as_mut().expect("live ancestor");
            let below = node.below.get_or_insert_with(Vec::new);
            if !below.contains(&route) {
                below.push(route);
            }
            ancestor = node.parent;
        }
        Ok(())
    }

    fn walk(&self, input: &[u8]) -> Option<usize> {
        let tokens = expr::tokenize(input)?;
        if tokens.is_empty() {
            return None;
        }
        let mut index = 0;
        for token in tokens {
            index = self.child(index, token)?.0;
        }
        Some(index)
    }

    /// Finds the ordered routes for a topic or partial path.
    pub fn lookup(&self, topic: &[u8]) -> Option<&[R]> {
        self.list(self.lookup_list(topic)?)
    }

    /// Finds a handle to the route list selected for a topic or partial path.
    // rbus src/rtmessage/rtRoutingTree.c:586
    pub fn lookup_list(&self, topic: &[u8]) -> Option<ListRef> {
        let topic = expr::c_str(topic);
        let mut slot = self.walk(topic)?;
        let node = self.nodes.get(slot)?.as_ref()?;
        let kind = if topic.last() == Some(&b'.') {
            node.below.as_ref()?;
            ListKind::Below
        } else {
            if node.is_table {
                slot = self.child(slot, b"{i}")?.0;
            }
            self.nodes.get(slot)?.as_ref()?.routes.as_ref()?;
            ListKind::Routes
        };
        let node = self.nodes.get(slot)?.as_ref()?;
        Some(ListRef {
            slot,
            node_id: node.id,
            kind,
            list_id: if kind == ListKind::Routes {
                node.routes_id
            } else {
                0
            },
        })
    }

    /// Resolves a handle while the same route list still exists.
    pub fn list(&self, list: ListRef) -> Option<&[R]> {
        let node = self.nodes.get(list.slot)?.as_ref()?;
        if node.id != list.node_id {
            return None;
        }
        match list.kind {
            ListKind::Below => node.below.as_deref(),
            ListKind::Routes if node.routes_id == list.list_id => node.routes.as_deref(),
            ListKind::Routes => None,
        }
    }

    /// Returns the first assigned topic for each route below a path.
    // rbus src/rtmessage/rtRoutingTree.c:796
    pub fn resolve_partial(&self, path: &[u8]) -> Vec<&[u8]> {
        let Some(index) = self.walk(expr::c_str(path)) else {
            return Vec::new();
        };
        self.nodes[index]
            .as_ref()
            .and_then(|node| node.below.as_ref())
            .into_iter()
            .flatten()
            .filter_map(|route| self.records.get(route))
            .filter_map(|topics| topics.first())
            .filter_map(|&topic| {
                self.nodes
                    .get(topic)?
                    .as_ref()
                    .map(|node| node.full_name.as_slice())
            })
            .collect()
    }

    /// Returns the assigned topic names for a known route, in insertion order.
    // rbus src/rtmessage/rtRoutingTree.c:682
    pub fn route_topics(&self, route: R) -> Option<Vec<&[u8]>> {
        let topics = self.records.get(&route)?;
        Some(
            topics
                .iter()
                .filter_map(|&index| {
                    self.nodes
                        .get(index)?
                        .as_ref()
                        .map(|node| node.full_name.as_slice())
                })
                .collect(),
        )
    }
}
