//! Model-based property test for the routing tree.
//!
//! The reference model in this file is deliberately naive: a plain list of
//! `(full name, node)` entries with linear scans and recursions, written from
//! the behaviour pinned in `docs/PLAN.html` section 5.3, which ports
//! `rbus src/rtmessage/rtRoutingTree.c` (pinned at 4d7b2fd). It is not a copy
//! of the arena in `crates/broker-core/src/tree`:
//! no node indices, no free list, no `Vec<Option<Node>>`.
//!
//! The generator deliberately leaves out the history-dependent lookups that
//! `docs/PLAN.html` sections 5.3 and 10 pin with
//! named unit tests:
//!
//! * a fixed schema: a table parent only ever has a `{i}` child and a plain
//!   parent never has a brace child, so the child search (insertion order,
//!   first hit wins) never has
//!   two candidates and the brace fallback never fires;
//! * no empty tokens;
//! * lookups under a table use digits, `[x]`, `*` or `{i}`.
//!
//! Every operation's return value is compared with the model after every
//! step, and after every step the complete observable state (lookup,
//! resolve_partial and route_topics over the whole input family) is compared
//! as well.

#![forbid(unsafe_code)]

use std::fmt;

use proptest::collection::vec as prop_vec;
use proptest::prelude::*;
use proptest::prop_oneof;
use proptest::test_runner::{Config as RunnerConfig, TestCaseError, TestRunner};
use rbus_broker_core::tree::{RoutingTree, TreeError};

// -------------------------------------------------------------------------
// Generator shape: the fixed schema and the input families.
// -------------------------------------------------------------------------

/// Route identifiers, used as the `R` of `RoutingTree<R>`.
const ROUTES: u8 = 8;

/// The only expressions ever added: the fixed schema. A table parent (`Dev.A.P`,
/// `Dev.E`, `Dev.X.Y`) only ever gets its `{i}` child, and a plain parent never
/// gets a brace child, so the child search never has two candidates.
const SCHEMA: &[&[u8]] = &[
    b"Top",
    b"Dev",
    b"Dev.A",
    b"Dev.A.B",
    b"Dev.A.B.C",
    b"Dev.A.D",
    b"Dev.A.P.{i}",
    b"Dev.A.P.{i}.R",
    b"Dev.E.{i}",
    b"Dev.E.{i}.F",
    b"Dev.E.{i}.G",
    b"Dev.X",
    b"Dev.X.Y.{i}",
    b"Dev.X.Y.{i}.Z",
];

/// Instance-shaped tokens a lookup may use under a table: the child search's
/// second branch matches each of these to the `{i}` child.
const INSTANCES: &[&[u8]] = &[b"0", b"42", b"[x]", b"*"];

/// Tokens that match nothing; only ever placed under plain parents.
const MISSES: &[&[u8]] = &[b"Q", b"Nope"];

/// The schema's table parents: paths whose only child is `{i}`.
const TABLE_PARENTS: &[&[u8]] = &[b"Dev.A.P", b"Dev.E", b"Dev.X.Y"];

/// The portion of an input visible to a C string consumer (every input is cut
/// at its first NUL).
fn c_str(input: &[u8]) -> &[u8] {
    input.split(|&byte| byte == 0).next().unwrap_or_default()
}

/// Validation: the expression limits, checked independently of tokenization.
fn validate(expr: &[u8]) -> bool {
    expr.len() <= 512
        && expr.iter().filter(|&&byte| byte == b'.').count() <= 32
        && !expr.windows(2).any(|pair| pair == b"..")
}

/// Tokenization: split on '.'; a trailing '.' yields no token; at most 32
/// tokens; each token costs its length plus one.
fn tokenize(expr: &[u8]) -> Option<Vec<&[u8]>> {
    let mut tokens = Vec::new();
    let mut storage = 0;
    let mut remaining = expr;
    while !remaining.is_empty() {
        let end = remaining
            .iter()
            .position(|&byte| byte == b'.')
            .unwrap_or(remaining.len());
        let token = &remaining[..end];
        storage += token.len() + 1;
        if tokens.len() == 32 || storage > 512 {
            return None;
        }
        tokens.push(token);
        remaining = remaining.get(end + 1..).unwrap_or_default();
    }
    Some(tokens)
}

/// The full name of the child of `parent` called `name`; the root is empty.
fn join(parent: &[u8], name: &[u8]) -> Vec<u8> {
    let mut full = parent.to_vec();
    if !parent.is_empty() {
        full.push(b'.');
    }
    full.extend_from_slice(name);
    full
}

/// The full name of a node's parent; the root's parent is the empty name.
fn parent_of(full: &[u8]) -> Vec<u8> {
    match full.iter().rposition(|&byte| byte == b'.') {
        Some(index) => full[..index].to_vec(),
        None => Vec::new(),
    }
}

/// Joins tokens with '.'.
fn join_tokens(tokens: &[Vec<u8>]) -> Vec<u8> {
    let mut full = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if index > 0 {
            full.push(b'.');
        }
        full.extend_from_slice(token);
    }
    full
}

/// Splits into tokens without the tokenizer's bookkeeping.
fn tokens_of(expr: &[u8]) -> Vec<Vec<u8>> {
    expr.split(|&byte| byte == b'.')
        .map(<[u8]>::to_vec)
        .collect()
}

/// Whether the path is one of the schema's table parents.
fn is_table_parent(full: &[u8]) -> bool {
    TABLE_PARENTS.contains(&full)
}

/// Builds the query family: schema paths and prefixes, instance substitutions
/// at table positions, misses under plain parents, a few NUL cuts and
/// trailing-dot forms. Nothing here produces an empty token.
fn build_family() -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let push = |out: &mut Vec<Vec<u8>>, string: Vec<u8>| {
        if !out.contains(&string) {
            out.push(string);
        }
    };

    let schemas: Vec<Vec<Vec<u8>>> = SCHEMA.iter().map(|expr| tokens_of(expr)).collect();

    // Every schema expression and each of its non-empty prefixes.
    for tokens in &schemas {
        for length in 1..=tokens.len() {
            push(&mut out, join_tokens(&tokens[..length]));
        }
    }

    // Table positions: an instance token standing in for `{i}`, as a full
    // path and truncated at the table node; then walk through the instance
    // node and miss.
    for tokens in &schemas {
        for index in 0..tokens.len() {
            if tokens[index] != b"{i}" {
                continue;
            }
            for value in INSTANCES {
                let mut substituted = tokens.clone();
                substituted[index] = value.to_vec();
                let full = join_tokens(&substituted);
                let truncated = join_tokens(&substituted[..=index]);
                push(&mut out, full);
                push(&mut out, truncated.clone());
                for miss in MISSES {
                    push(&mut out, join(&truncated, miss));
                }
            }
        }
    }

    // Misses at every position whose parent is plain (a token under a table
    // parent may only be an instance token), and after every schema path
    // whose end node is plain.
    for tokens in &schemas {
        for index in 0..tokens.len() {
            let parent = join_tokens(&tokens[..index]);
            if is_table_parent(&parent) {
                continue;
            }
            for miss in MISSES {
                push(&mut out, join(&parent, miss));
            }
        }
        let full = join_tokens(tokens);
        if !is_table_parent(&full) {
            for miss in MISSES {
                push(&mut out, join(&full, miss));
            }
        }
    }

    // A few NUL cuts: visible inputs are cut at the first NUL.
    for seed in [
        b"Top".as_slice(),
        b"Dev",
        b"Dev.A.B",
        b"Dev.E.0",
        b"Dev.E.{i}.F",
    ] {
        if !out.iter().any(|string| string.as_slice() == seed) {
            continue;
        }
        for suffix in [&b"\0junk"[..], b".\0junk", b"\0junk."] {
            let mut cut = seed.to_vec();
            cut.extend_from_slice(suffix);
            push(&mut out, cut);
        }
    }

    // Trailing-dot forms (a trailing '.' yields no token and selects the
    // routes below the node).
    let bases = out.clone();
    for base in bases {
        let mut dotted = base;
        dotted.push(b'.');
        push(&mut out, dotted);
    }

    out
}

// -------------------------------------------------------------------------
// The naive reference model, written from docs/PLAN.html section 5.3.
// -------------------------------------------------------------------------

/// One model node, keyed by its full name in [`Model::nodes`].
#[derive(Debug, Clone)]
struct ModelNode {
    /// The last token of the full name (the child search and the `is_table`
    /// flag).
    name: Vec<u8>,
    /// Child names in insertion order (first hit wins).
    children: Vec<Vec<u8>>,
    /// The route list; `Some(empty)` differs from `None` (an emptied list is
    /// retained).
    routes: Option<Vec<u8>>,
    /// The routes strictly below; created on first use.
    below: Option<Vec<u8>>,
    /// Set when a `{` child is created (that child makes the parent a table).
    is_table: bool,
}

/// The reference model: a list of `(full name, node)` plus, per route, the
/// ordered list of full names it is assigned to. `None` and `Some(empty)` are
/// kept apart everywhere, and every list is insertion-ordered.
#[derive(Debug, Default)]
struct Model {
    nodes: Vec<(Vec<u8>, ModelNode)>,
    records: Vec<(u8, Vec<Vec<u8>>)>,
}

impl Model {
    fn new() -> Self {
        Self {
            nodes: vec![(
                Vec::new(),
                ModelNode {
                    name: Vec::new(),
                    children: Vec::new(),
                    routes: None,
                    below: None,
                    is_table: false,
                },
            )],
            records: Vec::new(),
        }
    }

    fn position(&self, full: &[u8]) -> Option<usize> {
        self.nodes
            .iter()
            .position(|(name, _)| name.as_slice() == full)
    }

    fn get(&self, full: &[u8]) -> Option<&ModelNode> {
        self.nodes
            .iter()
            .find(|(name, _)| name.as_slice() == full)
            .map(|(_, node)| node)
    }

    fn get_mut(&mut self, full: &[u8]) -> Option<&mut ModelNode> {
        self.nodes
            .iter_mut()
            .find(|(name, _)| name.as_slice() == full)
            .map(|(_, node)| node)
    }

    /// Child search: search the children in insertion order; the first hit
    /// wins: exact name, else a `{` child for an instance-shaped token, else a
    /// brace mismatch (an error on add). `else continue` moves to the next
    /// child.
    fn child(&self, parent: &[u8], name: &[u8]) -> Option<(Vec<u8>, bool)> {
        let node = self.get(parent)?;
        node.children.iter().find_map(|child_name| {
            let full = join(parent, child_name);
            if child_name.as_slice() == name {
                return Some((full, false));
            }
            let brace = child_name.first() == Some(&b'{');
            if brace
                && name
                    .first()
                    .is_some_and(|byte| byte.is_ascii_digit() || *byte == b'[' || *byte == b'*')
            {
                return Some((full, false));
            }
            if brace || name.first() == Some(&b'{') {
                return Some((full, true));
            }
            None
        })
    }

    /// Creating a `{` child sets the parent's table flag.
    fn create_child(&mut self, parent: &[u8], name: &[u8]) -> Vec<u8> {
        let full = join(parent, name);
        self.nodes.push((
            full.clone(),
            ModelNode {
                name: name.to_vec(),
                children: Vec::new(),
                routes: None,
                below: None,
                is_table: false,
            },
        ));
        let node = self.get_mut(parent).expect("live parent");
        if name.first() == Some(&b'{') {
            node.is_table = true;
        }
        node.children.push(name.to_vec());
        full
    }

    /// Deletes one node and detaches it from its parent.
    fn delete_node(&mut self, full: &[u8]) {
        let parent = parent_of(full);
        let name = match full.iter().rposition(|&byte| byte == b'.') {
            Some(index) => full[index + 1..].to_vec(),
            None => full.to_vec(),
        };
        self.nodes.retain(|(node, _)| node.as_slice() != full);
        if let Some(parent) = self.get_mut(&parent) {
            parent.children.retain(|child| *child != name);
        }
    }

    /// The add sequence: record, walk, duplicate check, then the three lists.
    fn add(&mut self, expr: &[u8], route: u8, err_on_dup: bool) -> Result<(), TreeError> {
        let expr = c_str(expr);
        if !validate(expr) {
            return Err(TreeError::InvalidExpression);
        }
        let Some(tokens) = tokenize(expr) else {
            return Err(TreeError::InvalidExpression);
        };
        if tokens.is_empty() {
            return Ok(());
        }
        // The route is recorded before the walk and stays recorded
        // even if the walk fails.
        if !self.records.iter().any(|(known, _)| *known == route) {
            self.records.push((route, Vec::new()));
        }
        let mut current = Vec::new();
        let mut created = false;
        for token in &tokens {
            match self.child(&current, token) {
                Some((_, true)) => return Err(TreeError::ProtocolError),
                Some((full, false)) => {
                    current = full;
                    created = false;
                }
                None => {
                    current = self.create_child(&current, token);
                    created = true;
                }
            }
        }
        // Duplicate check: err_on_dup rejects a push onto a node whose route
        // list already exists.
        if err_on_dup
            && !created
            && self.get(&current).is_some_and(|node| node.routes.is_some())
            && expr != b"_RTROUTED.ADVISORY".as_slice()
        {
            return Err(TreeError::DuplicateEntry);
        }
        // The route list takes every push, the other lists once.
        if let Some(node) = self.get_mut(&current) {
            node.routes.get_or_insert_with(Vec::new).push(route);
        }
        if let Some((_, topics)) = self.records.iter_mut().find(|(known, _)| *known == route) {
            if !topics.contains(&current) {
                topics.push(current.clone());
            }
        }
        let mut ancestor = parent_of(&current);
        while !ancestor.is_empty() {
            if let Some(node) = self.get_mut(&ancestor) {
                let below = node.below.get_or_insert_with(Vec::new);
                if !below.contains(&route) {
                    below.push(route);
                }
            }
            ancestor = parent_of(&ancestor);
        }
        Ok(())
    }

    /// The lookup walk: the tokenizer's limits only, no validation, and the
    /// brace fallback still enters the matched child.
    fn walk(&self, input: &[u8]) -> Option<Vec<u8>> {
        let tokens = tokenize(input)?;
        if tokens.is_empty() {
            return None;
        }
        let mut current = Vec::new();
        for token in &tokens {
            current = self.child(&current, token)?.0;
        }
        Some(current)
    }

    /// Lookup: `None` is "no list" (C NULL), `Some(empty)` is an empty list.
    fn lookup(&self, topic: &[u8]) -> Option<Vec<u8>> {
        let topic = c_str(topic);
        let current = self.walk(topic)?;
        let node = self.get(&current)?;
        if topic.last() == Some(&b'.') {
            node.below.clone()
        } else if node.is_table {
            let (curly, _) = self.child(&current, b"{i}")?;
            self.get(&curly)?.routes.clone()
        } else {
            node.routes.clone()
        }
    }

    /// Resolve partial: the first assigned topic of every route below the
    /// path.
    fn resolve_partial(&self, path: &[u8]) -> Vec<Vec<u8>> {
        let Some(current) = self.walk(c_str(path)) else {
            return Vec::new();
        };
        let Some(below) = self.get(&current).and_then(|node| node.below.as_ref()) else {
            return Vec::new();
        };
        below
            .iter()
            .filter_map(|route| {
                let (_, topics) = self.records.iter().find(|(known, _)| known == route)?;
                let first = topics.first()?;
                // The first assigned node must still exist.
                self.position(first)?;
                Some(first.clone())
            })
            .collect()
    }

    /// The route's assigned topics in insertion order, or `None` for an
    /// unknown route.
    fn route_topics(&self, route: u8) -> Option<Vec<Vec<u8>>> {
        let (_, topics) = self.records.iter().find(|(known, _)| *known == route)?;
        Some(topics.clone())
    }

    /// Whole-route removal: forget the route everywhere and delete dead
    /// nodes bottom-up. Every copy of the route leaves every list: the D15
    /// divergence (docs/PLAN.html section 6, row D15), where C removes only
    /// the first copy (rbus src/rtmessage/rtRoutingTree.c:384).
    fn remove_route(&mut self, route: u8) {
        let Some(record) = self.records.iter().position(|(known, _)| *known == route) else {
            return;
        };
        for (_, node) in self.nodes.iter_mut() {
            if let Some(routes) = &mut node.routes {
                routes.retain(|known| *known != route);
            }
            if let Some(below) = &mut node.below {
                below.retain(|known| *known != route);
            }
        }
        // A node dies when it has no children and no routes (`None` or empty);
        // `below` and `is_table` do not keep it alive. The root never dies.
        while let Some(doomed) = self
            .nodes
            .iter()
            .find(|(full, node)| {
                !full.is_empty()
                    && node.children.is_empty()
                    && node.routes.as_ref().is_none_or(Vec::is_empty)
            })
            .map(|(full, _)| full.clone())
        {
            self.delete_node(&doomed);
        }
        self.records.remove(record);
    }

    /// Alias removal: remove the route's assignment to one exact topic
    /// expression.
    fn remove_topic_route(&mut self, expr: &[u8], route: u8) -> Result<(), TreeError> {
        let expr = c_str(expr);
        let expr = expr.strip_suffix(b".").unwrap_or(expr);
        let Some((_, topics)) = self.records.iter_mut().find(|(known, _)| *known == route) else {
            return Err(TreeError::InvalidArg);
        };
        let Some(position) = topics.iter().position(|full| full.as_slice() == expr) else {
            return Err(TreeError::InvalidArg);
        };
        let target = topics.remove(position);
        // Every copy leaves the node's route list; empty becomes `None`.
        if let Some(node) = self.get_mut(&target) {
            if let Some(routes) = node.routes.as_mut() {
                routes.retain(|known| *known != route);
            }
            if node.routes.as_ref().is_some_and(Vec::is_empty) {
                node.routes = None;
            }
        }
        // removeUnusedAncestorRoutes: walking up from the parent, stop as
        // soon as a direct child still holds the route; otherwise the route
        // leaves this node's `below`.
        let mut ancestor = parent_of(&target);
        while !ancestor.is_empty() {
            let children = self
                .get(&ancestor)
                .map(|node| node.children.clone())
                .unwrap_or_default();
            let held = children.iter().any(|child_name| {
                self.get(&join(&ancestor, child_name)).is_some_and(|child| {
                    child
                        .routes
                        .as_ref()
                        .is_some_and(|routes| routes.contains(&route))
                        || child
                            .below
                            .as_ref()
                            .is_some_and(|below| below.contains(&route))
                })
            });
            if held {
                break;
            }
            if let Some(node) = self.get_mut(&ancestor) {
                if let Some(below) = node.below.as_mut() {
                    below.retain(|known| *known != route);
                }
            }
            ancestor = parent_of(&ancestor);
        }
        // Prune upward from the removed node while it is non-root with no
        // children and no routes; pruning a `{` node clears the table flag.
        let mut current = target;
        while !current.is_empty() {
            let Some(node) = self.get(&current) else {
                break;
            };
            if !node.children.is_empty() || node.routes.as_ref().is_some_and(|r| !r.is_empty()) {
                break;
            }
            let is_table_child = node.name.first() == Some(&b'{');
            let parent = parent_of(&current);
            self.delete_node(&current);
            if is_table_child {
                if let Some(parent) = self.get_mut(&parent) {
                    parent.is_table = false;
                }
            }
            current = parent;
        }
        Ok(())
    }
}

// -------------------------------------------------------------------------
// Operations and the driver.
// -------------------------------------------------------------------------

/// Which expression a query or removal uses: a [`ExprSel::Schema`] expression
/// is one of the assignable full names, plain or with a trailing dot; a
/// [`ExprSel::Family`] expression is any string from the query family; an
/// [`ExprSel::Owned`] expression is one some route is currently assigned to
/// (the rtrouted shape for a removal), with the owning route as a hint.
#[derive(Debug, Clone)]
enum ExprSel {
    Schema { index: usize, dot: bool },
    Family { index: usize },
    Owned { pick: usize, dot: bool },
}

/// Resolves the expression and, for [`ExprSel::Owned`], its owning route.
/// `None` means the generator's precondition (an assigned pair) is not met
/// and the step is skipped.
fn expr_of(sel: &ExprSel, family: &[Vec<u8>], assigned: &[(u8, Vec<u8>)]) -> Option<(u8, Vec<u8>)> {
    match sel {
        ExprSel::Schema { index, dot } => {
            let mut expr = SCHEMA[*index % SCHEMA.len()].to_vec();
            if *dot {
                expr.push(b'.');
            }
            Some((0, expr))
        }
        ExprSel::Family { index } => Some((0, family[*index % family.len()].clone())),
        ExprSel::Owned { pick, dot } => {
            if assigned.is_empty() {
                return None;
            }
            let (route, expr) = &assigned[pick % assigned.len()];
            let mut expr = expr.clone();
            if *dot {
                expr.push(b'.');
            }
            Some((*route, expr))
        }
    }
}

/// One generated step. Add operations pick a route by `pick` among those the
/// shape allows (`err_on_dup=false` only for a route not yet live, an alias
/// only for a live route), so both sides always see the same rtrouted-shaped
/// call sequence.
#[derive(Debug, Clone)]
enum Op {
    /// `add(expr, route, false)` for a route not yet live; on error
    /// `remove_route(route)`.
    AddRoute { schema: usize, pick: usize },
    /// `add(expr, route, true)` for a live route.
    AddAlias { schema: usize, pick: usize },
    /// `remove_route(route)`.
    RemoveRoute { route: u8 },
    /// `remove_topic_route(expr, route)`; `dot2` appends a second trailing
    /// dot (only one is stripped). The route is picked among the live ones,
    /// as rtrouted removes a topic route it previously added.
    RemoveTopicRoute {
        sel: ExprSel,
        pick: usize,
        dot2: bool,
    },
    /// `lookup(topic)`, plain or trailing-dot.
    Lookup { sel: ExprSel },
    /// `resolve_partial(path)`.
    ResolvePartial { sel: ExprSel },
    /// `route_topics(route)`.
    RouteTopics { route: u8 },
}

fn expr_sel_strategy(family_len: usize) -> impl Strategy<Value = ExprSel> {
    prop_oneof![
        2 => (0..SCHEMA.len(), any::<bool>())
            .prop_map(|(index, dot)| ExprSel::Schema { index, dot }),
        1 => (0..family_len).prop_map(|index| ExprSel::Family { index }),
        3 => (0usize..8, any::<bool>())
            .prop_map(|(pick, dot)| ExprSel::Owned { pick, dot }),
    ]
}

fn op_strategy(family_len: usize) -> impl Strategy<Value = Op> {
    let route = 0u8..ROUTES;
    let pick = 0usize..8;
    prop_oneof![
        3 => (0..SCHEMA.len(), pick.clone())
            .prop_map(|(schema, pick)| Op::AddRoute { schema, pick }),
        2 => (0..SCHEMA.len(), pick.clone())
            .prop_map(|(schema, pick)| Op::AddAlias { schema, pick }),
        1 => route.clone().prop_map(|route| Op::RemoveRoute { route }),
        3 => (expr_sel_strategy(family_len), pick.clone(), (0u8..4).prop_map(|raw| raw == 0))
            .prop_map(|(sel, pick, dot2)| Op::RemoveTopicRoute { sel, pick, dot2 }),
        3 => expr_sel_strategy(family_len).prop_map(|sel| Op::Lookup { sel }),
        1 => expr_sel_strategy(family_len).prop_map(|sel| Op::ResolvePartial { sel }),
        1 => route.prop_map(|route| Op::RouteTopics { route }),
    ]
}

/// Byte strings printed readably in failure messages.
#[derive(PartialEq, Eq)]
struct Names<'a>(Vec<&'a [u8]>);

impl fmt::Debug for Names<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<String> = self
            .0
            .iter()
            .map(|name| format!("\"{}\"", String::from_utf8_lossy(name)))
            .collect();
        f.debug_list().entries(names.iter()).finish()
    }
}

fn names(values: &[Vec<u8>]) -> Names<'_> {
    Names(values.iter().map(Vec::as_slice).collect())
}

fn cmp<T: PartialEq + fmt::Debug>(what: &str, model: &T, tree: &T) -> Result<(), String> {
    if model == tree {
        Ok(())
    } else {
        Err(format!(
            "{what}: model (expected) = {model:?}, tree (actual) = {tree:?}"
        ))
    }
}

fn cmp_names(what: &str, model: &[Vec<u8>], tree: &[Vec<u8>]) -> Result<(), String> {
    cmp(what, &names(model), &names(tree))
}

/// Runs one operation on both sides and compares its return value.
fn apply(
    op: &Op,
    tree: &mut RoutingTree<u8>,
    model: &mut Model,
    live: &mut [bool],
    assigned: &mut Vec<(u8, Vec<u8>)>,
    family: &[Vec<u8>],
) -> Result<String, String> {
    match op {
        Op::AddRoute { schema, pick } => {
            let candidates: Vec<u8> = (0..ROUTES).filter(|r| !live[*r as usize]).collect();
            if candidates.is_empty() {
                return Ok("add-route skipped (every route live)".to_string());
            }
            let route = candidates[pick % candidates.len()];
            let expr = SCHEMA[*schema % SCHEMA.len()];
            let tree_result = tree.add(expr, route, false);
            let model_result = model.add(expr, route, false);
            cmp("add(., false)", &model_result, &tree_result)?;
            if tree_result.is_err() {
                tree.remove_route(route);
                model.remove_route(route);
                live[route as usize] = false;
                assigned.retain(|(known, _)| *known != route);
            } else {
                live[route as usize] = true;
                assigned.push((route, expr.to_vec()));
            }
            Ok(format!(
                "add-route {route} \"{}\" -> {tree_result:?}",
                String::from_utf8_lossy(expr)
            ))
        }
        Op::AddAlias { schema, pick } => {
            let candidates: Vec<u8> = (0..ROUTES).filter(|r| live[*r as usize]).collect();
            if candidates.is_empty() {
                return Ok("add-alias skipped (no live route)".to_string());
            }
            let route = candidates[pick % candidates.len()];
            let expr = SCHEMA[*schema % SCHEMA.len()];
            let tree_result = tree.add(expr, route, true);
            let model_result = model.add(expr, route, true);
            cmp("add(., true)", &model_result, &tree_result)?;
            if tree_result.is_ok() {
                assigned.push((route, expr.to_vec()));
            }
            Ok(format!(
                "add-alias {route} \"{}\" -> {tree_result:?}",
                String::from_utf8_lossy(expr)
            ))
        }
        Op::RemoveRoute { route } => {
            let route = *route % ROUTES;
            let was_live = live[route as usize];
            tree.remove_route(route);
            model.remove_route(route);
            live[route as usize] = false;
            assigned.retain(|(known, _)| *known != route);
            Ok(format!("remove-route {route} (was live: {was_live})"))
        }
        Op::RemoveTopicRoute { sel, pick, dot2 } => {
            let owned = matches!(sel, ExprSel::Owned { .. });
            let Some((hint, mut input)) = expr_of(sel, family, assigned) else {
                return Ok("remove-topic-route skipped (no assigned pair)".to_string());
            };
            let route = if owned {
                hint
            } else {
                let live_routes: Vec<u8> = (0..ROUTES).filter(|r| live[*r as usize]).collect();
                let candidates = if live_routes.is_empty() {
                    (0..ROUTES).collect::<Vec<u8>>()
                } else {
                    live_routes
                };
                candidates[pick % candidates.len()]
            };
            if *dot2 {
                input.extend_from_slice(b"..");
            }
            let tree_result = tree.remove_topic_route(&input, route);
            let model_result = model.remove_topic_route(&input, route);
            cmp("remove-topic-route", &model_result, &tree_result)?;
            if tree_result.is_ok() {
                let matched = c_str(&input).strip_suffix(b".").unwrap_or(c_str(&input));
                assigned.retain(|(known, name)| !(*known == route && name.as_slice() == matched));
            }
            Ok(format!(
                "remove-topic-route {route} \"{}\" -> {tree_result:?}",
                String::from_utf8_lossy(&input)
            ))
        }
        Op::Lookup { sel } => {
            let Some((_, topic)) = expr_of(sel, family, assigned) else {
                return Ok("lookup skipped (no assigned pair)".to_string());
            };
            let topic = topic.as_slice();
            let tree_result = tree.lookup(topic).map(<[u8]>::to_vec);
            cmp(
                "lookup_list",
                &tree_result,
                &tree
                    .lookup_list(topic)
                    .and_then(|r| tree.list(r))
                    .map(<[u8]>::to_vec),
            )?;
            let model_result = model.lookup(topic);
            cmp("lookup", &model_result, &tree_result)?;
            Ok(format!(
                "lookup \"{}\" -> {model_result:?}",
                String::from_utf8_lossy(topic)
            ))
        }
        Op::ResolvePartial { sel } => {
            let Some((_, path)) = expr_of(sel, family, assigned) else {
                return Ok("resolve_partial skipped (no assigned pair)".to_string());
            };
            let path = path.as_slice();
            let tree_result: Vec<Vec<u8>> = tree
                .resolve_partial(path)
                .into_iter()
                .map(<[u8]>::to_vec)
                .collect();
            let model_result = model.resolve_partial(path);
            cmp_names("resolve_partial", &model_result, &tree_result)?;
            Ok(format!(
                "resolve_partial \"{}\" -> {:?}",
                String::from_utf8_lossy(path),
                names(&tree_result)
            ))
        }
        Op::RouteTopics { route } => {
            let route = *route % ROUTES;
            let tree_result = tree
                .route_topics(route)
                .map(|topics| topics.into_iter().map(<[u8]>::to_vec).collect::<Vec<_>>());
            let model_result = model.route_topics(route);
            match (&model_result, &tree_result) {
                (Some(model), Some(tree)) => cmp_names("route_topics", model, tree)?,
                _ => cmp("route_topics", &model_result, &tree_result)?,
            }
            Ok(format!("route_topics {route} -> {model_result:?}"))
        }
    }
}

/// Compares the complete observable state after a step: every query over the
/// whole family, and every route's topics.
fn check_probes(
    step: usize,
    tree: &RoutingTree<u8>,
    model: &Model,
    family: &[Vec<u8>],
) -> Result<(), String> {
    let context = || format!("step {step}: probe sweep diverged");
    for topic in family {
        let tree_result = tree.lookup(topic).map(<[u8]>::to_vec);
        let list_result = tree
            .lookup_list(topic)
            .and_then(|r| tree.list(r))
            .map(<[u8]>::to_vec);
        if list_result != tree_result {
            return Err(format!(
                "{}: lookup_list \"{}\": lookup = {tree_result:?}, list = {list_result:?}",
                context(),
                String::from_utf8_lossy(topic)
            ));
        }
        let model_result = model.lookup(topic);
        if model_result != tree_result {
            return Err(format!(
                "{}: lookup \"{}\": model = {model_result:?}, tree = {tree_result:?}",
                context(),
                String::from_utf8_lossy(topic)
            ));
        }
        let tree_result: Vec<Vec<u8>> = tree
            .resolve_partial(topic)
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect();
        let model_result = model.resolve_partial(topic);
        if model_result != tree_result {
            return Err(format!(
                "{}: resolve_partial \"{}\": model = {:?}, tree = {:?}",
                context(),
                String::from_utf8_lossy(topic),
                names(&model_result),
                names(&tree_result)
            ));
        }
    }
    for route in 0..ROUTES {
        let tree_result = tree
            .route_topics(route)
            .map(|topics| topics.into_iter().map(<[u8]>::to_vec).collect::<Vec<_>>());
        let model_result = model.route_topics(route);
        if model_result != tree_result {
            return Err(format!(
                "{}: route_topics {route}: model = {model_result:?}, tree = {tree_result:?}",
                context()
            ));
        }
    }
    Ok(())
}

/// Runs one generated sequence on both sides.
fn run_case(ops: &[Op], family: &[Vec<u8>]) -> Result<(), String> {
    let mut tree = RoutingTree::<u8>::new();
    let mut model = Model::new();
    let mut live = [false; ROUTES as usize];
    let mut assigned: Vec<(u8, Vec<u8>)> = Vec::new();
    let mut history: Vec<String> = Vec::new();
    for (step, op) in ops.iter().enumerate() {
        let described = apply(op, &mut tree, &mut model, &mut live, &mut assigned, family)
            .map_err(|error| format!("{error}\nrecent steps:\n{}", history.join("\n")))?;
        history.push(format!("  {step}: {described}"));
        if history.len() > 12 {
            history.remove(0);
        }
        check_probes(step, &tree, &model, family)
            .map_err(|error| format!("{error}\nrecent steps:\n{}", history.join("\n")))?;
    }
    Ok(())
}

#[test]
fn routing_tree_matches_naive_reference_model() {
    let family = build_family();
    let config = RunnerConfig {
        cases: 512,
        ..RunnerConfig::default()
    };
    let mut runner = TestRunner::new(config);
    runner
        .run(&prop_vec(op_strategy(family.len()), 1..=48), |ops| {
            run_case(&ops, &family).map_err(|error| TestCaseError::Fail(error.into()))
        })
        .expect("RoutingTree diverged from the naive reference model");
}
