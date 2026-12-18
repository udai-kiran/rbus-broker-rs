//! Broker state: clients, routes in registration order, and the routing tree (plan 3.4, G3).

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::api::{ClientId, Peer};
use crate::tree::{ListRef, RoutingTree, TreeError};

/// A never-reused route identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteId(
    /// The identifier value.
    pub u64,
);

/// The identifier reserved for the internal route.
pub const INTERNAL_ROUTE: RouteId = RouteId(0);
/// Topics of the internal route, in C's registration order.
pub const INTERNAL_TOPICS: [&[u8]; 6] = [
    b"_RTROUTED.INBOX.SUBSCRIBE",
    b"_RTROUTED.INBOX.QUERY",
    b"_registered_components",
    b"_enumerate_elements",
    b"_trace_origin_object",
    b"_RTROUTED.INBOX.DIAG",
];

/// The client and client-provided identifier owning a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Owner {
    /// The owning client.
    pub client: ClientId,
    /// The client's route identifier.
    pub route_id: u32,
}

/// A registered route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    /// The broker-assigned identifier.
    pub id: RouteId,
    /// The owner, or `None` for the internal route.
    pub owner: Option<Owner>,
    /// The registered expression, up to its first NUL byte.
    pub expression: Bytes,
}

/// A connected client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Client {
    /// The identifier used in logs.
    pub ident: String,
    /// The client's peer information.
    pub peer: Peer,
    /// The inbox, empty until registered.
    pub inbox: Bytes,
}

/// The broker's client table, ordered routes, and routing tree.
pub struct State {
    clients: BTreeMap<ClientId, Client>,
    // Sorted by RouteId: ids are assigned in increasing order and only appended (route() binary-searches).
    routes: Vec<Route>,
    tree: RoutingTree<RouteId>,
    next_route: u64,
}

impl Default for State {
    fn default() -> Self {
        Self::new()
    }
}

impl State {
    /// Creates state with the internal route registered first.
    pub fn new() -> Self {
        // rbus src/rtmessage/rtrouted.c:1966-1978
        let mut tree = RoutingTree::new();
        for topic in INTERNAL_TOPICS {
            let r = tree.add(topic, INTERNAL_ROUTE, false);
            debug_assert!(r.is_ok());
        }
        Self {
            clients: BTreeMap::new(),
            routes: vec![Route {
                id: INTERNAL_ROUTE,
                owner: None,
                expression: Bytes::from_static(b"_RTROUTED.>"),
            }],
            tree,
            next_route: 1,
        }
    }

    /// Adds a client unless its identifier is already present.
    pub fn add_client(&mut self, id: ClientId, ident: String, peer: Peer) -> bool {
        use std::collections::btree_map::Entry;
        if let Entry::Vacant(entry) = self.clients.entry(id) {
            entry.insert(Client {
                ident,
                peer,
                inbox: Bytes::new(),
            });
            true
        } else {
            false
        }
    }

    /// Returns a client by identifier.
    pub fn client(&self, id: ClientId) -> Option<&Client> {
        self.clients.get(&id)
    }

    /// Returns a mutable client by identifier.
    pub fn client_mut(&mut self, id: ClientId) -> Option<&mut Client> {
        self.clients.get_mut(&id)
    }

    /// Removes a client without removing its routes.
    pub fn remove_client(&mut self, id: ClientId) -> Option<Client> {
        self.clients.remove(&id)
    }

    /// Appends a route and registers its expression in the tree.
    pub fn add_route(
        &mut self,
        client: ClientId,
        route_id: u32,
        expression: &[u8],
    ) -> Result<RouteId, TreeError> {
        // rbus src/rtmessage/rtrouted.c:419-443
        let id = RouteId(self.next_route);
        self.next_route += 1;
        let end = expression
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(expression.len());
        self.routes.push(Route {
            id,
            owner: Some(Owner { client, route_id }),
            expression: Bytes::copy_from_slice(&expression[..end]),
        });
        if let Err(error) = self.tree.add(expression, id, false) {
            self.remove_route(id);
            return Err(error);
        }
        Ok(id)
    }

    /// Finds the first route owned by a client with the given client route ID.
    pub fn find_route(&self, client: ClientId, route_id: u32) -> Option<RouteId> {
        self.routes
            .iter()
            .find(|route| route.owner == Some(Owner { client, route_id }))
            .map(|route| route.id)
    }

    /// Returns a route by its broker-assigned identifier.
    pub fn route(&self, id: RouteId) -> Option<&Route> {
        self.routes
            .binary_search_by_key(&id, |r| r.id)
            .ok()
            .map(|i| &self.routes[i])
    }

    /// Returns routes in registration order.
    pub fn routes(&self) -> &[Route] {
        &self.routes
    }

    /// Adds an alias, rejecting duplicate registrations except advisory topics.
    pub fn add_alias(&mut self, id: RouteId, expression: &[u8]) -> Result<(), TreeError> {
        // rbus src/rtmessage/rtrouted.c:476-486
        self.tree.add(expression, id, true)
    }

    /// Removes a route and all of its tree registrations.
    pub fn remove_route(&mut self, id: RouteId) {
        // rbus src/rtmessage/rtrouted.c:488-497
        if let Ok(index) = self.routes.binary_search_by_key(&id, |r| r.id) {
            self.routes.remove(index);
        }
        self.tree.remove_route(id);
    }

    /// Removes one topic registration for a route.
    pub fn remove_alias(&mut self, id: RouteId, expression: &[u8]) -> Result<(), TreeError> {
        self.tree.remove_topic_route(expression, id)
    }

    /// Removes all routes belonging to a client in registration order.
    pub fn clear_client_routes(&mut self, client: ClientId) {
        // rbus src/rtmessage/rtrouted.c:499-513
        while let Some(id) = self
            .routes
            .iter()
            .find(|route| route.owner.is_some_and(|owner| owner.client == client))
            .map(|route| route.id)
        {
            self.remove_route(id);
        }
    }

    /// Looks up the ordered routes for a topic.
    pub fn lookup(&self, topic: &[u8]) -> Option<Vec<RouteId>> {
        self.tree.lookup(topic).map(<[_]>::to_vec)
    }

    /// Looks up a handle to a route list.
    pub fn lookup_list(&self, topic: &[u8]) -> Option<ListRef> {
        self.tree.lookup_list(topic)
    }

    /// Resolves a route list handle.
    pub fn list(&self, list: ListRef) -> Option<&[RouteId]> {
        self.tree.list(list)
    }

    /// Returns the routing tree for read-only inspection.
    pub fn tree(&self) -> &RoutingTree<RouteId> {
        &self.tree
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_stay_sorted_by_id() {
        fn check(state: &State, removed: &[RouteId]) {
            assert!(
                state
                    .routes()
                    .windows(2)
                    .all(|pair| pair[0].id < pair[1].id)
            );
            for route in state.routes() {
                assert_eq!(state.route(route.id), Some(route));
            }
            for &id in removed {
                assert!(state.route(id).is_none());
            }
            assert!(state.route(RouteId(u64::MAX)).is_none());
        }

        let mut state = State::new();
        let mut removed = Vec::new();
        check(&state, &removed);
        let first = state.add_route(ClientId(1), 9, b"A").unwrap();
        check(&state, &removed);
        let middle = state.add_route(ClientId(2), 2, b"B").unwrap();
        check(&state, &removed);
        state.add_route(ClientId(3), 7, b"C").unwrap();
        check(&state, &removed);
        let failed = RouteId(state.next_route);
        assert!(state.add_route(ClientId(1), 3, b"A..B").is_err());
        removed.push(failed);
        check(&state, &removed);
        state.remove_route(middle);
        removed.push(middle);
        check(&state, &removed);
        state.clear_client_routes(ClientId(1));
        removed.push(first);
        check(&state, &removed);
        state.add_route(ClientId(2), 11, b"D").unwrap();
        check(&state, &removed);
        state.add_route(ClientId(3), 1, b"E").unwrap();
        check(&state, &removed);
    }

    #[test]
    fn internal_route_on_six_topics() {
        let state = State::new();
        for topic in INTERNAL_TOPICS {
            assert_eq!(state.lookup(topic), Some(vec![INTERNAL_ROUTE]));
        }
        assert_eq!(
            state.routes()[0],
            Route {
                id: INTERNAL_ROUTE,
                owner: None,
                expression: Bytes::from_static(b"_RTROUTED.>")
            }
        );
        assert_eq!(
            state.tree().route_topics(INTERNAL_ROUTE),
            Some(INTERNAL_TOPICS.to_vec())
        );
    }

    #[test]
    fn s5_2_new_route_appended_in_order() {
        let mut state = State::new();
        let a = state.add_route(ClientId(1), 1, b"A").unwrap();
        let b = state.add_route(ClientId(2), 1, b"B").unwrap();
        assert!(a < b);
        assert_eq!(
            state.routes().iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![INTERNAL_ROUTE, a, b]
        );
    }

    #[test]
    fn s5_2_failed_route_is_removed_everywhere() {
        let mut state = State::new();
        assert_eq!(
            state.add_route(ClientId(1), 1, b"A..B"),
            Err(TreeError::InvalidExpression)
        );
        assert!(state.route(RouteId(1)).is_none());
        let a = state.add_route(ClientId(1), 2, b"T.{i}").unwrap();
        let failed = RouteId(a.0 + 1);
        assert_eq!(
            state.add_route(ClientId(1), 3, b"T.x"),
            Err(TreeError::ProtocolError)
        );
        assert!(state.route(failed).is_none());
        assert_eq!(state.tree().route_topics(failed), None);
        assert!(state.add_route(ClientId(1), 4, b"U").unwrap() > failed);
    }

    #[test]
    fn s5_2_empty_expression_route_kept_without_tree_entry() {
        let mut state = State::new();
        let id = state.add_route(ClientId(1), 7, b"").unwrap();
        assert!(state.route(id).is_some());
        assert_eq!(state.tree().route_topics(id), None);
        assert_eq!(state.find_route(ClientId(1), 7), Some(id));
        assert_eq!(state.add_alias(id, b""), Ok(()));
    }

    #[test]
    fn s5_2_find_route_is_owner_scoped() {
        let mut state = State::new();
        let a = state.add_route(ClientId(1), 5, b"A").unwrap();
        let b = state.add_route(ClientId(2), 5, b"B").unwrap();
        assert_eq!(state.find_route(ClientId(1), 5), Some(a));
        assert_eq!(state.find_route(ClientId(2), 5), Some(b));
        assert_eq!(state.find_route(ClientId(1), 6), None);
        assert_ne!(state.find_route(ClientId(1), 5), Some(INTERNAL_ROUTE));
    }

    #[test]
    fn s5_2_alias_duplicate_and_advisory_exempt() {
        let mut state = State::new();
        let a = state.add_route(ClientId(1), 1, b"X.Y").unwrap();
        assert_eq!(state.add_alias(a, b"X.Y"), Err(TreeError::DuplicateEntry));
        let b = state
            .add_route(ClientId(2), 2, b"_RTROUTED.ADVISORY")
            .unwrap();
        assert_eq!(state.add_alias(b, b"_RTROUTED.ADVISORY"), Ok(()));
        assert_eq!(state.lookup(b"_RTROUTED.ADVISORY"), Some(vec![b, b]));
    }

    #[test]
    fn s5_1_clear_client_routes_keeps_others_in_order() {
        let mut state = State::new();
        let r1 = state.add_route(ClientId(1), 1, b"A").unwrap();
        let r2 = state.add_route(ClientId(2), 2, b"B").unwrap();
        let r3 = state.add_route(ClientId(1), 3, b"C").unwrap();
        let r4 = state.add_route(ClientId(2), 4, b"D").unwrap();
        state.clear_client_routes(ClientId(1));
        assert_eq!(
            state.routes().iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![INTERNAL_ROUTE, r2, r4]
        );
        assert!(state.route(r1).is_none());
        assert!(state.route(r3).is_none());
        assert_eq!(state.lookup(b"A"), None);
        assert_eq!(state.lookup(b"C"), None);
    }

    #[test]
    fn s5_2_remove_alias_and_route() {
        let mut state = State::new();
        let id = state.add_route(ClientId(1), 1, b"A.B").unwrap();
        state.add_alias(id, b"A.C").unwrap();
        assert_eq!(state.remove_alias(id, b"A.C"), Ok(()));
        assert_eq!(state.lookup(b"A.C"), None);
        assert_eq!(state.remove_alias(id, b"A.Z"), Err(TreeError::InvalidArg));
        state.remove_route(id);
        assert_eq!(state.lookup(b"A.B"), None);
        assert_eq!(state.route(id), None);
    }

    #[test]
    fn client_table_basics() {
        let mut state = State::new();
        let id = ClientId(1);
        assert!(state.add_client(id, "first".into(), Peer::Unix { cred: None }));
        assert!(!state.add_client(id, "second".into(), Peer::Unix { cred: None }));
        assert_eq!(state.client(id).unwrap().ident, "first");
        state.client_mut(id).unwrap().inbox = Bytes::from_static(b"inbox");
        let route = state.add_route(id, 1, b"A").unwrap();
        assert_eq!(
            state.remove_client(id).unwrap().inbox,
            Bytes::from_static(b"inbox")
        );
        assert!(state.route(route).is_some());
    }
}
