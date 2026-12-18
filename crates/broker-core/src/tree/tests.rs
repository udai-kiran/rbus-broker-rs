//! Rule tests for `docs/PLAN.html` section 5.3, named `s5_3_*` after the rule
//! they pin.
//!
//! Every expected value in this file was recorded from the C reference
//! (rdkcentral/rbus at 4d7b2fd, `src/rtmessage/rtRoutingTree.c`) with a local,
//! uncommitted harness that compiles `src/rtmessage/rtRoutingTree.c` at
//! 4d7b2fd. The recording prints a missing list as `routes=-` (C NULL, our
//! `None`) and an existing but empty list as `routes=` (our `Some(&[])`).
//! The recorded input/output lines are TAB-separated and shown here escaped.
//!
//! The one exception is D15 (`s5_3_advisory_duplicate_d15`), the deliberate
//! Rust divergence (docs/PLAN.html section 6, row D15): C removes only the
//! first copy of the route (rbus src/rtmessage/rtRoutingTree.c:384); we
//! remove every copy, so the post-removal expectations assert our behaviour.

use super::{RoutingTree, TreeError};

/// `lookup` must return exactly this list (or `None`), including the
/// difference between `None` and an existing empty list.
fn check_lookup(tree: &RoutingTree<u32>, topic: &[u8], expected: Option<&[u32]>) {
    assert_eq!(
        tree.lookup(topic),
        expected,
        "lookup({:?})",
        String::from_utf8_lossy(topic)
    );
}

/// `route_topics` must return exactly this topic list (or `None`).
fn check_topics(tree: &RoutingTree<u32>, route: u32, expected: Option<&[&[u8]]>) {
    assert_eq!(
        tree.route_topics(route).as_deref(),
        expected,
        "route_topics({route})"
    );
}

/// `resolve_partial` must return exactly these full names, in order.
fn check_partial(tree: &RoutingTree<u32>, path: &[u8], expected: &[&[u8]]) {
    assert_eq!(
        tree.resolve_partial(path),
        expected,
        "resolve_partial({:?})",
        String::from_utf8_lossy(path)
    );
}

// Recorded from the C tree:
//   add\t1\t0\tA.B     -> rc=0
//   lookup\tA.B.       -> routes=-
//   lookup\tA.         -> routes=1
//   add\t2\t0\tA       -> rc=0
//   lookup\tA.         -> routes=1
//   lookup\tA.B.       -> routes=-
//   lookup\tA.B        -> routes=1
#[test]
fn s5_3_strict_descendants_only() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.B", 1, false), Ok(()));
    // A.B's own route is not in A.B's routeList2: only strict descendants
    // are back-propagated (rbus rtRoutingTree.c:304-322), and the node's own
    // topic is not a descendant of itself.
    check_lookup(&t, b"A.B.", None);
    check_lookup(&t, b"A.", Some(&[1]));
    assert_eq!(t.add(b"A", 2, false), Ok(()));
    // The node's own route (2) never enters its own routeList2 either.
    check_lookup(&t, b"A.", Some(&[1]));
    check_lookup(&t, b"A.B.", None);
    check_lookup(&t, b"A.B", Some(&[1]));
}

// Recorded from the C tree:
//   add\t1\t0\tDevice.T.{i}          -> rc=0
//   lookup\tDevice.T.1               -> routes=1
//   lookup\tDevice.T.2               -> routes=1
//   lookup\tDevice.T.[myAlias]       -> routes=1
//   lookup\tDevice.T.*               -> routes=1
//   lookup\tDevice.T.ab              -> routes=1
//   lookup\tDevice.T.{i}             -> routes=1
//   lookup\tDevice.T.1\xff           -> routes=1
//   lookup\tDevice.T.\xff1           -> routes=1
#[test]
fn s5_3_table_curly_matches_alias() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"Device.T.{i}", 1, false), Ok(()));
    // A '{...}' child matches a query token starting with a digit, '[' or
    // '*' (rbus rtRoutingTree.c:219, the instance/alias/wildcard branch).
    check_lookup(&t, b"Device.T.1", Some(&[1]));
    check_lookup(&t, b"Device.T.2", Some(&[1]));
    check_lookup(&t, b"Device.T.[myAlias]", Some(&[1]));
    check_lookup(&t, b"Device.T.*", Some(&[1]));
    check_lookup(&t, b"Device.T.{i}", Some(&[1]));
    // Lookup is unvalidated and compares raw bytes: any other token under a
    // table still reaches the {i} child through the brace fallback, and a
    // non-UTF-8 instance id whose first byte is a digit matches as well
    // (PLAN.html 5.3, "Lookup takes topic bytes").
    check_lookup(&t, b"Device.T.ab", Some(&[1]));
    check_lookup(&t, b"Device.T.1\xff", Some(&[1]));
    check_lookup(&t, b"Device.T.\xff1", Some(&[1]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}   -> rc=0
//   add\t2\t0\tA.5     -> rc=0
//   add\t3\t0\tA.[al]  -> rc=0
//   add\t4\t0\tA.*w    -> rc=0
//   add\t5\t0\tA.ab    -> rc=1003
//   topics\t2          -> topics=A.{i}
//   topics\t3          -> topics=A.{i}
//   topics\t4          -> topics=A.{i}
//   topics\t5          -> topics=
//   lookup\tA          -> routes=1,2,3,4
#[test]
fn s5_3_alias_registration_lands_on_curly() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    // Registration walks children the same way, so instance, alias and
    // wildcard tokens land on the {i} node (its fullName stays "A.{i}").
    assert_eq!(t.add(b"A.5", 2, false), Ok(()));
    assert_eq!(t.add(b"A.[al]", 3, false), Ok(()));
    assert_eq!(t.add(b"A.*w", 4, false), Ok(()));
    check_topics(&t, 2, Some(&[b"A.{i}".as_slice()]));
    check_topics(&t, 3, Some(&[b"A.{i}".as_slice()]));
    check_topics(&t, 4, Some(&[b"A.{i}".as_slice()]));
    // An ordinary token beside a table is the brace fallback, which on add
    // is a protocol error (rbus rtRoutingTree.c:219, error branch).
    assert_eq!(t.add(b"A.ab", 5, false), Err(TreeError::ProtocolError));
    check_topics(&t, 5, Some(&[]));
    check_lookup(&t, b"A", Some(&[1, 2, 3, 4]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}  -> rc=0
//   add\t2\t0\tA.{j}  -> rc=1003
//   add\t3\t0\tA.foo  -> rc=1003
//   reset             -> ok
//   add\t1\t0\tB.foo  -> rc=0
//   add\t2\t0\tB.{i}  -> rc=1003
//   add\t3\t0\tB.{j}  -> rc=1003
#[test]
fn s5_3_sibling_rule_1003() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    // {j} beside {i} and a property beside a table are both rejected.
    assert_eq!(t.add(b"A.{j}", 2, false), Err(TreeError::ProtocolError));
    assert_eq!(t.add(b"A.foo", 3, false), Err(TreeError::ProtocolError));

    // The rule fires in both directions: a table beside a property, and a
    // second curly name beside either.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"B.foo", 1, false), Ok(()));
    assert_eq!(t.add(b"B.{i}", 2, false), Err(TreeError::ProtocolError));
    assert_eq!(t.add(b"B.{j}", 3, false), Err(TreeError::ProtocolError));
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}  -> rc=0
//   add\t2\t0\tA      -> rc=0
//   lookup\tA        -> routes=1
//   lookup\tA.       -> routes=1
//   add\t3\t0\tA.1   -> rc=0
//   lookup\tA        -> routes=1,3
//   lookup\tA.1      -> routes=1,3
//   lookup\tA.{i}    -> routes=1,3
//   topics\t3        -> topics=A.{i}
//   topics\t2        -> topics=A
#[test]
fn s5_3_table_lookup_ignores_own_routes() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    assert_eq!(t.add(b"A", 2, false), Ok(()));
    // A bare table query returns the {i} child's routes and ignores the
    // node's own route list (rbus rtRoutingTree.c:586, isTable branch).
    check_lookup(&t, b"A", Some(&[1]));
    check_lookup(&t, b"A.", Some(&[1]));
    assert_eq!(t.add(b"A.1", 3, false), Ok(()));
    check_lookup(&t, b"A", Some(&[1, 3]));
    check_lookup(&t, b"A.1", Some(&[1, 3]));
    check_lookup(&t, b"A.{i}", Some(&[1, 3]));
    check_topics(&t, 3, Some(&[b"A.{i}".as_slice()]));
    check_topics(&t, 2, Some(&[b"A".as_slice()]));
}

// Recorded from the C tree:
//   add\t1\t0\tX.A.seed     -> rc=0
//   add\t2\t0\tX.B          -> rc=0
//   add\t3\t0\tX.A          -> rc=0
//   rmtopic\t1\tX.A.seed    -> rc=0
//   lookup\tX.{q}           -> routes=3
//   lookup\tX.A             -> routes=3
//   lookup\tX.A.seed        -> routes=-
//   lookup\tX.              -> routes=2,3
//   lookup\tX.A.            -> routes=
//   partial\tX.             -> partial=X.B|X.A
#[test]
fn s5_3_history_lookup_survives_alias_removal() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"X.A.seed", 1, false), Ok(()));
    assert_eq!(t.add(b"X.B", 2, false), Ok(()));
    assert_eq!(t.add(b"X.A", 3, false), Ok(()));
    assert_eq!(t.remove_topic_route(b"X.A.seed", 1), Ok(()));
    // The seed node is gone but X.A remains, so the brace fallback on the
    // {q} token still selects X.A (whose only route is now 3).
    check_lookup(&t, b"X.{q}", Some(&[3]));
    check_lookup(&t, b"X.A", Some(&[3]));
    check_lookup(&t, b"X.A.seed", None);
    // Removing the seed pruned route 1 from every ancestor's routeList2.
    check_lookup(&t, b"X.", Some(&[2, 3]));
    // X.A's routeList2 was emptied but not destroyed (Some(empty), not None).
    check_lookup(&t, b"X.A.", Some(&[]));
    check_partial(&t, b"X.", &[b"X.B", b"X.A"]);
}

// Recorded from the C tree:
//   add\t1\t0\tOrd.foo      -> rc=0
//   lookup\tOrd.{x}         -> routes=1
//   lookup\tOrd.            -> routes=1
//   add\t2\t0\tTbl.{i}.leaf -> rc=0
//   lookup\tTbl..leaf       -> routes=2
//   lookup\tTbl.{q}.leaf    -> routes=2
//   lookup\tTbl.            -> routes=2
//   partial\tTbl.           -> partial=Tbl.{i}.leaf
// Recorded from the C tree:
//   add\t1\t0\ta.{i}.b      -> rc=0
//   lookup\ta..b            -> routes=1
//   lookup\ta.{q}.b         -> routes=1
//   lookup\ta.b             -> routes=-
//   topics\t1               -> topics=a.{i}.b
#[test]
fn s5_3_brace_fallback_under_ordinary_node() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"Ord.foo", 1, false), Ok(()));
    // A {…} token under a non-table node matches the first child that is not
    // an exact match (rbus rtRoutingTree.c:219, sibling-rule branch used by
    // lookup as well).
    check_lookup(&t, b"Ord.{x}", Some(&[1]));
    check_lookup(&t, b"Ord.", Some(&[1]));

    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"Tbl.{i}.leaf", 2, false), Ok(()));
    // Lookup does not validate, so an empty token takes the same fallback
    // onto the {i} child.
    check_lookup(&t, b"Tbl..leaf", Some(&[2]));
    check_lookup(&t, b"Tbl.{q}.leaf", Some(&[2]));
    check_lookup(&t, b"Tbl.", Some(&[2]));
    check_partial(&t, b"Tbl.", &[b"Tbl.{i}.leaf"]);

    // The literal "a..b" spelling of the empty-token case.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"a.{i}.b", 1, false), Ok(()));
    check_lookup(&t, b"a..b", Some(&[1]));
    check_lookup(&t, b"a.{q}.b", Some(&[1]));
    check_lookup(&t, b"a.b", None);
    check_topics(&t, 1, Some(&[b"a.{i}.b".as_slice()]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}  -> rc=0
//   add\t2\t0\tA      -> rc=0
//   rmroute\t1        -> ok
//   lookup\tA        -> routes=-
//   lookup\tA.       -> routes=
//   add\t3\t0\tA.foo  -> rc=0
//   lookup\tA        -> routes=3
//   lookup\tA.foo    -> routes=3
//   topics\t2        -> topics=A
//   lookup\tA.7      -> routes=-
#[test]
fn s5_3_stale_table_flag_after_route_removal() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    assert_eq!(t.add(b"A", 2, false), Ok(()));
    t.remove_route(1);
    // Whole-route removal frees the empty {i} child without clearing the
    // parent's table flag (rbus rtRoutingTree.c:361-400), so the bare-table
    // lookup takes the {i} branch and finds nothing: None, not A's own [2].
    check_lookup(&t, b"A", None);
    // The routeList2 entry was emptied but retained.
    check_lookup(&t, b"A.", Some(&[]));
    assert_eq!(t.add(b"A.foo", 3, false), Ok(()));
    // The stale flag now takes the brace fallback onto the ordinary child:
    // the query "A" gives 3, not 2.
    check_lookup(&t, b"A", Some(&[3]));
    check_lookup(&t, b"A.foo", Some(&[3]));
    check_topics(&t, 2, Some(&[b"A".as_slice()]));
    // A digit token does not match the ordinary child, though: the fallback
    // only fires when the child or the token starts with '{'.
    check_lookup(&t, b"A.7", None);
}

// Recorded from the C tree:
//   add\t1\t0\tA        -> rc=0
//   add\t2\t0\tA.{i}    -> rc=0
//   rmtopic\t2\tA.{i}   -> rc=0
//   add\t3\t0\tA.foo    -> rc=0
//   lookup\tA           -> routes=1
//   lookup\tA.foo       -> routes=3
//   lookup\tA.          -> routes=3
#[test]
fn s5_3_alias_removal_clears_table_flag() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    assert_eq!(t.add(b"A.{i}", 2, false), Ok(()));
    // Alias removal prunes the empty {i} child AND clears the parent's table
    // flag (rbus rtRoutingTree.c:757-758); A itself survives through its own
    // route 1, unlike the whole-route case of
    // s5_3_stale_table_flag_after_route_removal where the flag goes stale.
    assert_eq!(t.remove_topic_route(b"A.{i}", 2), Ok(()));
    // With the flag cleared a property beside where the table was is just an
    // ordinary child (contrast s5_3_alias_registration_lands_on_curly).
    assert_eq!(t.add(b"A.foo", 3, false), Ok(()));
    // A bare query now answers from A's own route list (rbus
    // rtRoutingTree.c:675-678, the non-table branch): 1, not the 3 that the
    // stale-flag fallback would return.
    check_lookup(&t, b"A", Some(&[1]));
    check_lookup(&t, b"A.foo", Some(&[3]));
    // A's routeList2 holds the strict-descendant route 3.
    check_lookup(&t, b"A.", Some(&[3]));
}

// Recorded from the C tree:
//   add\t1\t0\tA       -> rc=0
//   add\t1\t1\tA.B     -> rc=0
//   add\t2\t0\tA.B.C   -> rc=0
//   rmroute\t1         -> ok
//   lookup\tA          -> routes=
//   lookup\tA.B        -> routes=
//   add\t3\t1\tA       -> rc=1001
//   topics\t1          -> topics=-
//   add\t3\t0\tA       -> rc=0
//   lookup\tA          -> routes=3
#[test]
fn s5_3_duplicate_after_whole_route_removal() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    assert_eq!(t.add(b"A.B", 1, true), Ok(()));
    assert_eq!(t.add(b"A.B.C", 2, false), Ok(()));
    t.remove_route(1);
    // Whole-route removal leaves an emptied route list on a node that
    // survives because it has children (rbus rtRoutingTree.c:382-396):
    // Some(empty), not None.
    check_lookup(&t, b"A", Some(&[]));
    check_lookup(&t, b"A.B", Some(&[]));
    // The duplicate check asks whether a route list exists, not whether it
    // has entries, so an alias add answers 1001 (rbus rtRoutingTree.c:567).
    assert_eq!(t.add(b"A", 3, true), Err(TreeError::DuplicateEntry));
    // The removed route is forgotten entirely.
    check_topics(&t, 1, None);
    // Without err_on_dup the push goes onto the retained empty list.
    assert_eq!(t.add(b"A", 3, false), Ok(()));
    check_lookup(&t, b"A", Some(&[3]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.X     -> rc=0
//   add\t2\t0\tA.Y     -> rc=0
//   add\t1\t0\tA.Z     -> rc=0
//   lookup\tA.         -> routes=1,2
//   rmtopic\t1\tA.X    -> rc=0
//   lookup\tA.         -> routes=1,2
//   partial\tA.        -> partial=A.Z|A.Y
//   topics\t1          -> topics=A.Z
#[test]
fn s5_3_partial_path_order_survives_removal() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.X", 1, false), Ok(()));
    assert_eq!(t.add(b"A.Y", 2, false), Ok(()));
    assert_eq!(t.add(b"A.Z", 1, false), Ok(()));
    check_lookup(&t, b"A.", Some(&[1, 2]));
    assert_eq!(t.remove_topic_route(b"A.X", 1), Ok(()));
    // Route 1 stays in A's routeList2 in its original position because the
    // sibling A.Z still holds it (rbus rtRoutingTree.c:333-351): the order
    // [1, 2] survives the alias removal.
    check_lookup(&t, b"A.", Some(&[1, 2]));
    // ResolvePartialPath names each route's first assigned topic, which for
    // route 1 is now A.Z (rbus rtRoutingTree.c:796).
    check_partial(&t, b"A.", &[b"A.Z", b"A.Y"]);
    check_topics(&t, 1, Some(&[b"A.Z".as_slice()]));
}

// Recorded from the C tree:
//   add\t1\t0\tX.a       -> rc=0
//   add\t2\t0\tX.b       -> rc=0
//   add\t3\t0\tX.c       -> rc=0
//   lookup\tX.{q}        -> routes=1
//   rmtopic\t1\tX.a      -> rc=0
//   lookup\tX.{q}        -> routes=2
//   lookup\tX.           -> routes=2,3
//   rmroute\t2           -> ok
//   lookup\tX.{q}        -> routes=3
//   lookup\tX.           -> routes=3
//   reset                -> ok
//   add\t1\t0\tX.a       -> rc=0
//   add\t2\t0\tX.b       -> rc=0
//   add\t3\t0\tX.c       -> rc=0
//   rmroute\t1           -> ok
//   lookup\tX.{q}        -> routes=2
//   lookup\tX.           -> routes=2,3
#[test]
fn s5_3_child_order_survives_pruning() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"X.a", 1, false), Ok(()));
    assert_eq!(t.add(b"X.b", 2, false), Ok(()));
    assert_eq!(t.add(b"X.c", 3, false), Ok(()));
    // A {…} token takes the first child that is not an exact match, and
    // children are created in insertion order (rbus rtRoutingTree.c:76 and
    // :263): the fallback lands on X.a.
    check_lookup(&t, b"X.{q}", Some(&[1]));
    // Alias removal prunes X.a from the child list but leaves the remaining
    // children in order, so the fallback picks the NEXT child (X.b, route 2),
    // not the last (X.c, route 3).
    assert_eq!(t.remove_topic_route(b"X.a", 1), Ok(()));
    check_lookup(&t, b"X.{q}", Some(&[2]));
    // X's routeList2 keeps the same order over the surviving children.
    check_lookup(&t, b"X.", Some(&[2, 3]));
    // Whole-route removal prunes the new first child X.b as well; the
    // fallback moves on to X.c.
    t.remove_route(2);
    check_lookup(&t, b"X.{q}", Some(&[3]));
    check_lookup(&t, b"X.", Some(&[3]));

    // A second, fresh tree pins whole-route removal with three siblings:
    // removing the route behind the FIRST child prunes X.a, and the
    // survivors keep their creation order, so the {q} fallback lands on the
    // original second child X.b (route 2), not the last X.c (route 3).
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"X.a", 1, false), Ok(()));
    assert_eq!(t.add(b"X.b", 2, false), Ok(()));
    assert_eq!(t.add(b"X.c", 3, false), Ok(()));
    t.remove_route(1);
    check_lookup(&t, b"X.{q}", Some(&[2]));
    // X's routeList2 keeps the surviving routes in order.
    check_lookup(&t, b"X.", Some(&[2, 3]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}       -> rc=0
//   lookup\tA.1            -> routes=1
//   rmtopic\t1\tA.1        -> rc=3
//   rmtopic\t1\tA.[alias]  -> rc=3
//   rmtopic\t1\tA.{i}..    -> rc=3
//   topics\t1              -> topics=A.{i}
//   rmtopic\t1\tA.{i}.     -> rc=0
//   lookup\tA              -> routes=-
//   lookup\tA.{i}          -> routes=-
//   topics\t1              -> topics=
//   lookup\tA.1            -> routes=-
#[test]
fn s5_3_instance_alias_removed_by_table_name() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    check_lookup(&t, b"A.1", Some(&[1]));
    // remove_topic_route matches the route's assigned node by its full name
    // byte for byte (rbus rtRoutingTree.c:712), so the instance/alias
    // spellings of the topic do not remove the {i} assignment.
    assert_eq!(t.remove_topic_route(b"A.1", 1), Err(TreeError::InvalidArg));
    assert_eq!(
        t.remove_topic_route(b"A.[alias]", 1),
        Err(TreeError::InvalidArg)
    );
    // Only ONE trailing dot is stripped, so "A.{i}.." does not match.
    assert_eq!(
        t.remove_topic_route(b"A.{i}..", 1),
        Err(TreeError::InvalidArg)
    );
    check_topics(&t, 1, Some(&[b"A.{i}".as_slice()]));
    // The table name with one trailing dot stripped removes it.
    assert_eq!(t.remove_topic_route(b"A.{i}.", 1), Ok(()));
    // Alias removal prunes the {i} node and clears the table flag, then A.
    check_lookup(&t, b"A", None);
    check_lookup(&t, b"A.{i}", None);
    // The route stays recorded, with no topics.
    check_topics(&t, 1, Some(&[]));
    check_lookup(&t, b"A.1", None);
}

// Recorded from the C tree:
//   add\t1\t0\tA     -> rc=0
//   rmtopic\t2\tA    -> rc=3
//   rmtopic\t1\tB    -> rc=3
//   rmtopic\t1\tA.B  -> rc=3
//   lookup\tA        -> routes=1
//   topics\t1        -> topics=A
#[test]
fn s5_3_remove_topic_route_invalid_arg() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    // Unknown route.
    assert_eq!(t.remove_topic_route(b"A", 2), Err(TreeError::InvalidArg));
    // Known route, unknown topic.
    assert_eq!(t.remove_topic_route(b"B", 1), Err(TreeError::InvalidArg));
    // Known route, topic that the route is not assigned to.
    assert_eq!(t.remove_topic_route(b"A.B", 1), Err(TreeError::InvalidArg));
    // A failed removal changes nothing.
    check_lookup(&t, b"A", Some(&[1]));
    check_topics(&t, 1, Some(&[b"A".as_slice()]));
}

// Recorded from the C tree:
//   add\t1\t0\tA     -> rc=0
//   add\t2\t1\tA     -> rc=1001
//   add\t2\t0\tA     -> rc=0
//   lookup\tA        -> routes=1,2
//   add\t1\t1\tA     -> rc=1001
//   add\t1\t0\tA     -> rc=0
//   lookup\tA        -> routes=1,2,1
//   topics\t2        -> topics=A
#[test]
fn s5_3_duplicate_entry_vs_err_on_dup_false() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    // A second route at the same node with err_on_dup is 1001, whichever
    // route asks (rbus rtRoutingTree.c:567).
    assert_eq!(t.add(b"A", 2, true), Err(TreeError::DuplicateEntry));
    // With err_on_dup = false the route is pushed without a uniqueness
    // check (rbus rtRoutingTree.c:573-576).
    assert_eq!(t.add(b"A", 2, false), Ok(()));
    check_lookup(&t, b"A", Some(&[1, 2]));
    // The same route can be pushed twice as well; the check is per node,
    // not per (node, route) pair.
    assert_eq!(t.add(b"A", 1, true), Err(TreeError::DuplicateEntry));
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    check_lookup(&t, b"A", Some(&[1, 2, 1]));
    // The route's topic list is a set of nodes without repeats, so it is
    // recorded once even when pushed twice (rbus rtRoutingTree.c:304).
    check_topics(&t, 2, Some(&[b"A".as_slice()]));
}

// Recorded from the C tree:
//   add\t1\t0\t<empty>  -> rc=0
//   topics\t1           -> topics=-
//   lookup\t<empty>     -> routes=-
//   add\t2\t0\tA        -> rc=0
//   topics\t1           -> topics=-
//   topics\t2           -> topics=A
//   lookup\t<empty>     -> routes=-
#[test]
fn s5_3_empty_expression_records_nothing() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    // Zero tokens: Ok, and the route is not recorded at all
    // (rbus rtRoutingTree.c:538-539 returns before getTreeRoute).
    assert_eq!(t.add(b"", 1, false), Ok(()));
    check_topics(&t, 1, None);
    check_lookup(&t, b"", None);
    assert_eq!(t.add(b"A", 2, false), Ok(()));
    check_topics(&t, 1, None);
    check_topics(&t, 2, Some(&[b"A".as_slice()]));
    check_lookup(&t, b"", None);
}

// Recorded from the C tree:
//   add\t1\t0\tA.{i}  -> rc=0
//   add\t2\t0\tA.foo  -> rc=1003
//   topics\t2         -> topics=
//   topics\t1         -> topics=A.{i}
//   add\t3\t1\tA.{i}  -> rc=1001
//   topics\t3         -> topics=
//   add\t4\t0\t..X    -> rc=12
//   topics\t4         -> topics=-
//   add\t5\t0\t.a     -> rc=0
//   lookup\t.a        -> routes=5
#[test]
fn s5_3_failed_add_records_route() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.{i}", 1, false), Ok(()));
    // The route is recorded BEFORE the walk, so it stays recorded when the
    // walk fails (rbus rtRoutingTree.c:532-545): known route, no topics.
    assert_eq!(t.add(b"A.foo", 2, false), Err(TreeError::ProtocolError));
    check_topics(&t, 2, Some(&[]));
    check_topics(&t, 1, Some(&[b"A.{i}".as_slice()]));
    // The same is true when the duplicate check fails: the walk succeeded
    // but the push never happened.
    assert_eq!(t.add(b"A.{i}", 3, true), Err(TreeError::DuplicateEntry));
    check_topics(&t, 3, Some(&[]));
    // Validation runs before the record, so a rejected expression leaves no
    // trace at all (rbus rtRoutingTree.c:526-530).
    assert_eq!(t.add(b"..X", 4, false), Err(TreeError::InvalidExpression));
    check_topics(&t, 4, None);
    // A leading dot is a leading empty token, which is accepted.
    assert_eq!(t.add(b".a", 5, false), Ok(()));
    check_lookup(&t, b".a", Some(&[5]));
}

// Recorded from the C tree:
//   add\t1\t0\t.A   -> rc=0
//   lookup\t.A      -> routes=1
//   lookup\t..A     -> routes=-
//   lookup\t.       -> routes=1
//   lookup\t<empty> -> routes=-
//   lookup\tA.      -> routes=-
//   reset           -> ok
//   add\t1\t0\t.    -> rc=0
//   lookup\t.       -> routes=-
//   lookup\t<empty> -> routes=-
#[test]
fn s5_3_empty_tokens() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    // ".A" is an empty token followed by "A": an empty-named node is created
    // and the route lands on its child (whose full name is ".A").
    assert_eq!(t.add(b".A", 1, false), Ok(()));
    check_lookup(&t, b".A", Some(&[1]));
    check_topics(&t, 1, Some(&[b".A".as_slice()]));
    // "..A" is not a child of ".A": the second empty token does not match the
    // "A" child (an empty token only takes the brace fallback).
    check_lookup(&t, b"..A", None);
    // "." walks to the empty-named node and, ending in '.', returns its
    // routeList2, which holds route 1 (A is a strict descendant).
    check_lookup(&t, b".", Some(&[1]));
    // The empty topic tokenizes to zero tokens and matches nothing.
    check_lookup(&t, b"", None);
    check_lookup(&t, b"A.", None);

    // "." on its own registers the empty-named node itself; its own route is
    // not in its routeList2, so the partial query finds nothing.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b".", 1, false), Ok(()));
    check_lookup(&t, b".", None);
    check_lookup(&t, b"", None);
}

// Recorded from the C tree (32 tokens "a.a....a", 33 tokens, "a." x 33):
//   add\t1\t0\t<32-token>   -> rc=0
//   lookup\t<32-token>      -> routes=1
//   lookup\t<33-token>      -> routes=-
//   add\t2\t0\t<33-token>   -> rc=12
//   add\t3\t0\t<a. x 33>    -> rc=12
//   topics\t1               -> topics=<32-token>
#[test]
fn s5_3_token_limit_32_vs_33() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    let expr32: Vec<u8> = vec![b"a".as_slice(); 32].join(&b'.');
    let expr33: Vec<u8> = vec![b"a".as_slice(); 33].join(&b'.');
    // 32 tokens is the limit: both add and lookup accept it.
    assert_eq!(t.add(&expr32, 1, false), Ok(()));
    check_lookup(&t, &expr32, Some(&[1]));
    check_topics(&t, 1, Some(&[expr32.as_slice()]));
    // 33 tokens: the lookup tokenizer refuses it (None), the add returns
    // InvalidExpression. 33 dots ("a." x 33) is rejected by validation
    // first; both are rc=12 in C.
    check_lookup(&t, &expr33, None);
    assert_eq!(t.add(&expr33, 2, false), Err(TreeError::InvalidExpression));
    let trailing = b"a.".repeat(33);
    assert_eq!(
        t.add(&trailing, 3, false),
        Err(TreeError::InvalidExpression)
    );
    check_topics(&t, 2, None);
    check_topics(&t, 3, None);
}

// Recorded from the C tree (three runs, `reset` between them):
//   add\t1\t0\tA / lookup\tA -> routes=1 / lookup\tA. -> routes=-
//   add\t2\t0\tA.B / lookup\tA. -> routes=2
//   rmtopic\t2\tA.B / lookup\tA. -> routes= / lookup\tA -> routes=1
//   rmtopic\t1\tA / lookup\tA -> routes=- / lookup\tA. -> routes=-
//   reset
//   add\t1\t0\tA / add\t2\t0\tA.B / rmtopic\t1\tA
//   lookup\tA -> routes=- / lookup\tA. -> routes=2
//   reset
//   add\t1\t0\tA / add\t2\t0\tA.B / rmroute\t1
//   lookup\tA -> routes= / lookup\tA. -> routes=2
//   rmroute\t2 / lookup\tA -> routes=- / lookup\tA. -> routes=-
#[test]
fn s5_3_none_vs_empty_route_lists() {
    // below is created on first use and never returns to None.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    check_lookup(&t, b"A", Some(&[1]));
    // Nothing below A yet: routeList2 was never created -> None.
    check_lookup(&t, b"A.", None);
    assert_eq!(t.add(b"A.B", 2, false), Ok(()));
    check_lookup(&t, b"A.", Some(&[2]));
    // Alias removal empties routeList2 but does not destroy it.
    assert_eq!(t.remove_topic_route(b"A.B", 2), Ok(()));
    check_lookup(&t, b"A.", Some(&[]));
    check_lookup(&t, b"A", Some(&[1]));
    // Alias removal destroys the node's own empty route list, and pruning
    // then removes A itself.
    assert_eq!(t.remove_topic_route(b"A", 1), Ok(()));
    check_lookup(&t, b"A", None);
    check_lookup(&t, b"A.", None);

    // Alias removal of the node's route leaves None behind on a node that
    // survives through its child.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    assert_eq!(t.add(b"A.B", 2, false), Ok(()));
    assert_eq!(t.remove_topic_route(b"A", 1), Ok(()));
    check_lookup(&t, b"A", None);
    check_lookup(&t, b"A.", Some(&[2]));

    // Whole-route removal keeps the emptied route list (Some(empty)) on a
    // surviving node but forgets the route entirely once nothing survives.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A", 1, false), Ok(()));
    assert_eq!(t.add(b"A.B", 2, false), Ok(()));
    t.remove_route(1);
    check_lookup(&t, b"A", Some(&[]));
    check_lookup(&t, b"A.", Some(&[2]));
    t.remove_route(2);
    check_lookup(&t, b"A", None);
    check_lookup(&t, b"A.", None);
}

// Recorded from the C tree:
//   add\t1\t0\tX.A.seed / add\t2\t0\tX.B / add\t3\t0\tX.A
//   partial\tX.   -> partial=X.A.seed|X.B|X.A
//   partial\tX    -> partial=X.A.seed|X.B|X.A
//   partial\tX.A  -> partial=X.A.seed
//   partial\tX.{q} -> partial=X.A.seed
//   partial\tZ    -> partial=
//   partial\t<empty> -> partial=
//   rmtopic\t1\tX.A.seed -> rc=0
//   partial\tX.   -> partial=X.B|X.A
//   topics\t1     -> topics=
#[test]
fn s5_3_resolve_partial_first_topic() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"X.A.seed", 1, false), Ok(()));
    assert_eq!(t.add(b"X.B", 2, false), Ok(()));
    assert_eq!(t.add(b"X.A", 3, false), Ok(()));
    // Each route in the node's routeList2 resolves to the full name of its
    // FIRST assigned topic, in routeList2 order (rbus rtRoutingTree.c:796).
    // A trailing dot is not required: ResolvePartialPath always returns
    // routeList2 of the walked node.
    check_partial(&t, b"X.", &[b"X.A.seed", b"X.B", b"X.A"]);
    check_partial(&t, b"X", &[b"X.A.seed", b"X.B", b"X.A"]);
    check_partial(&t, b"X.A", &[b"X.A.seed"]);
    // The brace fallback walks the {q} token to X.A as well.
    check_partial(&t, b"X.{q}", &[b"X.A.seed"]);
    check_partial(&t, b"Z", &[]);
    check_partial(&t, b"", &[]);
    // After the alias removal route 1's first (only) topic is gone with it.
    assert_eq!(t.remove_topic_route(b"X.A.seed", 1), Ok(()));
    check_partial(&t, b"X.", &[b"X.B", b"X.A"]);
    check_topics(&t, 1, Some(&[]));
}

// Recorded from the C tree:
//   add\t1\t0\tA.B.C / topics\t1 -> topics=A.B.C
//   rmtopic\t1\tA.B.C -> rc=0
//   lookup\tA.B.C -> routes=- / lookup\tA. -> routes=- / topics\t1 -> topics=
//   add\t2\t0\tX.Y.Z / topics\t2 -> topics=X.Y.Z
//   lookup\tX.Y.Z -> routes=2 / lookup\tX. -> routes=2
//   rmroute\t1 -> ok / topics\t1 -> topics=- / lookup\tX.Y.Z -> routes=2
//   rmroute\t2 -> ok / lookup\tX. -> routes=- / lookup\tX.Y.Z -> routes=-
#[test]
fn s5_3_pruning_cascade_and_slot_reuse() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"A.B.C", 1, false), Ok(()));
    check_topics(&t, 1, Some(&[b"A.B.C".as_slice()]));
    // Removing the only assignment prunes C, then B, then A (rbus
    // rtRoutingTree.c:758-768: prune upward while empty).
    assert_eq!(t.remove_topic_route(b"A.B.C", 1), Ok(()));
    check_lookup(&t, b"A.B.C", None);
    check_lookup(&t, b"A.", None);
    // The route itself stays recorded with no topics.
    check_topics(&t, 1, Some(&[]));
    // The recycled arena slots are reused for the new nodes; names and parent
    // links must be rebuilt from scratch.
    assert_eq!(t.add(b"X.Y.Z", 2, false), Ok(()));
    check_topics(&t, 2, Some(&[b"X.Y.Z".as_slice()]));
    check_lookup(&t, b"X.Y.Z", Some(&[2]));
    check_lookup(&t, b"X.", Some(&[2]));
    // Whole-route removal forgets the recorded route; the other route is
    // untouched.
    t.remove_route(1);
    check_topics(&t, 1, None);
    check_lookup(&t, b"X.Y.Z", Some(&[2]));
    t.remove_route(2);
    check_lookup(&t, b"X.", None);
    check_lookup(&t, b"X.Y.Z", None);
}

// Recorded from the C tree (NUL shown as \0):
//   add\t1\t0\tA.b\0ignored     -> rc=0
//   topics\t1                   -> topics=A.b
//   lookup\tA.b\0ignored        -> routes=1
//   lookup\tA.b                 -> routes=1
//   lookup\t\0zzz               -> routes=-
//   rmtopic\t1\tA.b\0ignored    -> rc=0
//   lookup\tA.b                 -> routes=-
//   topics\t1                   -> topics=
//   add\t2\t0\tA\0..B           -> rc=0
//   topics\t2                   -> topics=A
//   rmtopic\t2\tA.\0junk        -> rc=0
//   lookup\tA                   -> routes=-
#[test]
fn s5_3_nul_cutting() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    // Every &[u8] input is cut at its first NUL, like a C string.
    assert_eq!(t.add(b"A.b\0ignored", 1, false), Ok(()));
    check_topics(&t, 1, Some(&[b"A.b".as_slice()]));
    check_lookup(&t, b"A.b\0ignored", Some(&[1]));
    check_lookup(&t, b"A.b", Some(&[1]));
    // A topic that is empty after the cut matches nothing.
    check_lookup(&t, b"\0zzz", None);
    assert_eq!(t.remove_topic_route(b"A.b\0ignored", 1), Ok(()));
    check_lookup(&t, b"A.b", None);
    check_topics(&t, 1, Some(&[]));
    // Validation also sees only the prefix: the ".." after the NUL is
    // invisible, so this registers "A".
    assert_eq!(t.add(b"A\0..B", 2, false), Ok(()));
    check_topics(&t, 2, Some(&[b"A".as_slice()]));
    // The cut happens before the trailing-dot strip: "A.\0junk" is "A.",
    // which strips to "A" and removes it.
    assert_eq!(t.remove_topic_route(b"A.\0junk", 2), Ok(()));
    check_lookup(&t, b"A", None);
}

// Error codes from the C reference, rbus src/rtmessage/rtError.h at 4d7b2fd
// (RT_ERROR_INVALID_EXPRESSION 12, RT_ERROR_DUPLICATE_ENTRY 1001,
// RT_ERROR_PROTOCOL_ERROR 1003, RT_ERROR_INVALID_ARG 3), as printed by the
// rc= columns of the recorded `add`/`rmtopic` lines above.
#[test]
fn s5_3_error_codes() {
    assert_eq!(TreeError::InvalidExpression.code(), 12);
    assert_eq!(TreeError::DuplicateEntry.code(), 1001);
    assert_eq!(TreeError::ProtocolError.code(), 1003);
    assert_eq!(TreeError::InvalidArg.code(), 3);
}

// Divergence D15 (docs/PLAN.html section 6, row D15): C removes only the
// first copy of the route (rbus src/rtmessage/rtRoutingTree.c:384); we
// remove every copy. Recorded from the C tree:
//   add\t1\t0\t_RTROUTED.ADVISORY   -> rc=0
//   add\t1\t1\t_RTROUTED.ADVISORY   -> rc=0   (duplicate check exempt)
//   lookup\t_RTROUTED.ADVISORY      -> routes=1,1
//   add\t2\t1\t_RTROUTED.ADVISORY   -> rc=0   (exempt for any route)
//   lookup\t_RTROUTED.ADVISORY      -> routes=1,1,2
//   add\t1\t1\t_RTROUTED.ADVISORY.  -> rc=1001 (exemption is exact-match)
//   lookup\t_RTROUTED.ADVISORY      -> routes=1,1,2
// The Rust expectations after remove_route assert our behaviour.
#[test]
fn s5_3_advisory_duplicate_d15() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 1, false), Ok(()));
    // _RTROUTED.ADVISORY is exempt from the duplicate check
    // (rbus rtRoutingTree.c:567), so the same route is listed twice.
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 1, true), Ok(()));
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[1, 1]));
    // The exemption is per expression, for any route.
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 2, true), Ok(()));
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[1, 1, 2]));
    // Only the exact expression is exempt: a trailing dot makes the
    // duplicate check apply again.
    assert_eq!(
        t.add(b"_RTROUTED.ADVISORY.", 1, true),
        Err(TreeError::DuplicateEntry)
    );
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[1, 1, 2]));

    // D15: C removes only the first copy of the route (rbus
    // src/rtmessage/rtRoutingTree.c:384); we remove every copy, so route 1
    // is not returned.
    t.remove_route(1);
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[2]));
    check_topics(&t, 1, None);
    // Re-adding works.
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 3, false), Ok(()));
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 3, true), Ok(()));
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[2, 3, 3]));

    // The pure s5 shape: one route subscribed twice, then removed.
    let mut t: RoutingTree<u32> = RoutingTree::new();
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 1, false), Ok(()));
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 1, true), Ok(()));
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[1, 1]));
    t.remove_route(1);
    check_lookup(&t, b"_RTROUTED.ADVISORY", None);
    assert_eq!(t.add(b"_RTROUTED.ADVISORY", 1, false), Ok(()));
    check_lookup(&t, b"_RTROUTED.ADVISORY", Some(&[1]));
}

// Recorded from the C tree (the startup shape of rtrouted.c:1966-1984,
// one internal route added to several topics with err_on_dup = false):
//   add\t1\t0\t_RTROUTED.INBOX.SUBSCRIBE   -> rc=0
//   add\t1\t0\t_RTROUTED.INBOX.QUERY       -> rc=0
//   add\t1\t0\t_registered_components      -> rc=0
//   add\t1\t0\t_enumerate_elements         -> rc=0
//   add\t1\t0\t_trace_origin_object        -> rc=0
//   add\t1\t0\t_RTROUTED.INBOX.DIAG        -> rc=0
//   topics\t1 -> topics=_RTROUTED.INBOX.SUBSCRIBE|_RTROUTED.INBOX.QUERY|
//                   _registered_components|_enumerate_elements|
//                   _trace_origin_object|_RTROUTED.INBOX.DIAG
//   lookup\t_RTROUTED.INBOX.QUERY -> routes=1
//   lookup\t_RTROUTED.INBOX.      -> routes=1
//   lookup\t_RTROUTED.            -> routes=1
//   lookup\t_RTROUTED             -> routes=-
//   lookup\t_RTROUTED.INBOX       -> routes=-
//   partial\t_RTROUTED.           -> partial=_RTROUTED.INBOX.SUBSCRIBE
//   lookup\t{x}.INBOX.SUBSCRIBE   -> routes=1
//   lookup\t{x}.INBOX.QUERY       -> routes=1
#[test]
fn s5_3_startup_internal_route_shape() {
    let mut t: RoutingTree<u32> = RoutingTree::new();
    for expr in [
        &b"_RTROUTED.INBOX.SUBSCRIBE"[..],
        b"_RTROUTED.INBOX.QUERY",
        b"_registered_components",
        b"_enumerate_elements",
        b"_trace_origin_object",
        b"_RTROUTED.INBOX.DIAG",
    ] {
        assert_eq!(t.add(expr, 1, false), Ok(()));
    }
    // One route, six topics, in registration order.
    check_topics(
        &t,
        1,
        Some(&[
            b"_RTROUTED.INBOX.SUBSCRIBE".as_slice(),
            b"_RTROUTED.INBOX.QUERY",
            b"_registered_components",
            b"_enumerate_elements",
            b"_trace_origin_object",
            b"_RTROUTED.INBOX.DIAG",
        ]),
    );
    check_lookup(&t, b"_RTROUTED.INBOX.QUERY", Some(&[1]));
    check_lookup(&t, b"_RTROUTED.INBOX.", Some(&[1]));
    check_lookup(&t, b"_RTROUTED.", Some(&[1]));
    // The intermediate nodes carry no routes of their own.
    check_lookup(&t, b"_RTROUTED", None);
    check_lookup(&t, b"_RTROUTED.INBOX", None);
    // Each route resolves to its first registered topic.
    check_partial(&t, b"_RTROUTED.", &[b"_RTROUTED.INBOX.SUBSCRIBE"]);
    // Because SUBSCRIBE is registered first, _RTROUTED is the first root
    // child, so a {x} token at the root falls back onto it (the lookup
    // quirk of PLAN.html 5.3/5.4).
    check_lookup(&t, b"{x}.INBOX.SUBSCRIBE", Some(&[1]));
    check_lookup(&t, b"{x}.INBOX.QUERY", Some(&[1]));
}

#[test]
fn list_ref_matches_lookup() {
    let mut t = RoutingTree::<u32>::new();
    for (topic, route) in [
        (b"A.B".as_slice(), 1),
        (b"A.C", 2),
        (b"T.{i}.X", 3),
        (b"T.{i}", 5),
    ] {
        assert_eq!(t.add(topic, route, false), Ok(()));
    }
    for topic in [b"A.B".as_slice(), b"A.", b"A", b"T.1", b"T", b"Z", b"A.B.C"] {
        assert_eq!(
            t.lookup_list(topic).and_then(|r| t.list(r)),
            t.lookup(topic)
        );
        assert_eq!(t.lookup_list(topic).is_none(), t.lookup(topic).is_none());
    }
}

#[test]
fn list_ref_sees_live_changes() {
    let mut t = RoutingTree::<u32>::new();
    assert_eq!(t.add(b"A.B", 1, false), Ok(()));
    let h = t.lookup_list(b"A.B").unwrap();
    assert_eq!(t.add(b"A.B", 2, false), Ok(()));
    assert_eq!(t.list(h), Some([1, 2].as_slice()));
    t.remove_route(1);
    assert_eq!(t.list(h), Some([2].as_slice()));
}

#[test]
fn list_ref_dies_when_list_destroyed_and_recreated() {
    let mut t = RoutingTree::<u32>::new();
    assert_eq!(t.add(b"A.B", 1, false), Ok(()));
    assert_eq!(t.add(b"A.B.C", 2, false), Ok(()));
    let h = t.lookup_list(b"A.B").unwrap();
    assert_eq!(t.remove_topic_route(b"A.B", 1), Ok(()));
    assert_eq!(t.list(h), None);
    assert_eq!(t.add(b"A.B", 3, false), Ok(()));
    assert_eq!(t.list(h), None);
    assert_eq!(t.lookup(b"A.B"), Some([3].as_slice()));
}

#[test]
fn list_ref_dies_when_node_pruned_and_slot_reused() {
    let mut t = RoutingTree::<u32>::new();
    assert_eq!(t.add(b"A.B", 1, false), Ok(()));
    let h = t.lookup_list(b"A.B").unwrap();
    t.remove_route(1);
    assert_eq!(t.add(b"Q.R", 2, false), Ok(()));
    assert_eq!(t.list(h), None);
}

#[test]
fn list_ref_survives_table_redirect() {
    let mut t = RoutingTree::<u32>::new();
    assert_eq!(t.add(b"S", 1, false), Ok(()));
    let h = t.lookup_list(b"S").unwrap();
    assert_eq!(t.add(b"S.{i}", 2, false), Ok(()));
    assert_eq!(t.lookup(b"S"), Some([2].as_slice()));
    assert_eq!(t.list(h), Some([1].as_slice()));
}

#[test]
fn list_ref_below_tracks_descendants() {
    let mut t = RoutingTree::<u32>::new();
    assert_eq!(t.add(b"A.B", 1, false), Ok(()));
    let h = t.lookup_list(b"A.").unwrap();
    assert_eq!(t.add(b"A.C", 2, false), Ok(()));
    assert_eq!(t.list(h), Some([1, 2].as_slice()));
}
