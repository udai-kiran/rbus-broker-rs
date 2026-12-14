use super::{RoutingTree, TreeError, expr};

impl<R: Copy + Ord> RoutingTree<R> {
    /// Removes a route from the entire tree and forgets its record.
    // rbus src/rtmessage/rtRoutingTree.c:361
    // rbus src/rtmessage/rtRoutingTree.c:696
    pub fn remove_route(&mut self, route: R) {
        if !self.records.contains_key(&route) {
            return;
        }
        let mut stack = vec![(0, false)];
        while let Some((index, visited)) = stack.pop() {
            let Some(node) = self.nodes.get(index).and_then(Option::as_ref) else {
                continue;
            };
            if !visited {
                stack.push((index, true));
                stack.extend(node.children.iter().rev().map(|&child| (child, false)));
                continue;
            }
            if index == 0 {
                continue;
            }
            let Some(node) = self.nodes.get_mut(index).and_then(Option::as_mut) else {
                continue;
            };
            // D15: C removes only the first copy of the route (rbus
            // src/rtmessage/rtRoutingTree.c:384); we remove every copy.
            if let Some(routes) = &mut node.routes {
                routes.retain(|r| *r != route);
            }
            if let Some(below) = &mut node.below {
                below.retain(|r| *r != route);
            }
            if node.children.is_empty() && node.routes.as_ref().is_none_or(Vec::is_empty) {
                let parent = node.parent;
                if let Some(parent) = parent
                    .and_then(|p| self.nodes.get_mut(p))
                    .and_then(Option::as_mut)
                {
                    parent.children.retain(|&child| child != index);
                    self.nodes[index] = None;
                    self.free.push(index);
                }
            }
        }
        self.records.remove(&route);
    }

    /// Removes a route's assignment to the exact topic expression.
    // rbus src/rtmessage/rtRoutingTree.c:712
    // rbus src/rtmessage/rtRoutingTree.c:770
    pub fn remove_topic_route(&mut self, expr: &[u8], route: R) -> Result<(), TreeError> {
        let expr = expr::c_str(expr);
        let expr = expr.strip_suffix(b".").unwrap_or(expr);
        let record = self.records.get_mut(&route).ok_or(TreeError::InvalidArg)?;
        let position = record
            .iter()
            .position(|&index| {
                self.nodes
                    .get(index)
                    .and_then(Option::as_ref)
                    .is_some_and(|node| node.full_name == expr)
            })
            .ok_or(TreeError::InvalidArg)?;
        let index = record.remove(position);
        let Some(node) = self.nodes.get_mut(index).and_then(Option::as_mut) else {
            return Err(TreeError::InvalidArg);
        };
        if let Some(routes) = &mut node.routes {
            routes.retain(|r| *r != route);
            if routes.is_empty() {
                node.routes = None;
            }
        }
        let mut ancestor = node.parent;
        // rbus src/rtmessage/rtRoutingTree.c:333
        while let Some(current) = ancestor.filter(|&current| current != 0) {
            let Some(node) = self.nodes.get(current).and_then(Option::as_ref) else {
                break;
            };
            if node.children.iter().any(|&child| {
                self.nodes
                    .get(child)
                    .and_then(Option::as_ref)
                    .is_some_and(|child| {
                        child
                            .routes
                            .as_ref()
                            .is_some_and(|routes| routes.contains(&route))
                            || child
                                .below
                                .as_ref()
                                .is_some_and(|below| below.contains(&route))
                    })
            }) {
                break;
            }
            ancestor = node.parent;
            if let Some(node) = self.nodes.get_mut(current).and_then(Option::as_mut) {
                if let Some(below) = &mut node.below {
                    below.retain(|r| *r != route);
                }
            }
        }
        let mut current = index;
        while current != 0 {
            let Some(node) = self.nodes.get(current).and_then(Option::as_ref) else {
                break;
            };
            if !node.children.is_empty()
                || node
                    .routes
                    .as_ref()
                    .is_some_and(|routes| !routes.is_empty())
            {
                break;
            }
            let Some(parent) = node.parent else { break };
            let is_table_child = node.name.first() == Some(&b'{');
            let Some(parent_node) = self.nodes.get_mut(parent).and_then(Option::as_mut) else {
                break;
            };
            if is_table_child {
                parent_node.is_table = false;
            }
            parent_node.children.retain(|&child| child != current);
            self.nodes[current] = None;
            self.free.push(current);
            current = parent;
        }
        Ok(())
    }
}
