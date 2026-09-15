use cognivium_common::{ResourceBudget, Result};
use cognivium_graph_analytics_api::{GraphProjection, Membership};

use crate::util::ordinal;

pub(crate) fn wcc(graph: &GraphProjection, budget: &mut ResourceBudget) -> Result<Vec<Membership>> {
    let count = graph.vertex_count();
    budget.consume_candidates(count)?;
    let mut parents = (0..count).collect::<Vec<_>>();
    for source in 0..count {
        budget.check_deadline()?;
        for destination in graph.outgoing(ordinal(source)?)? {
            union(&mut parents, source, *destination as usize);
        }
    }
    let mut memberships = Vec::with_capacity(count);
    for vertex in 0..count {
        let root = find(&mut parents, vertex);
        memberships.push(Membership {
            ordinal: ordinal(vertex)?,
            community: ordinal(root)?,
        });
    }
    Ok(memberships)
}

fn find(parents: &mut [usize], mut value: usize) -> usize {
    while parents[value] != value {
        let grandparent = parents[parents[value]];
        parents[value] = grandparent;
        value = grandparent;
    }
    value
}

fn union(parents: &mut [usize], left: usize, right: usize) {
    let left = find(parents, left);
    let right = find(parents, right);
    if left == right {
        return;
    }
    let (minimum, maximum) = if left < right {
        (left, right)
    } else {
        (right, left)
    };
    parents[maximum] = minimum;
}
