//! The Locations a start starts.

use configure::ConfiguredLocation;

use crate::execution_tree::ExecutionTree;

/// Every Location the tree starts, with its stage.
pub(super) fn started(
    tree: &ExecutionTree,
) -> impl Iterator<Item = (&'static str, &ConfiguredLocation)> {
    tree.receive_locations_to_start
        .iter()
        .map(|location| ("Receive Location", location))
        .chain(
            tree.send_locations_to_start
                .iter()
                .map(|location| ("Send Location", location)),
        )
}
