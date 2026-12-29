//! The receive steps of a design a test writes, opened as a node opens
//! them, for a test that drives the receive path beneath a node.

use configure::step::Steps;

use crate::budget::Lane;
use crate::linked::Linked;
use crate::receiving::Contracts;

/// The steps the Application `design` attaches at its Receive Location `In`,
/// of the units Xmip itself has.
///
/// # Panics
///
/// Where `design` is no Application, or attaches what does not open.
#[must_use]
pub fn steps(design: &str) -> Contracts {
    let node = "[service]\nname='n'\ncluster_name='c'\nnode_name='d'\n\
                [[receive_locations]]\nname='In'\naddress='file:///in'";
    let node = configure::parse_toml(node).expect("a node");
    let design = configure::parse_application(design).expect("an Application");
    let levels = design.receive_levels("In").expect("a Receive Location In");
    Contracts::open(
        (&node.receive_locations[0], Steps::default()),
        Some((levels, Steps::of_application(&design))),
        Lane::Small,
        &Linked::default(),
    )
    .expect("its steps open")
}
