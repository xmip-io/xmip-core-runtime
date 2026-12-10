//! A line said by a test or a child at once, for whoever reads the test's
//! output: the Ledger tests' and the module's timing program's.

use std::io::Write;

use xcore::told::told;

/// A line said and on its way at once; a line that could not be said is
/// told, and changes nothing the test holds.
pub(crate) fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    told(
        writeln!(out, "{line}").and_then(|()| out.flush()),
        "a test's line said",
    );
}
