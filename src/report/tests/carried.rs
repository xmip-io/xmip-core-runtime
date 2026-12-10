use report::{Data, Report};
use report_gdpr::Gdpr;
use serde_json::json;

use super::super::{carry, regulate};
use super::{CARRIED, carried, folder, listing, names};

/// A Report a module carries.
struct Carried;

impl Report for Carried {
    fn name(&self) -> &'static str {
        "Carried by a module"
    }

    fn covers(&self) -> &'static str {
        "What a module reports."
    }

    fn data(&self) -> Data<'_> {
        Data::Quest(None)
    }
}

#[test]
fn a_carried_report_is_listed_after_those_carried_before_and_a_second_of_its_name_refused() {
    carried();
    carry(Box::new(Carried)).expect("carried");
    let folder = folder("carried");
    let list = listing(&json!({ "directory": folder.display().to_string() })).expect("listed");
    drop(folder);
    let names = names(&list);
    assert_eq!(names.last(), Some(&"Carried by a module"), "{names:?}");
    assert_eq!(
        names[..names.len() - 1],
        CARRIED[..],
        "those carried before it first, in order"
    );
    let refused = carry(Box::new(Carried)).expect_err("held already");
    assert!(refused.contains("'Carried by a module'"), "{refused}");
}

/// The runtime names no regulation: GDPR, handed in as a module hands it,
/// is the Regulation Report's choice, probed in every test of the Report,
/// and a second of its name is refused.
#[test]
fn a_regulation_handed_in_is_a_choice_and_a_second_of_its_name_refused() {
    carried();
    let folder = folder("regulated");
    let directory = folder.display().to_string();
    let list = listing(&json!({ "report": "Regulation", "directory": directory })).expect("listed");
    let choices = &list["reports"][0]["parameter"]["choices"];
    assert_eq!(choices[0], "GDPR", "{choices}");
    let refused = regulate(Box::new(Gdpr)).expect_err("held already");
    assert!(refused.contains("'GDPR'"), "{refused}");
}
