//! The steps over one Xmip Stream parse it once between them: each reads the
//! form kept of it. The form kept here is another document than the bytes
//! hold, so a step that parsed for itself would be seen.

use super::*;
use configure::step::Steps;
use file::temporary::Folder;
use serde_json::{Value, json};
use stream::{BaseStream, KeptForms};

const SCHEMA: &str = r#"{"type":"object","properties":{"id":{"const":"kept"}}}"#;
const XSD: &str = "<xs:schema xmlns:xs='http://www.w3.org/2001/XMLSchema'>\
<xs:element name='Order'><xs:complexType><xs:sequence><xs:element name='id'><xs:simpleType>\
<xs:restriction base='xs:string'><xs:enumeration value='kept'/></xs:restriction>\
</xs:simpleType></xs:element></xs:sequence></xs:complexType></xs:element></xs:schema>";
const XSLT: &str = "<xsl:stylesheet version='3.0' \
xmlns:xsl='http://www.w3.org/1999/XSL/Transform'><xsl:output omit-xml-declaration='yes'/>\
<xsl:template match='/'><Out><xsl:value-of select='Order/id'/></Out></xsl:template>\
</xsl:stylesheet>";

/// A Receive Location holding its Messages to `contract`, promoting `A` by
/// `path`, and then `last`, a step declared by `unit`.
fn gate(contract: (&str, &str), path: (&str, &str), last: (&str, &str)) -> ReceiveGate {
    let linked = crate::linked::Linked {
        contracts: standard_units::validate::FACTORIES,
        promotion: Some(&standard_units::paths::PROMOTE_UNIT),
        demotion: Some(&standard_units::paths::DEMOTE_UNIT),
        transforms: standard_units::stylesheet::UNITS,
        ..crate::linked::Linked::default()
    };
    let design = format!(
        "name='Shop'\n[[receive_ports]]\nname='Orders'\npromote='A'\n{}\n\
         [[receive_locations]]\nname='party-x'\nreceive_port='Orders'\ndepth='context'\n\
         contract='{}'\ncontract_settings={{reference='{}'}}\n\
         [[promotions]]\nname='A'\nmodule='xmip'\nunit='Promote'\n\
         settings={{property='A',language='{}',expression='{}'}}\n{}",
        last.0, contract.0, contract.1, path.0, path.1, last.1
    );
    let design = configure::parse_application(&design).expect("the design should be read");
    let node = configure::parse_toml(CONTRACT_NODE).expect("the node should be read");
    let levels = design.receive_levels("party-x");
    let mut gate = location();
    gate.contracts = crate::receiving::Contracts::open(
        (&node.receive_locations[0], Steps::default()),
        levels.map(|levels| (levels, Steps::of_application(&design))),
        gate.lane,
        &linked,
    )
    .expect("the steps should open");
    gate
}

/// What the steps of `gate` make of `base`: the value promoted, the content,
/// and what the steps parsed.
fn processed(gate: &ReceiveGate, base: BaseStream) -> (XmipMessage, Option<KeptForms>) {
    let ids = Counter::default();
    let proves = Always(mechanism::mutual_tls(), Verified::Proven);
    let auth: [&dyn Authenticator; 1] = [&proves];
    let parties = registry();
    let allow: [&dyn Authorizer; 1] = [&Open];
    let clock = Fixed(NOW);
    let subscriptions = subscribed_to_party_x();
    let sends = sends(Recording::ok());
    let engine = runtime(
        &ids,
        &auth,
        &parties,
        &subscriptions,
        &sends,
        &allow,
        &clock,
    );
    let stream = XmipStream::of(XmipStreamId::new(1), None, base);
    let section = XmipMessageSection::new(SectionId::new(1), None, stream, None);
    let message = XmipMessage::received(
        XmipMessageId::new(1),
        vec![section],
        context::Context::new(),
        XmipMessageTreatment::BUSINESS,
    );
    gate.contracts
        .process(&engine, message, None, gate.ceiling)
        .expect("each step should read the form kept")
}

fn content(message: &XmipMessage) -> String {
    let bytes = message.sections()[0].stream().load().expect("in memory");
    String::from_utf8_lossy(bytes).into_owned()
}

fn promoted_a(message: &XmipMessage) -> Option<String> {
    let value = message.context().get("A")?;
    Some(value.text()?.into_owned())
}

#[test]
fn json_is_parsed_once_for_validate_promote_and_demote() {
    let folder = Folder::new("parsed-once-json");
    let schema = written(&folder, "order.json", SCHEMA);
    let demote = "[[demotions]]\nname='D'\nmodule='xmip'\nunit='Demote'\n\
        settings={property='A',language='json-pointer',expression='/ref'}";
    let arrived = || BaseStream::new(br#"{"id":"bytes"}"#.to_vec(), None);
    let gate_of = |last| gate(("json-schema", &schema), ("json-pointer", "/id"), last);

    let base = arrived();
    let held = base.keep_forms();
    let _kept = base.is_form(json!({"id": "kept", "ref": null}));
    let (message, _) = processed(&gate_of(("demote='D'", demote)), base);
    drop(held);
    assert_eq!(promoted_a(&message).as_deref(), Some("kept"));
    let demoted: Value = serde_json::from_str(&content(&message)).expect("JSON");
    assert_eq!(demoted, json!({"id": "kept", "ref": "kept"}));

    // Where no step made a next Stream, the routing finds the form there, and
    // it goes with what the steps handed over.
    let base = arrived();
    let held = base.keep_forms();
    let _kept = base.is_form(json!({"id": "kept"}));
    let (message, forms) = processed(&gate_of(("", "")), base);
    drop(held);
    let read = || {
        let stream = message.sections()[0].stream();
        stream.form(|_| Err::<Value, _>("parsed again"))
    };
    assert_eq!(read().expect("kept")["id"], "kept");
    drop(forms);
    assert!(read().is_err(), "a form outlived the steps and the routing");
}

#[test]
fn xml_is_parsed_once_for_validate_promote_and_transform() {
    let folder = Folder::new("parsed-once-xml");
    let schema = written(&folder, "order.xsd", XSD);
    let stylesheet = written(&folder, "order.xsl", XSLT);
    let transform = format!(
        "[[transformations]]\nname='T'\nmodule='xmip'\nunit='Stylesheet'\n\
         settings={{engine='xmip',stylesheet='{stylesheet}'}}"
    );
    let gate = gate(
        ("xml-schema", &schema),
        ("xpath", "/Order/id"),
        ("transform='T'", &transform),
    );
    let base = BaseStream::new(b"<Order><id>bytes</id></Order>".to_vec(), None);
    let _held = base.keep_forms();
    let other = codec::xml::model::sent("<Order><id>kept</id></Order>").expect("XML");
    let _kept = base.is_form(other);
    let (message, _) = processed(&gate, base);
    assert_eq!(promoted_a(&message).as_deref(), Some("kept"));
    assert_eq!(content(&message), "<Out>kept</Out>");
}

/// The path of `name`, written in `folder`, as a configuration says it.
fn written(folder: &Folder, name: &str, text: &str) -> String {
    let place = folder.join(name);
    std::fs::write(&place, text).expect("the file should be written");
    place.display().to_string().replace('\\', "/")
}
