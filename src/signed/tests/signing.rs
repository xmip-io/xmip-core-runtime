//! What an authority signs: a slice as it is written, never cut or added to,
//! under the cluster's own authority, each serial above the last.

use super::*;

/// A table cut out of a signed slice and said in its signature's save, and
/// one said there in words alone: neither runs.
#[test]
fn a_slice_cut_at_its_signature_is_refused() {
    let (path, issuer) = folder("cut");
    let whole = format!("{}\n[storage]\nnodes = []\n", slice("r1"));
    let file = sign(&issuer, "cluster", &whole).expect("signed");
    let anchor = issuer.certificate();
    assert_eq!(verified(&file, anchor).expect("whole").0, whole);
    let (_, signature) = signed::split(&file).expect("reads");
    let mut signature = signature.expect("signed");
    signature.cluster = format!("[storage]\nnodes = []\n\n{}", signature.cluster);
    let cut = signed::joined(&slice("r1"), &signature);
    assert!(verified(&cut, anchor).is_err());
    let admitted = admitted(placed(&path, &cut)).expect("read");
    assert!(admitted.candidate.is_err());
}

#[test]
fn a_slice_without_a_last_newline_is_signed_as_it_is_written() {
    let (_, issuer) = folder("unended");
    let text = slice("r1");
    let file = sign(&issuer, "cluster", text.trim_end()).expect("signed");
    let (signed, _) = verified(&file, issuer.certificate()).expect("verifies");
    assert_eq!(signed.trim_end(), text.trim_end());
}

#[test]
fn a_slice_naming_no_node_is_not_signed() {
    let (_, issuer) = folder("nameless");
    let refused = sign(&issuer, "cluster", "[service]\n").expect_err("no node");
    assert!(refused.contains("names no node"), "{refused}");
}

#[test]
fn a_slice_signed_by_a_kept_authority_is_named_for_the_environments_cluster() {
    let (path, _) = folder("sliced");
    let base = path.parent().and_then(Path::parent).expect("its own");
    let file = base.join("cluster.xmip");
    let fixture = configure::fixture::test_cluster();
    let node = &fixture.node(0).name;
    let cluster = format!("[service]\nname = \"n\"\n\n[nodes.{node}]\n");
    let kept = path.parent().expect("a folder").join(AUTHORITY);
    let (signed, place) =
        sliced_signed(&cluster, node, Some(&fixture.name), Some(&kept)).expect("signed");
    assert_eq!(place, kept, "signed by the authority in the folder named");
    std::fs::write(&*path, signed).expect("placed");
    let text = checked(&path).expect("admitted");
    let named = format!("cluster_name = \"{}\"", fixture.name);
    assert!(text.contains(&named), "{text}");
    assert!(absent(&file), "nothing made beside the cluster's file");
    assert!(absent(&base.join(AUTHORITY)), "nor an authority");
}

#[test]
fn a_cluster_with_no_folder_named_keeps_its_authority_in_this_accounts_own() {
    // Open problem 181: none is made beside the cluster's file any more.
    let test = configure::fixture::test_cluster();
    let own = own_authority(&test.name).expect("this account's own");
    assert!(own.ends_with(Path::new(AUTHORITY).join(&test.name)));
    let nameless = own_authority("").expect_err("no name");
    assert!(nameless.contains("names no cluster"), "{nameless}");
    for name in ["../up", "a/b", ".."] {
        let refused = own_authority(name).expect_err("no folder's name");
        assert!(refused.contains("is no folder's"), "{name}: {refused}");
    }
    let node = &test.node(0).name;
    let cluster = format!("[service]\nname = \"n\"\n\n[nodes.{node}]\n");
    let refused = sliced_signed(&cluster, node, None, None).expect_err("no name, no folder");
    assert!(refused.contains("names no cluster"), "{refused}");
}

#[test]
fn serials_rise_from_one_signing_to_the_next() {
    let (first, _) = serial();
    let (second, issued) = serial();
    assert!(second > first);
    assert!(issued > 0);
}
