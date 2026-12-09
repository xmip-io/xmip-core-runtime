//! `favor`: what a node favors where a `[tuning]` key trades speed for
//! resources, one setting per cluster and per node (the owner, 2026-12-05:
//! *Speed vs resource usage*; open problem 331; ADR-0031, amendment
//! 2026-12-06). `speed`, the default, leaves every key at its default;
//! `resources` moves the defaults of the keys [`SPARING`] names and no
//! other. A key the node or its cluster sets by hand wins over either, as
//! the slice merges `[tuning]` key by key, the node's own winning.
//!
//! Each key's cost and gain was measured (2026-12-06, one Linux laptop of
//! 20 hardware threads, the getting-started node with Storage in memory,
//! files side by side), and `doc/architecture/deployment-model.md` section
//! 8 keeps the figures for every key that trades one for the other.

use xcore::settings::Given;

use super::row::as_integer;

/// The words `favor` may say, its default first.
pub(super) const FAVORS: &[&str] = &["speed", "resources"];

/// The keys `favor = "resources"` moves, and their defaults there: a
/// Receive Location's pool one thread a hardware thread, against two.
///
/// Not the node's carries at once (`node_receive_threads_per_hardware_thread`)
/// nor the chunks held for each (`receive_chunks_per_thread`), which spare as
/// much: the node's ceiling, the most of one Message it holds whole, is the
/// smaller of its byte budgets, so either would lower what the node takes,
/// not only what it costs.
pub(super) const SPARING: &[(&str, usize)] = &[("receive_threads_per_hardware_thread", 1)];

/// `given` with the defaults its `favor` moves added where it says nothing
/// of them; as it was where it favors speed or says nothing of `favor`.
pub(super) fn favored(mut given: Vec<(String, Given)>) -> Vec<(String, Given)> {
    let sparing = given.iter().any(|(name, value)| {
        name == "favor" && matches!(value, Given::Text(word) if word == FAVORS[1])
    });
    if sparing {
        for (name, spared) in SPARING {
            if !given.iter().any(|(said, _)| said == name) {
                given.push(((*name).to_owned(), Given::Integer(as_integer(*spared))));
            }
        }
    }
    given
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::Ceiling;
    use crate::pool::RECEIVE_THREADS_PER_HARDWARE_THREAD;
    use crate::tuning::{TUNING, Tuning};
    use configure::LocationSettings;

    fn read(text: &str) -> Result<Tuning, Vec<String>> {
        Tuning::read(&LocationSettings(text.parse().expect("TOML")))
    }

    #[test]
    fn favoring_resources_moves_only_the_defaults_it_names_and_a_key_set_by_hand_wins() {
        let speed = Tuning::default();
        assert_eq!(read("favor = \"speed\"\n"), Ok(speed));
        let spared = read("favor = \"resources\"\n").expect("read");
        assert_eq!(spared.receive_threads_per_hardware_thread, 1);
        let unmoved = Tuning {
            receive_threads_per_hardware_thread: speed.receive_threads_per_hardware_thread,
            ..spared
        };
        assert_eq!(unmoved, speed, "nothing else moves");
        assert_eq!(
            Ceiling::node(&spared),
            Ceiling::node(&speed),
            "nor what it takes"
        );

        let by_hand =
            read("favor = \"resources\"\nreceive_threads_per_hardware_thread = 3\n").expect("read");
        assert_eq!(by_hand.receive_threads_per_hardware_thread, 3);
        let refused = read("favor = \"memory\"\n")
            .expect_err("refused")
            .join("\n");
        assert!(refused.contains("favor"), "{refused}");
    }

    #[test]
    fn what_a_node_favors_is_as_the_cluster_toml_says_the_node_s_own_winning() {
        let cluster = configure::fixture::test_cluster();
        let (first, second) = (&cluster.node(0).name, &cluster.node(1).name);
        let text = format!(
            "[service]\nname = \"xmip\"\ncluster_name = \"{}\"\n\n\
             [tuning]\nfavor = \"resources\"\n\n\
             [nodes.{first}.tuning]\nfavor = \"speed\"\n\n[nodes.{second}]\n",
            cluster.name
        );
        let pool = |name: &str| {
            let slice = configure::cluster::slice(&text, name).expect("sliced");
            let document = configure::parse_toml(&slice).expect("read");
            Tuning::read(&document.tuning)
                .expect("tuning")
                .receive_threads_per_hardware_thread
        };
        assert_eq!(pool(first), RECEIVE_THREADS_PER_HARDWARE_THREAD);
        assert_eq!(pool(second), 1);
    }

    #[test]
    fn every_key_favor_moves_says_so_in_its_meaning() {
        for (name, spared) in SPARING {
            let setting = TUNING.setting(name).expect("declared");
            let said = format!("; {spared} where favor is resources.");
            assert!(
                setting.meaning.ends_with(&said),
                "{name}: {}",
                setting.meaning
            );
        }
        let favor = TUNING.setting("favor").expect("declared");
        assert!(
            favor.meaning.contains("a key set by hand wins"),
            "{}",
            favor.meaning
        );
    }
}
