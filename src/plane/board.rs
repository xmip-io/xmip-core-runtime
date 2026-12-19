//! What a node's operate listener answers from: the node's publication as
//! the text its file holds (`observe::Publication`, ADR-0027), and the
//! revision that says it changed, which a surface following the node
//! waits on and is told by — never asks again and again (ADR-0052,
//! amendments 2026-09-15 and 2026-10-05).
//!
//! One trait, so a listener is handed what it answers from (ADR-0068), and
//! one source of it: a [`Board`] the program running the node posts each
//! publication to as it writes it — `xmip-service`, or a program hosting a
//! node through the C ABI (`xmip_operate_post_v1`).

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use xcore::lock::Locked;

use net::http::Response;
use serde_json::json;
use xcore::wake::Revision;

use super::call;

/// What an operate listener answers from.
pub trait Published: Send + Sync {
    /// The revision and the publication's text now; revision 0 is nothing
    /// published yet.
    fn read(&self) -> (u64, String);

    /// The publication's wire answer. An unchanged revision may reuse its encoding.
    fn answer(&self) -> Response {
        let (revision, text) = self.read();
        publication_answer(revision, &text)
    }

    /// The revision once it is past `after`, or after `within` where it is
    /// not, or as soon as `stopped` says the listener stops — woken by
    /// [`Published::wake`], never by looking again.
    fn wait(&self, after: u64, within: Duration, stopped: &dyn Fn() -> bool) -> u64;

    /// Wake every wait, so it looks at `stopped`.
    fn wake(&self);

    /// An operator's act was taken on a node of this process: the program
    /// running it is told, so it publishes what changed at once rather
    /// than at its next round. Nothing where it is not told.
    fn acted(&self) {}
}

/// A publication posted by the program running the node.
#[derive(Debug, Default)]
pub struct Board {
    /// The text, held while its revision is raised, so a read sees the two
    /// together.
    text: Mutex<String>,
    answer: Mutex<Option<Response>>,
    revision: Revision,
}

impl Board {
    fn text(&self) -> MutexGuard<'_, String> {
        self.text.locked()
    }

    /// Post the node's publication as `text`, kept: a new revision where it
    /// differs from the last, and every wait told.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the text is held while its revision is raised, so a read sees the two together"
    )]
    pub fn post(&self, text: String) {
        let mut held = self.text();
        if self.revision.now() != 0 && *held == text {
            return;
        }
        *held = text;
        let revision = self.revision.raise();
        *self.answer.locked() = Some(publication_answer(revision, &held));
    }
}

impl Published for Board {
    fn read(&self) -> (u64, String) {
        let text = self.text();
        (self.revision.now(), text.clone())
    }

    fn answer(&self) -> Response {
        let text = self.text();
        self.answer
            .locked()
            .as_ref()
            .cloned()
            .unwrap_or_else(|| publication_answer(self.revision.now(), &text))
    }

    fn wait(&self, after: u64, within: Duration, stopped: &dyn Fn() -> bool) -> u64 {
        self.revision.wait_unless(after, within, stopped)
    }

    fn wake(&self) {
        self.revision.wake();
    }
}

fn publication_answer(revision: u64, text: &str) -> Response {
    call::answer(&json!({ "revision": revision, "publication": text }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use super::*;

    #[test]
    fn an_encoded_answer_changes_with_its_publication_and_keeps_escaping() {
        let board = Board::default();
        assert_eq!(
            call::answered(&board.answer()).expect("answer")["revision"],
            0
        );
        for (revision, text) in [(1, "quote: \""), (2, "line\nnext"), (3, "Ångström")] {
            board.post(text.to_string());
            let answer = call::answered(&board.answer()).expect("answer");
            assert_eq!(answer["revision"], revision);
            assert_eq!(answer["publication"], text);
            assert_eq!(board.read(), (revision, text.to_string()));
            board.post(text.to_string());
            assert_eq!(call::answered(&board.answer()).expect("answer"), answer);
        }
    }

    #[test]
    fn a_post_that_says_nothing_new_is_no_new_revision() {
        let board = Board::default();
        assert_eq!(board.read().0, 0);
        board.post("a".to_string());
        board.post("a".to_string());
        assert_eq!(board.read(), (1, "a".to_string()));
        board.post("b".to_string());
        assert_eq!(board.read().0, 2);
    }

    #[test]
    fn a_wait_is_told_when_a_post_arrives_and_not_before() {
        let board = Arc::new(Board::default());
        board.post("a".to_string());
        let waiting = {
            let board = Arc::clone(&board);
            std::thread::spawn(move || board.wait(1, Duration::from_secs(10), &|| false))
        };
        std::thread::sleep(Duration::from_millis(20));
        let posted = Instant::now();
        board.post("b".to_string());
        assert_eq!(waiting.join().expect("waited"), 2);
        assert!(posted.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn a_wait_ends_when_its_listener_stops() {
        let board = Arc::new(Board::default());
        let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiting = {
            let (board, stopping) = (Arc::clone(&board), Arc::clone(&stopping));
            std::thread::spawn(move || {
                board.wait(0, Duration::from_secs(30), &|| {
                    stopping.load(std::sync::atomic::Ordering::SeqCst)
                })
            })
        };
        std::thread::sleep(Duration::from_millis(20));
        let stopped = Instant::now();
        stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        board.wake();
        assert_eq!(waiting.join().expect("waited"), 0);
        assert!(stopped.elapsed() < Duration::from_secs(1));
    }
}
