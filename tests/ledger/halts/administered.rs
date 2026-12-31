//! The administration's half of a Xmip Storage that halts a receive: let
//! through whole.

use persist::PersistError;
use persist::storage::{
    ActOutcome, ActRecord, AdministrationStorage, MemberRecord, ScopePauseRecord, SecretEntry,
    SecretRecord, SubscriptionStateRecord,
};

use super::Halts;

impl AdministrationStorage for Halts {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<(), PersistError> {
        self.0.write_scope_pause(pause)
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>, PersistError> {
        self.0.read_scope_pauses(node)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<(), PersistError> {
        self.0.remove_scope_pause(pause)
    }

    fn write_subscription_state(
        &self,
        state: &SubscriptionStateRecord,
    ) -> Result<(), PersistError> {
        self.0.write_subscription_state(state)
    }

    fn read_subscription_state(
        &self,
        id: u128,
    ) -> Result<Option<SubscriptionStateRecord>, PersistError> {
        self.0.read_subscription_state(id)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError> {
        self.0.write_secret(secret)
    }

    fn read_secret(&self, name: &xcore::SecretName) -> Result<Option<SecretRecord>, PersistError> {
        self.0.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError> {
        self.0.list_secrets()
    }

    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError> {
        self.0.write_member(member)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError> {
        self.0.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        self.0.ask_act(act)
    }

    fn decide_act(
        &self,
        act: u128,
        decided: (ActOutcome, &str),
    ) -> Result<ActRecord, PersistError> {
        self.0.decide_act(act, decided)
    }

    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        self.0.read_acts(node, page, open)
    }

    fn change_debugger(&self, change: &debugger::Change) -> Result<bool, PersistError> {
        self.0.change_debugger(change)
    }

    fn read_debugger(&self, read: &debugger::Read) -> Result<debugger::Standing, PersistError> {
        self.0.read_debugger(read)
    }
}
