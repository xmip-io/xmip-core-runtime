//! What an operator keeps, failing as it is told to.

use super::super::{Failing, Operation};
use super::Result;
use persist::storage::{
    ActOutcome, ActRecord, AdministrationStorage, ScopePauseRecord, SubscriptionStateRecord,
};

impl AdministrationStorage for Failing {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<()> {
        self.measured(Operation::WriteScopePause, || {
            self.beneath.write_scope_pause(pause)
        })
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>> {
        self.beneath.read_scope_pauses(node)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<()> {
        self.beneath.remove_scope_pause(pause)
    }

    fn write_subscription_state(&self, state: &SubscriptionStateRecord) -> Result<()> {
        self.measured(Operation::WriteSubscriptionState, || {
            self.beneath.write_subscription_state(state)
        })
    }

    fn read_subscription_state(&self, id: u128) -> Result<Option<SubscriptionStateRecord>> {
        self.beneath.read_subscription_state(id)
    }

    fn write_secret(&self, secret: &persist::storage::SecretRecord) -> Result<()> {
        self.beneath.write_secret(secret)
    }

    fn read_secret(
        &self,
        name: &xcore::SecretName,
    ) -> Result<Option<persist::storage::SecretRecord>> {
        self.beneath.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<persist::storage::SecretEntry>> {
        self.beneath.list_secrets()
    }

    fn write_member(&self, member: &persist::storage::MemberRecord) -> Result<()> {
        self.measured(Operation::WriteMember, || self.beneath.write_member(member))
    }

    fn read_members(&self) -> Result<Vec<persist::storage::MemberRecord>> {
        self.beneath.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.beneath.ask_act(act)
    }

    fn decide_act(&self, act: u128, decided: (ActOutcome, &str)) -> Result<ActRecord> {
        self.beneath.decide_act(act, decided)
    }

    fn read_acts(&self, node: &str, page: (u64, u32), open: bool) -> Result<Vec<ActRecord>> {
        self.beneath.read_acts(node, page, open)
    }

    fn change_debugger(&self, change: &debugger::Change) -> Result<bool> {
        self.beneath.change_debugger(change)
    }

    fn read_debugger(&self, read: &debugger::Read) -> Result<debugger::Standing> {
        self.beneath.read_debugger(read)
    }
}
