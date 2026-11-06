//! Optional execution qualification supplied by workflow; shared execution owns no invocation.

use crate::errors::Result;
use crate::session::{Session, SessionState};
use futures_util::future::BoxFuture;

pub(crate) trait Qualification: Send + Sync {
    fn enter(&self) -> Result<Box<dyn Permit + '_>>;
    fn cancelled(&self) -> BoxFuture<'_, ()>;
}

/// A synchronous permit. It must survive append and complete mirroring, never an await.
pub(crate) trait Permit {
    fn check(&self, state: &SessionState) -> Result<()>;
}

pub(crate) fn qualified<T>(
    session: &Session,
    qualification: Option<&dyn Qualification>,
    commit: impl FnOnce(&mut SessionState) -> Result<T>,
) -> Result<T> {
    let permit = qualification.map(Qualification::enter).transpose()?;
    let mut state = session.lock();
    if let Some(permit) = &permit {
        permit.check(&state)?;
    }
    commit(&mut state)
}

pub(crate) fn check(session: &Session, qualification: Option<&dyn Qualification>) -> Result<()> {
    qualified(session, qualification, |_| Ok(()))
}

pub(crate) fn record_attempt(
    session: &Session,
    qualification: Option<&dyn Qualification>,
    request_id: &str,
    reference: &str,
    attempt: &serde_json::Value,
) -> Result<bool> {
    if qualification.is_none() {
        return session.record_attempt(request_id, reference, attempt);
    }
    qualified(session, qualification, |state| {
        let changes = [crate::session::change(
            format!("attempt:{reference}:{}", attempt["number"]),
            attempt.clone(),
        )];
        state.append(&changes)?;
        state.apply_records(&changes);
        Ok(true)
    })
}

pub(crate) async fn cancelled(qualification: Option<&dyn Qualification>) {
    match qualification {
        Some(qualification) => qualification.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}
