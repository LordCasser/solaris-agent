//! 固定记录快照中的权威 attempt 身份选择；不读取 Session 或 Journal。

use std::collections::BTreeMap;

use serde_json::Value;

use crate::errors::{Error, Result};

/// A logical attempt selected from either its legacy or suffixed record key.
/// `id` and `request_reference` borrow `order`; `value` borrows `records` unchanged.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SelectedAttempt<'a> {
    pub(crate) id: &'a str,
    pub(crate) request_reference: &'a str,
    pub(crate) number: u64,
    pub(crate) value: &'a Value,
    suffixed: bool,
}

/// Select the authoritative persisted form for every `(request reference, number)`.
/// The suffixed form always wins; disagreeing terminal forms are corrupt.
///
/// `order` is the first-insertion order from the same fixed snapshot as `records`.
/// Results retain each logical attempt's first encountered position, even when its
/// suffixed form replaces the legacy form later in `order`.
pub(crate) fn select_attempts<'a>(
    records: &'a BTreeMap<String, Value>,
    order: &'a [String],
) -> Result<Vec<SelectedAttempt<'a>>> {
    let mut selected: Vec<SelectedAttempt<'_>> = Vec::new();
    for id in order {
        let Some(key) = id.strip_prefix("attempt:") else {
            continue;
        };
        let Some(value) = records.get(id) else {
            continue;
        };
        let (reference, number, suffixed) = match key.rsplit_once(':') {
            Some((reference, suffix)) if suffix.parse::<u64>().is_ok() => {
                let number = suffix.parse::<u64>().expect("parsed suffix");
                if value["number"].as_u64() != Some(number) {
                    return Err(Error::new("corrupt-session", 503));
                }
                (reference, number, true)
            }
            _ => {
                let Some(number) = value["number"].as_u64() else {
                    return Err(Error::new("corrupt-session", 503));
                };
                (key, number, false)
            }
        };
        if let Some(prior) = selected
            .iter_mut()
            .find(|prior| prior.request_reference == reference && prior.number == number)
        {
            if prior.suffixed == suffixed {
                return Err(Error::new("corrupt-session", 503));
            }
            let prior_terminal = prior.value["status"] != "pending";
            let next_terminal = value["status"] != "pending";
            if prior_terminal && next_terminal && prior.value != value {
                return Err(Error::new("corrupt-session", 503));
            }
            let choose_next = suffixed;
            if choose_next {
                *prior = SelectedAttempt {
                    id,
                    request_reference: reference,
                    number,
                    value,
                    suffixed,
                };
            }
        } else {
            selected.push(SelectedAttempt {
                id,
                request_reference: reference,
                number,
                value,
                suffixed,
            });
        }
    }
    Ok(selected)
}
