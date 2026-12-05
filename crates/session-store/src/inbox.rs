use crate::transfer::get_message;
use crate::{
    parse_json, session::get_session, validate_message_id, Admission, AdmitInbox, Delivery,
    InboxItem, InboxKind, MessageRecord, Promotion, PromotionScope, Result, SessionStore,
    StoreError,
};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use std::path::Path;

fn inbox_from_row(row: &Row<'_>) -> rusqlite::Result<InboxItem> {
    let kind: String = row.get(2)?;
    let delivery: String = row.get(4)?;
    Ok(InboxItem {
        id: row.get(0)?,
        session_id: row.get(1)?,
        kind: InboxKind::from_str(&kind).ok_or(rusqlite::Error::InvalidQuery)?,
        payload: parse_json(&row.get::<_, String>(3)?)?,
        delivery: Delivery::from_str(&delivery).ok_or(rusqlite::Error::InvalidQuery)?,
        enqueued_seq: row.get(5)?,
        created_at_ms: row.get(6)?,
    })
}

fn get_inbox(conn: &Connection, id: &str) -> Result<Option<InboxItem>> {
    conn.query_row(
        "SELECT id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms FROM linden_inbox WHERE id=?1",
        [id],
        inbox_from_row,
    )
    .optional()
    .map_err(Into::into)
}

fn list_pending(conn: &Connection, session_id: &str) -> Result<Vec<InboxItem>> {
    let mut stmt = conn.prepare(
        "SELECT id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms FROM linden_inbox WHERE session_id=?1 ORDER BY enqueued_seq",
    )?;
    let rows = stmt.query_map([session_id], inbox_from_row)?;
    rows.collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn earliest_steers(mut pending: Vec<InboxItem>) -> Vec<InboxItem> {
    pending.retain(|item| item.delivery == Delivery::Steer);
    // A compaction can precede earlier steer prompts but never crosses a move.
    if let Some(index) = pending
        .iter()
        .position(|item| matches!(item.kind, InboxKind::Compaction | InboxKind::Move))
    {
        if index > 0 && pending[index].kind == InboxKind::Compaction {
            let item = pending.remove(index);
            pending.insert(0, item);
        }
    }
    pending
}

fn deliver(tx: &Transaction<'_>, items: &[InboxItem]) -> Result<Vec<MessageRecord>> {
    let mut delivered = Vec::with_capacity(items.len());
    for item in items {
        if !item.kind.is_message() {
            return Err(StoreError::Invalid(
                "control item cannot be delivered as a message",
            ));
        }
        let seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq),0)+1 FROM linden_message WHERE session_id=?1",
            [&item.session_id],
            |row| row.get(0),
        )?;
        if get_message(tx, &item.id)?.is_some() {
            return Err(StoreError::Conflict(item.id.clone()));
        }
        tx.execute(
            "INSERT INTO linden_message (id,session_id,kind,body_json,seq,created_at_ms) VALUES (?1,?2,?3,?4,?5,?6)",
            params![item.id, item.session_id, item.kind.as_str(), serde_json::to_string(&item.payload)?, seq, item.created_at_ms],
        )?;
        tx.execute(
            "DELETE FROM linden_inbox WHERE id=?1 AND session_id=?2",
            params![item.id, item.session_id],
        )?;
        delivered.push(MessageRecord {
            id: item.id.clone(),
            session_id: item.session_id.clone(),
            kind: item.kind.as_str().to_owned(),
            body: item.payload.clone(),
            seq,
            created_at_ms: item.created_at_ms,
        });
    }
    Ok(delivered)
}

/// The message the user sent now first, if any: it is delivered alone, ahead
/// of the other steered input, at the next step boundary.
fn first_sent_now(conn: &Connection, session_id: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT id FROM linden_inbox WHERE session_id=?1 AND sent_now_at_ms IS NOT NULL
         ORDER BY sent_now_at_ms,enqueued_seq LIMIT 1",
        [session_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(Into::into)
}

impl SessionStore {
    /// Marks a waiting message to be delivered alone at the next step
    /// boundary, ahead of the other steered input, which keeps its own
    /// order and follows at the boundary after. The caller interrupts the
    /// current step so that boundary comes now.
    pub fn send_inbox_now(&mut self, session_id: &str, id: &str, now_ms: i64) -> Result<InboxItem> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = get_inbox(&tx, id)?.ok_or_else(|| StoreError::Conflict(id.to_owned()))?;
        if item.session_id != session_id {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        if !item.kind.is_message() {
            return Err(StoreError::Invalid("only a message can be sent now"));
        }
        tx.execute(
            "UPDATE linden_inbox SET delivery='steer',sent_now_at_ms=COALESCE(sent_now_at_ms,?3)
             WHERE id=?1 AND session_id=?2",
            params![id, session_id, now_ms],
        )?;
        let updated = get_inbox(&tx, id)?.ok_or_else(|| StoreError::Conflict(id.to_owned()))?;
        tx.commit()?;
        Ok(updated)
    }

    /// A user/synthetic message ID remains idempotent after delivery.
    pub fn admit_inbox(&mut self, input: AdmitInbox) -> Result<Admission> {
        validate_message_id(&input.id)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, &input.session_id)?.is_none() {
            return Err(StoreError::NotFound(input.session_id));
        }
        let archived: bool = tx.query_row(
            "SELECT core_archived_at_ms IS NOT NULL FROM linden_session WHERE id=?1",
            [&input.session_id],
            |row| row.get(0),
        )?;
        if archived {
            return Err(StoreError::Busy(input.session_id));
        }
        if let Some(existing) = get_inbox(&tx, &input.id)? {
            if existing.session_id == input.session_id && existing.kind == input.kind {
                return Ok(Admission::AlreadyPending(existing));
            }
            return Err(StoreError::Conflict(input.id));
        }
        if let Some(existing) = get_message(&tx, &input.id)? {
            if existing.session_id == input.session_id
                && existing.kind == input.kind.as_str()
                && input.kind.is_message()
            {
                return Ok(Admission::AlreadyDelivered(existing));
            }
            return Err(StoreError::Conflict(input.id));
        }
        if input.kind == InboxKind::Compaction {
            let existing = list_pending(&tx, &input.session_id)?
                .into_iter()
                .find(|item| item.kind == InboxKind::Compaction);
            if let Some(item) = existing {
                return Ok(Admission::AlreadyPending(item));
            }
        }
        let seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(enqueued_seq),0)+1 FROM linden_inbox WHERE session_id=?1",
            [&input.session_id],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO linden_inbox (id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![input.id,input.session_id,input.kind.as_str(),serde_json::to_string(&input.payload)?,input.delivery.as_str(),seq,input.now_ms],
        )?;
        let item = get_inbox(&tx, &input.id)?.ok_or(StoreError::Conflict(input.id))?;
        tx.commit()?;
        Ok(Admission::Enqueued(item))
    }

    /// Read only the owning session of a prompt ID. This is used before
    /// retrying a mutable skill source; it never loads another session's body.
    pub fn message_id_owner(&self, id: &str) -> Result<Option<String>> {
        validate_message_id(id)?;
        let pending: Option<String> = self
            .conn
            .query_row(
                "SELECT session_id FROM linden_inbox WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let delivered: Option<String> = self
            .conn
            .query_row(
                "SELECT session_id FROM linden_message WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        match (pending, delivered) {
            (None, None) => Ok(None),
            (Some(owner), None) | (None, Some(owner)) => Ok(Some(owner)),
            (Some(_), Some(_)) => Err(StoreError::Conflict(id.to_owned())),
        }
    }

    pub fn inbox(&self, session_id: &str) -> Result<Vec<InboxItem>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        list_pending(&self.conn, session_id)
    }

    /// Cancel is a no-op when the item is no longer pending.
    pub fn cancel_inbox(&mut self, session_id: &str, id: &str) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        if let Some(item) = get_inbox(&tx, id)? {
            if item.session_id != session_id {
                return Err(StoreError::Conflict(id.to_owned()));
            }
            if item.kind == InboxKind::Compaction {
                let pending_payloads = {
                    let mut stmt = tx.prepare(
                        "SELECT payload_json FROM linden_request WHERE session_id=?1 AND status='pending'",
                    )?;
                    let rows = stmt.query_map([session_id], |row| row.get::<_, String>(0))?;
                    rows.collect::<std::result::Result<Vec<_>, _>>()?
                };
                for payload in pending_payloads {
                    let payload: serde_json::Value = serde_json::from_str(&payload)?;
                    if payload["owner"] == "compaction" && payload["controlID"] == id {
                        return Err(StoreError::Busy(session_id.to_owned()));
                    }
                }
            }
            tx.execute(
                "DELETE FROM linden_inbox WHERE id=?1 AND session_id=?2",
                params![id, session_id],
            )?;
            tx.commit()?;
            return Ok(true);
        }
        tx.commit()?;
        Ok(false)
    }

    pub fn change_delivery(
        &mut self,
        session_id: &str,
        id: &str,
        delivery: Delivery,
    ) -> Result<InboxItem> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = get_inbox(&tx, id)?.ok_or_else(|| StoreError::Conflict(id.to_owned()))?;
        if item.session_id != session_id {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        if item.delivery != delivery {
            tx.execute(
                // Queuing a message again takes back "send now".
                "UPDATE linden_inbox SET delivery=?3,
                   sent_now_at_ms=CASE WHEN ?3='queue' THEN NULL ELSE sent_now_at_ms END
                 WHERE id=?1 AND session_id=?2",
                params![id, session_id, delivery.as_str()],
            )?;
        }
        let updated = get_inbox(&tx, id)?.ok_or_else(|| StoreError::Conflict(id.to_owned()))?;
        tx.commit()?;
        Ok(updated)
    }

    /// Atomically moves pending inputs into visible message history. Controls
    /// remain pending until a higher layer performs their side effects.
    pub fn promote(&mut self, session_id: &str, scope: PromotionScope) -> Result<Promotion> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let pending = list_pending(&tx, session_id)?;
        let steers = earliest_steers(pending.clone());
        let sent_now = first_sent_now(&tx, session_id)?
            .and_then(|id| pending.iter().find(|item| item.id == id).cloned());
        let result = if let Some(item) = sent_now.filter(|_| {
            // A control the steered input waits behind still goes first.
            steers.first().is_none_or(|first| first.kind.is_message())
        }) {
            Promotion::Delivered(deliver(&tx, &[item])?)
        } else if !steers.is_empty() {
            let control = steers.iter().position(|item| !item.kind.is_message());
            if control == Some(0) {
                Promotion::NeedsControl(steers[0].clone())
            } else {
                let count = control.unwrap_or(steers.len());
                Promotion::Delivered(deliver(&tx, &steers[..count])?)
            }
        } else if scope == PromotionScope::Steer {
            Promotion::Idle
        } else if let Some(item) = pending
            .into_iter()
            .find(|item| item.delivery == Delivery::Queue)
        {
            if scope == PromotionScope::SteerOrControl && item.kind.is_message() {
                Promotion::Idle
            } else if item.kind.is_message() {
                Promotion::Delivered(deliver(&tx, &[item])?)
            } else {
                Promotion::NeedsControl(item)
            }
        } else {
            Promotion::Idle
        };
        tx.commit()?;
        Ok(result)
    }

    /// Called only after the host has independently validated the new location.
    pub fn complete_control(
        &mut self,
        session_id: &str,
        id: &str,
        directory: Option<&str>,
        now_ms: i64,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = get_inbox(&tx, id)?.ok_or_else(|| StoreError::Conflict(id.to_owned()))?;
        if item.session_id != session_id || item.kind.is_message() {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        match item.kind {
            InboxKind::Move => {
                let expected = item
                    .payload
                    .pointer("/location/directory")
                    .and_then(serde_json::Value::as_str)
                    .ok_or(StoreError::Invalid("move payload lacks location.directory"))?;
                if directory != Some(expected) || !Path::new(expected).is_absolute() {
                    return Err(StoreError::Invalid(
                        "validated move directory does not match request",
                    ));
                }
                tx.execute(
                    "UPDATE linden_session SET directory=?2,updated_at_ms=?3 WHERE id=?1",
                    params![session_id, expected, now_ms],
                )?;
            }
            InboxKind::Compaction => {
                return Err(StoreError::Invalid(
                    "compaction requires an atomic summary commit",
                ));
            }
            _ => unreachable!(),
        }
        tx.execute("DELETE FROM linden_inbox WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(())
    }
}
