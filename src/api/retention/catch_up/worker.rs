//! A real borrowed candidate lives only on this Database-owning worker stack.
use super::{
    command::{Job, Operation, Prepare, TerminalReply},
    manager::Control,
    *,
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{atomic::Ordering, mpsc::Receiver},
};

pub(super) fn run(
    db: &crate::Database,
    initial: Prepare,
    receiver: Receiver<Job>,
    id: RetentionCatchUpSessionId,
    control: &Control,
) -> Option<TerminalReply> {
    let Prepare {
        request,
        scope,
        input,
        dispatch,
        reply,
    } = initial;
    let prepared = catch_unwind(AssertUnwindSafe(|| {
        if reply.is_closed() || control.cancelled.load(Ordering::Acquire) {
            return Err(Error::NotFound);
        }
        let caught =
            db.catch_up_retention_generation("system", &request, &scope, control.deadline)?;
        if control.cancelled.load(Ordering::Acquire) {
            return Err(Error::NotFound);
        }
        let bytes = db.encode_retention_read(
            &RetentionCatchUpSessionResponse {
                session: id,
                observation: caught.response()?,
            },
            4096,
            control.deadline,
        )?;
        Ok((caught, bytes))
    }));
    drop(input);
    let (caught, response) = match prepared {
        Ok(Ok((caught, bytes))) => (caught, super::super::response(bytes)),
        failure => {
            let error = match failure {
                Ok(Err(error)) => error,
                Err(_) => worker_error(),
                _ => unreachable!(),
            };
            let response = super::super::failure::encode(
                &error,
                super::super::failure::EmptyDetails {},
                dispatch,
                &CONTRACT,
            );
            return Some((reply, response));
        }
    };
    drop(dispatch);
    drop(scope);
    control.busy.store(false, Ordering::Release);
    if reply.send(response).is_err() {
        return None;
    }
    let mut caught = Some(caught);
    loop {
        if control.cancelled.load(Ordering::Acquire) || control.deadline.check().is_err() {
            break;
        }
        let Ok(job) = receiver.recv_timeout(control.deadline.remaining()) else {
            break;
        };
        let Job {
            operation,
            scope,
            input,
            dispatch,
            reply,
        } = job;
        if reply.is_closed() || control.cancelled.load(Ordering::Acquire) {
            break;
        }
        let result = catch_unwind(AssertUnwindSafe(|| -> crate::Result<bytes::Bytes> {
            control
                .deadline
                .check()
                .map_err(|_| Error::DeadlineExceeded)?;
            match operation {
                Operation::Status => {}
                Operation::Advance => {
                    caught = Some(caught.take().ok_or(Error::NotFound)?.advance()?);
                }
                Operation::Refresh => {
                    let receipt = caught.take().ok_or(Error::NotFound)?.refresh_active()?;
                    return db.encode_retention_read(&receipt, 4096, control.deadline);
                }
                Operation::Activate { key, expected } => {
                    let receipt = caught
                        .take()
                        .ok_or(Error::NotFound)?
                        .activate(&key, expected, &scope)?;
                    return db.encode_retention_read(&receipt, 2048, control.deadline);
                }
                Operation::Rollback { key, expected } => {
                    let receipt = caught
                        .take()
                        .ok_or(Error::NotFound)?
                        .rollback(&key, expected, &scope)?;
                    return db.encode_retention_read(&receipt, 2048, control.deadline);
                }
            }
            if control.cancelled.load(Ordering::Acquire) {
                return Err(Error::NotFound);
            }
            db.encode_retention_read(
                &RetentionCatchUpSessionResponse {
                    session: id,
                    observation: caught.as_ref().ok_or(Error::NotFound)?.response()?,
                },
                4096,
                control.deadline,
            )
        }));
        drop(input);
        drop(scope);
        let successful = matches!(result, Ok(Ok(_)));
        let response = match result {
            Ok(Ok(bytes)) => {
                drop(dispatch);
                super::super::response(bytes)
            }
            failure => {
                let error = match failure {
                    Ok(Err(error)) => error,
                    Err(_) => worker_error(),
                    _ => unreachable!(),
                };
                super::super::failure::encode(
                    &error,
                    super::super::failure::EmptyDetails {},
                    dispatch,
                    &CONTRACT,
                )
            }
        };
        // Only a reusable candidate can accept another command. Keep the slot
        // busy until Completion removes it on every terminal path.
        if !successful || caught.is_none() {
            return Some((reply, response));
        }
        control.busy.store(false, Ordering::Release);
        if reply.send(response).is_err() {
            break;
        }
    }
    // Native owner drops before returning to the outer Completion guard.
    None
}
