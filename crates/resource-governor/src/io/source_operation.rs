//! Select an already-owned input account without replacing caller authority.
use super::*;

impl DeviceIoGovernor {
    /// Combines a publisher fallback with an original per-input account.
    /// Both must use the same domain. Explicit/TLS accounts must agree; an
    /// unobserved side inherits the observed side, preserving readonly and all
    /// earliest endpoints. No scope, observer, allowance or pool is created.
    pub fn for_source_operation(&self, source: &Self) -> Result<Self> {
        if !self.shares_domain(source) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "backup input and caller use different I/O domains",
            ));
        }
        self.check_operation_available()?;
        source.check_operation_available()?;
        let caller = scoped_operation::resolve(self)?;
        let input = scoped_operation::resolve(source)?;
        if let (Some(caller), Some(input)) = (&caller, &input)
            && !caller.shares_account(input)
        {
            return Err(StableError::new(
                "IO_OPERATION_CONFLICT",
                "original input and caller I/O accounts disagree",
            ));
        }
        let deadline = scoped_operation::deadline(self)?
            .into_iter()
            .chain(scoped_operation::deadline(source)?)
            .min();
        let bound = Self(self.0.clone(), input.or(caller), deadline);
        bound.check_operation_available()?;
        Ok(bound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IoContext, stream_io::metadata_result_operation};
    use std::time::Duration;

    fn limits() -> DeviceIoOperationLimits {
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 2,
        }
    }

    #[test]
    fn source_and_unobserved_fallback_share_exact_readonly_account_without_refill() {
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(512);
        let (source, observer) = base
            .observe_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        let first = base.for_source_operation(&source).unwrap();
        let second = source.for_source_operation(&base).unwrap();
        assert_eq!(
            first.capture_write_operation().unwrap_err().code,
            "IO_OPERATION_READ_ONLY"
        );
        metadata_result_operation(&first, IoContext::bulk(), || Ok(())).unwrap();
        metadata_result_operation(&second, IoContext::bulk(), || Ok(())).unwrap();
        assert!(
            metadata_result_operation(&first, IoContext::bulk(), || Ok(()))
                .unwrap_err()
                .code
                .starts_with("IO_OPERATION_")
        );
        assert_eq!(observer.receipt().unwrap().metadata_operations, 2);
        assert_eq!(memory.usage().used, 512);
    }

    #[test]
    fn source_binding_refuses_foreign_domain_account_and_active_tls_account() {
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let foreign = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        assert_eq!(
            base.for_source_operation(&foreign).unwrap_err().code,
            "IO_OPERATION_DOMAIN"
        );
        let memory = SharedMemoryBudget::new(1024);
        let (one, _) = base
            .observe_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        let (two, _) = base
            .observe_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        assert_eq!(
            one.for_source_operation(&two).unwrap_err().code,
            "IO_OPERATION_CONFLICT"
        );
        drop(one);
        drop(two);
        let scope = base
            .observe_scoped_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        let (other, _) = base
            .observe_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        scope
            .run(|| {
                assert_eq!(
                    base.for_source_operation(&other).unwrap_err().code,
                    "IO_OPERATION_CONFLICT"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn original_source_and_caller_endpoints_intersect_and_expiry_is_not_renewed() {
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let early = Deadline::after(Duration::from_secs(30));
        let late = Deadline::after(Duration::from_secs(60));
        let mut source = base.clone();
        source.2 = Some(early);
        let mut caller = base.clone();
        caller.2 = Some(late);
        assert_eq!(
            caller
                .for_source_operation(&source)
                .unwrap()
                .operation_deadline(late)
                .unwrap(),
            early
        );
        assert_eq!(
            source
                .for_source_operation(&caller)
                .unwrap()
                .operation_deadline(late)
                .unwrap(),
            early
        );
        source.2 = Some(Deadline::after(Duration::ZERO));
        assert_eq!(
            caller.for_source_operation(&source).unwrap_err().code,
            "IO_ADMISSION_TIMEOUT"
        );
        assert_eq!(
            source.for_source_operation(&caller).unwrap_err().code,
            "IO_ADMISSION_TIMEOUT"
        );
    }
}
