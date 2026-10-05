mod analytics_oracle;
mod executor;
mod oracle;
mod registry;

#[cfg(test)]
pub(crate) use executor::collect_active_expectations;
pub(crate) use executor::execute;
pub(crate) use oracle::{ActiveIndexExpectations, GraphAnalyticsEvidence};
