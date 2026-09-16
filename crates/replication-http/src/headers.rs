use reqwest::header::{HeaderMap, HeaderName};

use crate::ReplicationHttpError;

pub(crate) fn required<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<&'a str, ReplicationHttpError> {
    let name = HeaderName::from_static(name);
    let mut values = headers.get_all(&name).iter();
    let value = values
        .next()
        .ok_or_else(|| ReplicationHttpError::protocol(format!("missing {name} header")))?;
    if values.next().is_some() {
        return Err(ReplicationHttpError::protocol(format!(
            "duplicate {name} header"
        )));
    }
    value
        .to_str()
        .map_err(|_| ReplicationHttpError::protocol(format!("invalid {name} header")))
}

pub(crate) fn required_u64(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<u64, ReplicationHttpError> {
    required(headers, name)?
        .parse()
        .map_err(|_| ReplicationHttpError::protocol(format!("invalid {name} header")))
}

pub(crate) fn required_u32(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<u32, ReplicationHttpError> {
    required(headers, name)?
        .parse()
        .map_err(|_| ReplicationHttpError::protocol(format!("invalid {name} header")))
}

pub(crate) fn exact(
    headers: &HeaderMap,
    name: &'static str,
    expected: &str,
) -> Result<(), ReplicationHttpError> {
    let actual = required(headers, name)?;
    if actual == expected {
        Ok(())
    } else {
        Err(ReplicationHttpError::protocol(format!(
            "{name} header disagrees with the replication contract"
        )))
    }
}
