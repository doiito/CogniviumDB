use serde_json::Value;

use crate::error::{TokenError, malformed};

pub(crate) fn parse_strict_json(
    bytes: &[u8],
    maximum_bytes: usize,
    maximum_depth: usize,
    maximum_nodes: usize,
) -> Result<Value, TokenError> {
    cognivium_strict_json::parse_strict_json(bytes, maximum_bytes, maximum_depth, maximum_nodes)
        .map_err(|_| malformed("JSON input is malformed, duplicated, or outside its boundary"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_parser_preserves_strict_common_boundaries() {
        let source = br#"{"items":[1,2,{"value":true}]}"#;
        assert!(parse_strict_json(source, source.len(), 4, 6).is_ok());
        assert!(parse_strict_json(source, source.len() - 1, 4, 6).is_err());
        assert!(parse_strict_json(source, source.len(), 3, 6).is_err());
        assert!(parse_strict_json(source, source.len(), 4, 5).is_err());
        for source in [
            br#"{"a":1,"\u0061":2}"#.as_slice(),
            b"\xef\xbb\xbf{}".as_slice(),
            b"{} true".as_slice(),
        ] {
            assert!(parse_strict_json(source, 64, 8, 16).is_err());
        }
    }
}
