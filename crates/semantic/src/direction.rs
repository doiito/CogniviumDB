//! Direction declarations distinguish inheritance from an explicit null override.
use super::*;

pub const DIRECTION_PROFILE: &str = "cognivium-jsonld-safe-4";
pub const DIRECTION_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-3";

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DirectionMapping {
    #[default]
    Inherit,
    Clear,
    Ltr,
    Rtl,
}

impl DirectionMapping {
    pub(super) fn parse(value: Option<&Value>) -> Result<Self> {
        match value {
            None => Ok(Self::Inherit),
            Some(Value::Null) => Ok(Self::Clear),
            Some(value) => match value.as_str() {
                Some("ltr") => Ok(Self::Ltr),
                Some("rtl") => Ok(Self::Rtl),
                _ => Err(error(
                    "INVALID_CONTEXT",
                    "@direction must be ltr, rtl or null",
                )),
            },
        }
    }

    pub(super) fn inherited(&self) -> bool {
        *self == Self::Inherit
    }

    pub(super) fn value(self) -> Option<&'static str> {
        match self {
            Self::Ltr => Some("ltr"),
            Self::Rtl => Some("rtl"),
            _ => None,
        }
    }
}

pub(super) fn effective(
    context: &ActiveContext,
    term: Option<&TermDefinition>,
) -> Option<&'static str> {
    term.map(|term| term.direction)
        .filter(|direction| !direction.inherited())
        .unwrap_or(context.default_direction)
        .value()
}

pub(super) fn valid(value: &str) -> bool {
    matches!(value, "ltr" | "rtl")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn direction_is_literal_identity_and_compacts_only_with_matching_defaults() {
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let context = compile_context(
            &json!({"@context":{
                "@direction":"rtl","p":"urn:p","clear":{"@id":"urn:clear","@direction":null},
                "left":{"@id":"urn:left","@direction":"ltr"},
                "m":{"@id":"urn:m","@container":"@language"}
            }}),
            limits,
        )
        .unwrap();
        let input = json!({"@id":"urn:g","@graph":[{"@id":"urn:x","p":["abc",
            {"@value":"abc","@direction":"ltr"},{"@value":"abc"},{"@value":"abc","@direction":"rtl"}],
            "m":{"EN":"hello","@none":"raw"},"clear":"neutral","left":"left"}]});
        let doc = process_document(&input, &context, limits, deadline).unwrap();
        let node = &doc.flattened[0]["@graph"][0];
        assert_eq!(
            node["urn:p"],
            json!([{"@value":"abc","@direction":"rtl"},{"@value":"abc","@direction":"ltr"},{"@value":"abc"}])
        );
        assert_eq!(node["urn:clear"], json!([{"@value":"neutral"}]));
        assert_eq!(node["urn:left"][0]["@direction"], "ltr");
        let compact = compact_document(&doc, &context, limits, deadline).unwrap();
        assert_eq!(
            compact["@graph"][0]["p"],
            json!(["abc",{"@value":"abc","@direction":"ltr"},{"@value":"abc"},"abc"])
        );
        assert_eq!(
            compact["@graph"][0]["m"],
            json!({"@none":"raw","en":"hello"})
        );
        let q = export_nquads(&doc, &context, limits, 4096, deadline).unwrap();
        assert!(q.contains("\"hello\"^^<https://www.w3.org/ns/i18n#en_rtl> <urn:g> ."));
        assert!(q.contains("\"abc\"^^<https://www.w3.org/ns/i18n#_ltr> <urn:g> ."));
        assert!(q.contains("<urn:x> <urn:clear> \"neutral\" <urn:g> ."));
        assert!(export_nquads(&doc, &context, limits, q.len() - 1, deadline).is_err());
    }

    #[test]
    fn historical_export_suppresses_direction_and_registration_resets_are_scoped() {
        let limits = SemanticLimits::default();
        let ctx=compile_context(&json!({"@context":{"@direction":"rtl","p":"urn:p","m":{"@id":"urn:m","@container":"@language"}}}),limits).unwrap();
        let input = json!({"@id":"urn:x","p":"plain","m":{"fr":"texte"}});
        for profile in [ProcessingProfile::Containers, ProcessingProfile::Flattened] {
            let old =
                process_document_for_profile(&input, &ctx, limits, Deadline::unbounded(), profile)
                    .unwrap();
            let compact = compact_document(&old, &ctx, limits, Deadline::unbounded()).unwrap();
            assert_eq!(compact["p"], json!({"@value":"plain"}));
            assert_eq!(compact["urn:m"], json!({"@value":"texte","@language":"fr"}));
            let modern = process_document(&compact, &ctx, limits, Deadline::unbounded()).unwrap();
            assert_eq!(modern.dataset_digest, old.dataset_digest);
        }
        let reset = compile_context(
            &json!({"@context":[{"@direction":"rtl","p":"urn:p"},{"@direction":null}]}),
            limits,
        )
        .unwrap();
        assert_eq!(effective(&reset, None), None);
        assert!(
            compile_context(
                &json!({"@context":{"p":{"@id":"urn:p","@direction":"right"}}}),
                limits
            )
            .is_err()
        );
        for value in [
            json!({"@value":1,"@direction":"rtl"}),
            json!({"@value":"x","@direction":"ltr","@type":"urn:T"}),
            json!({"@value":"x","@direction":null}),
            json!({"@direction":"rtl"}),
        ] {
            assert_eq!(
                process_document(&json!({"p":value}), &ctx, limits, Deadline::unbounded())
                    .unwrap_err()
                    .code,
                "INVALID_JSONLD"
            );
        }
    }
}
