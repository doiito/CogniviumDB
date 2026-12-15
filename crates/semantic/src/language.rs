use super::*;

pub const LANGUAGE_PROFILE: &str = "cognivium-jsonld-safe-5";
pub const LANGUAGE_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-4";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContextRules {
    Legacy,
    LanguageReset,
    Current,
}

impl ContextRules {
    pub(crate) fn registered(profile: &str) -> Result<Self> {
        match profile {
            "" | SEMANTIC_PROFILE | CONTAINER_PROFILE | FLATTENED_PROFILE | DIRECTION_PROFILE => {
                Ok(Self::Legacy)
            }
            LANGUAGE_PROFILE => Ok(Self::LanguageReset),
            DATATYPE_PROFILE => Ok(Self::Current),
            _ => Err(error(
                "SEMANTIC_PROFILE_MISMATCH",
                "unsupported registered Context processing profile",
            )),
        }
    }
}

pub fn compile_registered_context(
    document: &Value,
    limits: SemanticLimits,
    profile: &str,
) -> Result<ActiveContext> {
    compile_context_at_deadline(
        document,
        limits,
        Deadline::unbounded(),
        ContextRules::registered(profile)?,
    )
}

pub(super) fn effective<'a>(
    context: &'a ActiveContext,
    term: Option<&'a TermDefinition>,
    profile: ProcessingProfile,
) -> Option<&'a str> {
    if matches!(
        profile,
        ProcessingProfile::LanguageReset | ProcessingProfile::Typed
    ) && term.is_some_and(|term| term.language_reset)
    {
        return None;
    }
    term.and_then(|term| term.language.as_deref())
        .or(context.default_language.as_deref())
}

// A historical protected redefinition may have compared a missing mapping
// equal to an explicit reset. Remove only term-level resets from the wire copy
// so an independent processor can consume that historical Context.
pub(super) fn normalize_legacy_context(local: &mut Value, deadline: Deadline) -> Result<()> {
    deadline.check()?;
    match local {
        Value::Array(members) => {
            for member in members {
                normalize_legacy_context(member, deadline)?;
            }
        }
        Value::Object(definitions) => {
            for (key, definition) in definitions {
                deadline.check()?;
                if !key.starts_with('@')
                    && let Some(term) = definition.as_object_mut()
                    && term.get("@language").is_some_and(Value::is_null)
                {
                    term.remove("@language");
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn language_clear_inherits_direction_and_respects_literal_type() {
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let raw = json!({"@context":{"@language":"en","@direction":"rtl","p":{"@id":"urn:p","@language":null},
            "q":"urn:q","f":{"@id":"urn:f","@language":"fr","@direction":null},
            "m":{"@id":"urn:m","@language":null,"@container":"@language"},
            "t":{"@id":"urn:t","@type":"urn:type"},"i":{"@id":"urn:i","@type":"@id"}}});
        let context = compile_context(&raw, limits).unwrap();
        let input = json!({"@id":"urn:x","p":["abc",7,{"@value":"other","@language":"de"}],
            "q":"abc","f":"abc","m":{"fr":"mapped","@none":"neutral"},"t":"typed","i":"urn:y"});
        let doc = process_document(&input, &context, limits, deadline).unwrap();
        assert_eq!(doc.profile, DATATYPE_PROFILE);
        assert_eq!(
            doc.expanded["urn:p"],
            json!([{"@value":"abc","@direction":"rtl"},{"@value":7},{"@value":"other","@language":"de"}])
        );
        assert_eq!(
            doc.expanded["urn:q"][0],
            json!({"@value":"abc","@language":"en","@direction":"rtl"})
        );
        assert_eq!(
            doc.expanded["urn:f"][0],
            json!({"@value":"abc","@language":"fr"})
        );
        assert_eq!(
            doc.expanded["urn:t"][0],
            json!({"@value":"typed","@type":"urn:type"})
        );
        assert_eq!(doc.expanded["urn:i"][0], json!({"@id":"urn:y"}));
        assert!(
            doc.expanded["urn:m"]
                .as_array()
                .unwrap()
                .contains(&json!({"@value":"mapped","@language":"fr","@direction":"rtl"}))
        );
        let compact = compact_document(&doc, &context, limits, deadline).unwrap();
        assert_eq!(compact["p"], input["p"]);
        for profile in [
            ProcessingProfile::Legacy,
            ProcessingProfile::Containers,
            ProcessingProfile::Flattened,
            ProcessingProfile::Direction,
        ] {
            let scalar = json!({"@id":"urn:x","p":"abc"});
            let old =
                process_document_for_profile(&scalar, &context, limits, deadline, profile).unwrap();
            assert_eq!(old.expanded["urn:p"][0]["@language"], "en");
            let wire = compact_document(&old, &context, limits, deadline).unwrap();
            assert_eq!(wire["p"]["@language"], "en");
            assert_eq!(
                process_document(&wire, &context, limits, deadline)
                    .unwrap()
                    .dataset_digest,
                old.dataset_digest
            );
        }
    }

    #[test]
    fn protected_reset_is_versioned_even_when_later_definition_inherits() {
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let absent = json!({"@id":"urn:p"});
        let reset = json!({"@id":"urn:p","@language":null});
        for (a, b) in [(&absent, &reset), (&reset, &absent)] {
            let raw = json!({"@context":[{"@protected":true,"@language":"en","p":a},{"p":b}]});
            assert_eq!(
                compile_context(&raw, limits).unwrap_err().code,
                "PROTECTED_TERM"
            );
            let old = compile_registered_context(&raw, limits, DIRECTION_PROFILE).unwrap();
            let input = json!({"@id":"urn:x","p":"abc"});
            let doc = process_document_for_profile(
                &input,
                &old,
                limits,
                deadline,
                ProcessingProfile::Direction,
            )
            .unwrap();
            let wire: Value = serde_json::from_str(
                &export_compacted_json_ld(&doc, &old, &raw, limits, 4096, deadline).unwrap(),
            )
            .unwrap();
            assert_eq!(wire["@context"][0]["@language"], "en");
            assert_eq!(wire["@context"][0]["p"], absent);
            assert_eq!(wire["@context"][1]["p"], absent);
            assert_eq!(
                semantic_export_profile(&doc, &old, true),
                LANGUAGE_EXPORT_PROFILE
            );
            let external = compile_context(&wire, limits).unwrap();
            let body = json!({"@id":"urn:x","p":wire["p"]});
            assert_eq!(
                process_document(&body, &external, limits, deadline)
                    .unwrap()
                    .dataset_digest,
                doc.dataset_digest
            );
            let different = json!({"@context":[{"@protected":true,"p":a},{"p":{"@id":"urn:other","@language":null}}]});
            assert!(compile_registered_context(&different, limits, DIRECTION_PROFILE).is_err());
        }
        let same = json!({"@context":[{"@protected":true,"p":reset},{"p":reset}]});
        assert!(compile_context(&same, limits).is_ok());
    }
}
