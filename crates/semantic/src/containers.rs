use super::*;

pub const FLATTENED_PROFILE: &str = "cognivium-jsonld-safe-3";
pub const CONTAINER_PROFILE: &str = "cognivium-jsonld-safe-2";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessingProfile {
    Legacy,
    Containers,
    Flattened,
    Direction,
    LanguageReset,
    Typed,
}

impl ProcessingProfile {
    pub const fn for_context(_context: &ActiveContext) -> Self {
        Self::Typed
    }

    pub const fn uses_flattening(self) -> bool {
        matches!(
            self,
            Self::Flattened | Self::Direction | Self::LanguageReset | Self::Typed
        )
    }

    pub const fn uses_direction(self) -> bool {
        matches!(self, Self::Direction | Self::LanguageReset | Self::Typed)
    }

    pub const fn uses_containers(self) -> bool {
        !matches!(self, Self::Legacy)
    }

    pub fn registered(name: &str, context: &ActiveContext) -> Result<Self> {
        match name {
            "" | SEMANTIC_PROFILE => Ok(Self::Legacy),
            DATATYPE_PROFILE => Ok(Self::Typed),
            LANGUAGE_PROFILE if context.terms.values().any(|term| term.language_reset) => {
                Ok(Self::LanguageReset)
            }
            DIRECTION_PROFILE => Ok(Self::Direction),
            FLATTENED_PROFILE => Ok(Self::Flattened),
            CONTAINER_PROFILE if context.terms.values().any(|term| term.container.is_some()) => {
                Ok(Self::Containers)
            }
            _ => Err(error(
                "SEMANTIC_PROFILE_MISMATCH",
                "unsupported processing profile for registered Context",
            )),
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Legacy => SEMANTIC_PROFILE,
            Self::Containers => CONTAINER_PROFILE,
            Self::Flattened => FLATTENED_PROFILE,
            Self::Direction => DIRECTION_PROFILE,
            Self::LanguageReset => LANGUAGE_PROFILE,
            Self::Typed => DATATYPE_PROFILE,
        }
    }
}

pub(super) struct ExpansionBudget {
    pub(super) profile: ProcessingProfile,
    remaining_values: usize,
    remaining_language_bytes: usize,
}

impl ExpansionBudget {
    pub(super) fn new(profile: ProcessingProfile, limits: SemanticLimits) -> Self {
        Self {
            profile,
            remaining_values: limits.max_values,
            remaining_language_bytes: limits.max_bytes,
        }
    }

    pub(super) fn consume(&mut self) -> Result<()> {
        self.remaining_values = self
            .remaining_values
            .checked_sub(1)
            .ok_or_else(|| error("SEMANTIC_LIMIT", "expanded value budget exceeded"))?;
        Ok(())
    }

    pub(super) fn language_map(
        &mut self,
        map: &Map<String, Value>,
        direction: Option<&str>,
        deadline: Deadline,
    ) -> Result<Value> {
        let mut values = Vec::new();
        for (language, items) in map {
            deadline.check()?;
            if language != "@none" && !export::valid_language_tag(language) {
                return Err(error("INVALID_JSONLD", "invalid language map key"));
            }
            for item in items
                .as_array()
                .map_or(std::slice::from_ref(items), Vec::as_slice)
            {
                deadline.check()?;
                self.consume()?;
                if item.is_null() {
                    continue;
                }
                let text = item.as_str().ok_or_else(|| {
                    error("INVALID_JSONLD", "language map requires strings or null")
                })?;
                let mut object = Map::new();
                if language != "@none" {
                    self.remaining_language_bytes = self
                        .remaining_language_bytes
                        .checked_sub(language.len())
                        .ok_or_else(|| {
                            error("SEMANTIC_LIMIT", "expanded language tags exceed byte limit")
                        })?;
                    object.insert(
                        "@language".into(),
                        Value::String(language.to_ascii_lowercase()),
                    );
                }
                if let Some(direction) = direction {
                    object.insert("@direction".into(), Value::String(direction.into()));
                }
                object.insert("@value".into(), Value::String(text.to_owned()));
                values.push(Value::Object(object));
            }
        }
        Ok(Value::Array(values))
    }

    pub(super) fn graph_items(
        &mut self,
        value: Value,
        deadline: Deadline,
        output: &mut Vec<Value>,
    ) -> Result<()> {
        deadline.check()?;
        match value {
            Value::Null => {}
            Value::Array(items) => {
                for item in items {
                    self.graph_items(item, deadline, output)?;
                }
            }
            Value::Object(ref node) if !node.contains_key("@value") => {
                self.consume()?;
                let mut graph = Map::new();
                graph.insert("@graph".into(), Value::Array(vec![value]));
                output.push(Value::Object(graph));
            }
            _ => {
                return Err(error(
                    "INVALID_JSONLD",
                    "graph container requires node objects",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(2))
    }

    fn context() -> ActiveContext {
        compile_context(
            &json!({"@context":{
                "@vocab":"urn:prop:", "g":{"@id":"urn:g","@container":"@graph"},
                "text":{"@id":"urn:text","@container":"@language"}
            }}),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    #[test]
    fn versioned_container_expansion_round_trips_without_reapplying_the_container() {
        let context = context();
        let limits = SemanticLimits::default();
        let source = json!({"@id":"urn:root","g":[{"@id":"urn:one"},{"@id":"urn:two"}],
            "text":{"@none":"raw","EN":["one", null, "two"],"fr":"trois"}});
        let latest = process_document(&source, &context, limits, deadline()).unwrap();
        assert_eq!(latest.profile, DATATYPE_PROFILE);
        assert_eq!(
            latest.expanded["urn:g"],
            json!([{"@graph":[{"@id":"urn:one"}]},{"@graph":[{"@id":"urn:two"}]}])
        );
        assert_eq!(
            latest.expanded["urn:text"],
            json!([{"@value":"raw"},{"@value":"one","@language":"en"},
            {"@value":"two","@language":"en"},{"@value":"trois","@language":"fr"}])
        );
        let compact = compact_document(&latest, &context, limits, deadline()).unwrap();
        assert_eq!(
            compact["text"],
            json!({"@none":"raw","en":["one","two"],"fr":"trois"})
        );
        assert_eq!(compact["g"], source["g"]);
        let mut shared_source = source.clone();
        shared_source["text"]
            .as_object_mut()
            .unwrap()
            .remove("@none");
        let old = process_document_for_profile(
            &shared_source,
            &context,
            limits,
            deadline(),
            ProcessingProfile::Legacy,
        )
        .unwrap();
        assert_eq!(old.profile, SEMANTIC_PROFILE);
        let compact_old = compact_document(&old, &context, limits, deadline()).unwrap();
        assert!(compact_old.get("g").is_none() && compact_old.get("text").is_none());
        assert_eq!(old.expanded["urn:g"][0], json!({"@id":"urn:one"}));
        assert_ne!(
            process_document(&shared_source, &context, limits, deadline())
                .unwrap()
                .dataset_digest,
            old.dataset_digest
        );
    }

    #[test]
    fn compact_containers_preserve_named_scope_order_and_mixed_value_types() {
        let limits = SemanticLimits::default();
        let ctx = compile_context(
            &json!({"@context":{
                "g":{"@id":"urn:g","@container":"@graph"},
                "aa":{"@id":"urn:t","@container":"@language"},
                "@language":"en"
            }}),
            limits,
        )
        .unwrap();
        let compact = |source| {
            let document = process_document(&source, &ctx, limits, deadline()).unwrap();
            compact_document(&document, &ctx, limits, deadline()).unwrap()
        };
        assert_eq!(
            compact(json!({"aa": {"en":["","repeat","repeat"],"@none":"plain"}})),
            json!({"aa":{"@none":"plain","en":["","repeat","repeat"]}})
        );
        assert_eq!(compact(json!({"aa":{},"g":[]})), json!({"aa":{},"g":[]}));
        for values in [
            json!([{"@value":"one","@language":"fr"},{"@value":"two","@language":"en"}]),
            json!([{"@value":"one","@language":"en"},{"@value":4}]),
            json!([{"@value":"one","@type":"urn:custom"}]),
            json!([{"@value":"one","@language":"bad_tag"}]),
        ] {
            let output = compact(json!({"urn:t":values}));
            assert!(output.get("urn:t").is_some(), "{output}");
        }
        let named = json!({"@id":"urn:named","@graph":[{"@id":"urn:node"}]});
        assert_eq!(compact(json!({"g":named})), json!({"g":named}));
        for graph in [
            named,
            json!({"@graph":[]}),
            json!({"@graph":[{"@id":"urn:a"},{"@id":"urn:b"}]}),
            json!({"@graph":[{"@id":"urn:a"}],"urn:extra":true}),
        ] {
            let output = compact(json!({"urn:g":graph}));
            assert!(output.get("urn:g").is_some(), "{output}");
        }
    }

    #[test]
    fn container_expansion_checks_language_values_and_generated_budget() {
        let ctx = context();
        let limits = SemanticLimits::default();
        for bad in [
            json!({"text":{"en":[true]}}),
            json!({"text":{"en":{"@value":"bad"}}}),
            json!({"g":[1]}),
        ] {
            assert_eq!(
                process_document(&bad, &ctx, limits, deadline())
                    .unwrap_err()
                    .code,
                "INVALID_JSONLD"
            );
        }
        let input = json!({"text":{"abcdefghijklmnopqrstuvwx":vec!["";100]}});
        assert_eq!(
            process_document(
                &input,
                &ctx,
                SemanticLimits {
                    max_bytes: 1024,
                    ..limits
                },
                deadline()
            )
            .unwrap_err()
            .code,
            "SEMANTIC_LIMIT"
        );
        let named = json!({"g":{"@id":"urn:n","@graph":[{"@id":"urn:person"}]}});
        let actual = process_document(&named, &ctx, limits, deadline()).unwrap();
        assert_eq!(actual.expanded["urn:g"][0]["@graph"][0]["@id"], "urn:n");
        assert!(ProcessingProfile::registered("cognivium-jsonld-safe-99", &ctx).is_err());
    }
}
