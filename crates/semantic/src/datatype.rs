//! Resolve a literal datatype at its declaration site. Earlier Context layers
//! hold resolved mappings, while forward references use this layer's raw terms.
use super::*;

pub const DATATYPE_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-5";
pub const DATATYPE_PROFILE: &str = "cognivium-jsonld-safe-6";

pub(super) struct Vocabulary<'a> {
    pub terms: &'a BTreeMap<String, TermDefinition>,
    pub definitions: Option<&'a Map<String, Value>>,
    pub vocab: Option<&'a str>,
}

impl<'a> From<&'a ActiveContext> for Vocabulary<'a> {
    fn from(context: &'a ActiveContext) -> Self {
        Self {
            terms: &context.terms,
            definitions: None,
            vocab: context.vocab.as_deref(),
        }
    }
}

struct Mapping<'a> {
    iri: &'a str,
    prefix: bool,
    resolved: bool,
}

impl<'a> Vocabulary<'a> {
    fn mapping(&self, term: &str) -> Option<Mapping<'a>> {
        if let Some(raw) = self.definitions.and_then(|defs| defs.get(term)) {
            let iri = raw.as_str().or_else(|| raw.get("@id")?.as_str())?;
            let prefix = raw
                .get("@prefix")
                .and_then(Value::as_bool)
                .unwrap_or_else(|| raw.is_string() && implicit_prefix(iri));
            return Some(Mapping {
                iri,
                prefix,
                resolved: false,
            });
        }
        let def = self.terms.get(term)?;
        Some(Mapping {
            iri: &def.iri,
            prefix: def.prefix,
            resolved: true,
        })
    }

    pub(super) fn resolve(
        &self,
        input: &str,
        datatype: bool,
        max_bytes: usize,
        max_depth: usize,
    ) -> Result<String> {
        let mut base = input;
        let mut suffixes = Vec::new();
        if datatype && input.starts_with('@') {
            return Err(error(
                "INVALID_JSONLD",
                "literal datatype requires a named IRI",
            ));
        }
        if datatype && let Some(mapping) = self.mapping(input) {
            base = mapping.iri;
            if mapping.resolved {
                return join_iri(base, &[], max_bytes);
            }
        }
        while let Some((prefix, suffix)) = base.split_once(':') {
            if suffix.starts_with("//") {
                break;
            }
            let Some(mapping) = self.mapping(prefix).filter(|m| m.prefix) else {
                break;
            };
            if suffixes.len() >= max_depth || mapping.iri == base {
                return Err(error(
                    "INVALID_CONTEXT",
                    "cyclic or too deep IRI prefix mapping",
                ));
            }
            suffixes.push(suffix);
            base = mapping.iri;
            if mapping.resolved {
                break;
            }
        }
        if datatype && !base.contains(':') && !base.starts_with('@') {
            suffixes.push(base);
            base = self
                .vocab
                .ok_or_else(|| error("UNMAPPED_TERM", "datatype has no vocabulary mapping"))?;
        }
        join_iri(base, &suffixes, max_bytes)
    }
}

pub(super) fn implicit_prefix(iri: &str) -> bool {
    iri.ends_with([':', '/', '?', '#', '[', ']', '@'])
}

fn join_iri(base: &str, suffixes: &[&str], max_bytes: usize) -> Result<String> {
    let bytes = suffixes
        .iter()
        .try_fold(base.len(), |len, suffix| len.checked_add(suffix.len()))
        .filter(|len| *len <= max_bytes)
        .ok_or_else(|| {
            error(
                "SEMANTIC_LIMIT",
                "resolved Context or datatype IRI exceeds byte budget",
            )
        })?;
    let mut iri = String::with_capacity(bytes);
    iri.push_str(base);
    for suffix in suffixes.iter().rev() {
        iri.push_str(suffix);
    }
    if !valid_named_iri(&iri) {
        return Err(error(
            "INVALID_JSONLD",
            "datatype or term mapping requires a valid named IRI",
        ));
    }
    Ok(iri)
}

pub(super) fn bind_term(
    term: &mut TermDefinition,
    raw: &Value,
    scope: Vocabulary<'_>,
    limits: SemanticLimits,
    growth: &mut usize,
) -> Result<()> {
    if !term.iri.starts_with('@') {
        bind(&mut term.iri, false, &scope, limits, growth)?;
        if raw.is_string() {
            term.prefix = implicit_prefix(&term.iri);
        }
    }
    if let Some(ty) = &mut term.type_mapping
        && !matches!(ty.as_str(), "@id" | "@vocab")
    {
        bind(ty, true, &scope, limits, growth)?;
    }
    Ok(())
}

fn bind(
    value: &mut String,
    datatype: bool,
    scope: &Vocabulary<'_>,
    limits: SemanticLimits,
    growth: &mut usize,
) -> Result<()> {
    let remaining = limits.max_bytes.saturating_sub(*growth);
    let iri = scope.resolve(
        value,
        datatype,
        value.len().saturating_add(remaining).min(limits.max_bytes),
        limits.max_depth,
    )?;
    *growth += iri.len().saturating_sub(value.len());
    *value = iri;
    Ok(())
}

pub(super) fn explicit_type(
    value: &Value,
    context: &ActiveContext,
    limits: SemanticLimits,
) -> Result<Value> {
    let raw = match value {
        Value::Array(values) if values.len() == 1 => &values[0],
        raw => raw,
    };
    let ty = raw
        .as_str()
        .ok_or_else(|| error("INVALID_JSONLD", "a literal requires one string datatype"))?;
    Vocabulary::from(context)
        .resolve(ty, true, limits.max_bytes, limits.max_depth)
        .map(Value::String)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use serde_json::json;

    #[test]
    fn typed_spellings_share_the_complete_dataset_and_keep_node_types() {
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let raw = json!({"@context":[{"p":{"@id":"urn:p","@type":"D"},"D":"z:code","z":{"@id":"urn:first:","@prefix":true},"t":"@type","v":"@value"},
            {"z":{"@id":"urn:second:","@prefix":true},"@vocab":"urn:first:"}]});
        let ctx = compile_context(&raw, limits).unwrap();
        assert_eq!(
            ctx.terms["p"].type_mapping.as_deref(),
            Some("urn:first:code")
        );
        let run = |value: Value| {
            process_document(&json!({"@id":"urn:g","@graph":[{"@id":"urn:x","@type":["urn:A","urn:B"],"p":value}]}),&ctx,limits,deadline).unwrap()
        };
        let expected = run(json!("x"));
        for v in [
            json!({"@value":"x","@type":"urn:first:code"}),
            json!({"v":"x","t":"D"}),
            json!({"@type":["code"],"@value":"x"}),
        ] {
            assert_eq!(run(v), expected);
        }
        assert_eq!(
            expected.expanded["@graph"][0]["@type"],
            json!(["urn:A", "urn:B"])
        );
        assert_eq!(
            expected.expanded["@graph"][0]["urn:p"][0]["@type"],
            "urn:first:code"
        );
        let different = run(json!({"@value":"x","@type":"z:code"}));
        assert_ne!(different.dataset_digest, expected.dataset_digest);
        let compact = compact_document(&different, &ctx, limits, deadline).unwrap();
        assert_eq!(compact["@graph"][0]["p"]["@type"], "z:code");
        assert_eq!(
            semantic_export_profile(&different, &ctx, true),
            DATATYPE_EXPORT_PROFILE
        );
        assert!(
            export_nquads(&different, &ctx, limits, 8192, deadline)
                .unwrap()
                .contains("\"x\"^^<urn:second:code> <urn:g>")
        );
    }

    #[test]
    fn invalid_typed_values_and_cycles_fail_before_export() {
        let limits = SemanticLimits::default();
        let raw = json!({"@context":{"p":"urn:p","ty":"@type"}});
        let ctx = compile_context(&raw, limits).unwrap();
        let run =
            |value| process_document(&json!({"p":value}), &ctx, limits, Deadline::unbounded());
        for value in [
            json!({"@value":"x","@type":"urn:T","@language":"en"}),
            json!({"@value":"x","@type":"urn:T","@direction":"rtl"}),
            json!({"@value":"x","@type":[]}),
            json!({"@value":"x","@type":["urn:A","urn:B"]}),
            json!({"@value":"x","@type":"@id"}),
            json!({"@value":"x","@type":"_:b"}),
            json!({"@value":"x","@type":"urn:bad iri"}),
            json!({"@value":"x","ty":"urn:A","@type":null}),
        ] {
            assert!(run(value).is_err());
        }
        assert_eq!(
            run(json!({"@value":"x","@type":null})).unwrap().expanded["urn:p"],
            json!([{"@value":"x"}])
        );
        let cyc = json!({"@context":{"p":{"@id":"urn:p","@type":"a:T"},"a":{"@id":"b:one/","@prefix":true},"b":{"@id":"a:two/","@prefix":true}}});
        assert!(compile_context(&cyc, limits).is_err());
        let protected = json!({"@context":[{"p":{"@id":"urn:p","@type":"ns:T","@protected":true},"ns":"https://old.example/"},{"p":{"@id":"urn:p","@type":"ns:T","@protected":true},"ns":"https://new.example/"}]});
        assert_eq!(
            compile_context(&protected, limits).unwrap_err().code,
            "PROTECTED_TERM"
        );
        assert!(compile_registered_context(&protected, limits, DIRECTION_PROFILE).is_ok());
    }

    #[test]
    fn datatype_growth_is_prepaid_and_limited_at_registration() {
        let deadline = Deadline::unbounded();
        let ns = format!("https://example/{}/", "x".repeat(900));
        let mut definitions = Map::new();
        definitions.insert("ns".into(), Value::String(ns));
        for i in 0..8 {
            definitions.insert(
                format!("p{i}"),
                json!({"@id":format!("urn:p{i}"),"@type":"ns:T"}),
            );
        }
        let raw = json!({"@context":definitions});
        let limits = SemanticLimits {
            max_bytes: 2048,
            ..Default::default()
        };
        let budget = SharedMemoryBudget::new(1 << 20);
        assert_eq!(
            plan_context_compilation(&raw, limits, deadline, &budget)
                .unwrap_err()
                .code,
            "SEMANTIC_LIMIT"
        );
        assert_eq!(budget.usage().used, 0);
        let limits = SemanticLimits::default();
        let plan = plan_context_compilation(&raw, limits, deadline, &budget).unwrap();
        let short = SharedMemoryBudget::new(plan.planning_bytes() - 1);
        assert!(plan.execute(&raw, limits, deadline, &short).is_err());
        let admitted = plan.execute(&raw, limits, deadline, &budget).unwrap();
        assert_eq!(admitted.context(), &compile_context(&raw, limits).unwrap());
        drop(admitted);
        assert_eq!(budget.usage().used, 0);
    }
}
