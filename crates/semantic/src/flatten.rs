//! Flatten the registered expanded vocabulary, keeping every graph in its own node map.
use std::{borrow::Cow, collections::HashSet};

use super::*;

type Id<'a> = Cow<'a, str>;
type Graph<'a> = BTreeMap<Id<'a>, Node<'a>>;
const DEFAULT: &str = "@default";

#[derive(Clone, Eq, Hash, PartialEq)]
enum Member<'a> {
    Ref(Id<'a>),
    Type(&'a str),
    Literal(&'a Value, Option<&'a str>, Option<&'a str>, Option<&'a str>),
}

impl Member<'_> {
    fn render(self) -> Value {
        match self {
            Self::Ref(id) => serde_json::json!({"@id": id}),
            Self::Type(id) => Value::String(id.into()),
            Self::Literal(value, datatype, language, direction) => {
                let mut object = Map::new();
                object.insert("@value".into(), value.clone());
                if let Some(datatype) = datatype {
                    object.insert("@type".into(), Value::String(datatype.into()));
                }
                if let Some(language) = language {
                    object.insert("@language".into(), Value::String(language.into()));
                }
                if let Some(direction) = direction {
                    object.insert("@direction".into(), Value::String(direction.into()));
                }
                Value::Object(object)
            }
        }
    }
}

#[derive(Default)]
struct Property<'a> {
    ordered: Vec<Member<'a>>,
    seen: HashSet<Member<'a>>,
}

impl<'a> Property<'a> {
    fn add(&mut self, member: Member<'a>) {
        if self.seen.insert(member.clone()) {
            self.ordered.push(member);
        }
    }
}

#[derive(Default)]
struct Node<'a> {
    properties: BTreeMap<&'a str, Property<'a>>,
    graph: Option<Vec<Value>>,
}

struct NodeMap<'a> {
    graphs: BTreeMap<Id<'a>, Graph<'a>>,
    next_blank: usize,
    remaining: usize,
    deadline: Deadline,
}

pub(super) fn flatten(
    expanded: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Vec<Value>> {
    let mut map = NodeMap {
        graphs: BTreeMap::new(),
        next_blank: 0,
        remaining: limits.max_nodes,
        deadline,
    };
    let root = expanded
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("@graph"))
        .unwrap_or(expanded);
    map.collect_graph(&Cow::Borrowed(DEFAULT), root)?;
    let mut default = map.graphs.remove(DEFAULT).unwrap_or_default();
    for (name, nodes) in map.graphs {
        deadline.check()?;
        default.entry(name).or_default().graph = Some(render_graph(nodes, deadline)?);
    }
    let flattened = Value::Array(render_graph(default, deadline)?);
    validate_limits(&flattened, limits)?;
    deadline.check()?;
    let Value::Array(nodes) = flattened else {
        unreachable!()
    };
    Ok(nodes)
}

impl<'a> NodeMap<'a> {
    fn visit(&mut self) -> Result<()> {
        self.deadline.check()?;
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| error("SEMANTIC_LIMIT", "flattening work limit exceeded"))?;
        Ok(())
    }

    fn collect_graph(&mut self, graph: &Id<'a>, value: &'a Value) -> Result<()> {
        self.visit()?;
        match value {
            Value::Array(items) => {
                for item in items {
                    self.collect_graph(graph, item)?;
                }
            }
            Value::Object(node) if !node.contains_key("@value") => {
                let id = self.id_for(node);
                self.collect_node(graph, &id, node)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn id_for(&mut self, object: &'a Map<String, Value>) -> Id<'a> {
        match object.get("@id").and_then(Value::as_str) {
            Some(id) => Cow::Borrowed(id),
            None => {
                let id = format!("_:b{}", self.next_blank);
                self.next_blank += 1;
                Cow::Owned(id)
            }
        }
    }

    fn collect_node(
        &mut self,
        graph: &Id<'a>,
        id: &Id<'a>,
        object: &'a Map<String, Value>,
    ) -> Result<()> {
        for (key, value) in object {
            self.deadline.check()?;
            match key.as_str() {
                "@id" => {}
                "@graph" => {
                    self.graphs.entry(id.clone()).or_default();
                    self.collect_graph(id, value)?;
                }
                "@type" => {
                    for item in items(value) {
                        self.visit()?;
                        let ty = item.as_str().ok_or_else(|| {
                            error("INVALID_JSONLD", "invalid flattened node type")
                        })?;
                        self.property(graph, id, key).add(Member::Type(ty));
                    }
                }
                key if key.starts_with('@') => {
                    return Err(error(
                        "INVALID_JSONLD",
                        "unexpected node keyword in flattened graph",
                    ));
                }
                key => {
                    self.property(graph, id, key);
                    self.collect_members(graph, id, key, value)?;
                }
            }
        }
        Ok(())
    }

    fn property(&mut self, graph: &Id<'a>, id: &Id<'a>, key: &'a str) -> &mut Property<'a> {
        self.graphs
            .entry(graph.clone())
            .or_default()
            .entry(id.clone())
            .or_default()
            .properties
            .entry(key)
            .or_default()
    }

    fn collect_members(
        &mut self,
        graph: &Id<'a>,
        id: &Id<'a>,
        key: &'a str,
        value: &'a Value,
    ) -> Result<()> {
        for item in items(value) {
            self.visit()?;
            let member = match item {
                Value::Null => continue,
                Value::Array(_) => {
                    self.collect_members(graph, id, key, item)?;
                    continue;
                }
                Value::Object(object) if object.contains_key("@value") => {
                    let literal = &object["@value"];
                    if literal.is_null() {
                        continue;
                    }
                    let datatype = match object.get("@type") {
                        None => None,
                        Some(Value::String(ty)) => Some(ty.as_str()),
                        Some(Value::Array(types)) if types.len() == 1 => types[0].as_str(),
                        _ => {
                            return Err(error(
                                "INVALID_JSONLD",
                                "a flattened literal requires a single datatype",
                            ));
                        }
                    };
                    let language = object.get("@language").and_then(Value::as_str);
                    if datatype.is_some() && language.is_some() {
                        return Err(error(
                            "INVALID_JSONLD",
                            "a literal cannot have both datatype and language",
                        ));
                    }
                    Member::Literal(
                        literal,
                        datatype,
                        language,
                        object.get("@direction").and_then(Value::as_str),
                    )
                }
                Value::Object(node) => {
                    let child = self.id_for(node);
                    self.property(graph, id, key)
                        .add(Member::Ref(child.clone()));
                    self.collect_node(graph, &child, node)?;
                    continue;
                }
                _ => return Err(error("INVALID_JSONLD", "invalid expanded property member")),
            };
            self.property(graph, id, key).add(member);
        }
        Ok(())
    }
}

fn items(value: &Value) -> &[Value] {
    value
        .as_array()
        .map_or(std::slice::from_ref(value), Vec::as_slice)
}

fn render_graph(graph: Graph<'_>, deadline: Deadline) -> Result<Vec<Value>> {
    let mut result = Vec::with_capacity(graph.len());
    for (id, node) in graph {
        deadline.check()?;
        let mut object = Map::new();
        object.insert("@id".into(), Value::String(id.into_owned()));
        for (key, property) in node.properties {
            let mut values = Vec::with_capacity(property.ordered.len());
            for member in property.ordered {
                deadline.check()?;
                values.push(member.render());
            }
            object.insert(key.into(), Value::Array(values));
        }
        if let Some(graph) = node.graph {
            object.insert("@graph".into(), Value::Array(graph));
        }
        result.push(Value::Object(object));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(2))
    }

    #[test]
    fn definitions_merge_only_in_their_graph_and_consumers_read_the_merged_node() {
        let limits = SemanticLimits::default();
        let context = compile_context(&json!({"@context":{}}), limits).unwrap();
        let source = json!([
            {"@id":"urn:parent","urn:child":{"@id":"urn:x","@type":"urn:Person","urn:p":"one"}},
            {"@id":"urn:x","urn:q":2,"urn:p":["one","two"]},
            {"@id":"urn:g","@graph":[{"@id":"urn:x","urn:p":"named"}]}
        ]);
        let doc = process_document(&source, &context, limits, deadline()).unwrap();
        assert_eq!(doc.profile, DATATYPE_PROFILE);
        assert_eq!(doc.flattened, json!([
            {"@id":"urn:g","@graph":[{"@id":"urn:x","urn:p":[{"@value":"named"}]}]},
            {"@id":"urn:parent","urn:child":[{"@id":"urn:x"}]},
            {"@id":"urn:x","@type":["urn:Person"],"urn:p":[{"@value":"one"},{"@value":"two"}],"urn:q":[{"@value":2}]}
        ]).as_array().unwrap().as_slice());
        let old = process_document_for_profile(
            &source,
            &context,
            limits,
            deadline(),
            ProcessingProfile::Legacy,
        )
        .unwrap();
        assert_eq!(doc.dataset_digest, old.dataset_digest);
        assert_ne!(doc.flattened, old.flattened);
        let ontology = compile_ontology(
            &json!({"axioms":[{"kind":"subclass","subject":"urn:Person","object":"urn:Agent"}]}),
            limits,
            deadline(),
        )
        .unwrap();
        let inferred = infer_document(&doc, &ontology, limits, deadline()).unwrap();
        assert_eq!(inferred.len(), 1);
        assert_eq!(inferred[0].subject, "urn:x");
        let projection = compile_projection_at_deadline(&json!({"rules":[{"rule_id":"r","target_type":"urn:Person","target_kind":"Person",
            "fields":[{"source":"urn:q","target":"count","datatype":"integer","cardinality":"one","required":true}]}]}),limits,deadline()).unwrap();
        let rows = execute_projection(&doc, None, &projection, limits, deadline()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields["count"], 2);
    }

    #[test]
    fn null_properties_and_empty_value_arrays_have_distinct_graphs() {
        let limits = SemanticLimits::default();
        let ctx = compile_context(&json!({"@context":{}}), limits).unwrap();
        for item in [Value::Null, json!({"@value":null})] {
            let source = json!({"@id":"urn:x","urn:p":item});
            assert!(
                process_document(&source, &ctx, limits, deadline())
                    .unwrap()
                    .flattened
                    .is_empty()
            );
            let array = json!({"@id":"urn:x","urn:p":[item]});
            let new = process_document(&array, &ctx, limits, deadline()).unwrap();
            assert_eq!(new.flattened, vec![json!({"@id":"urn:x","urn:p":[]})]);
            assert_eq!(
                compact_document(&new, &ctx, limits, deadline()).unwrap(),
                new.flattened[0]
            );
            let old = process_document_for_profile(
                &source,
                &ctx,
                limits,
                deadline(),
                ProcessingProfile::Legacy,
            )
            .unwrap();
            assert!(old.flattened[0].get("urn:p").is_some());
        }
    }

    #[test]
    fn anonymous_graphs_empty_graphs_and_cycles_keep_identity_and_order() {
        let limits = SemanticLimits::default();
        let ctx = compile_context(&json!({"@context":{}}), limits).unwrap();
        let source = json!({"@graph":[{"@id":"urn:x","urn:p":[{"@id":"urn:x","urn:p":{"@id":"urn:z"}},{"urn:k":"one"},{}]},
            {"@id":"urn:outer","@graph":[{"@id":"urn:empty","@graph":[]}]},{"@id":"urn:ref"}]});
        let doc = process_document(&source, &ctx, limits, deadline()).unwrap();
        assert_eq!(doc.flattened, json!([
            {"@id":"_:b0","urn:k":[{"@value":"one"}]},{"@id":"urn:empty","@graph":[]},{"@id":"urn:outer","@graph":[]},
            {"@id":"urn:x","urn:p":[{"@id":"urn:x"},{"@id":"urn:z"},{"@id":"_:b0"},{"@id":"_:b1"}]}
        ]).as_array().unwrap().as_slice());
        let short = SemanticLimits {
            max_bytes: 18,
            ..limits
        };
        assert_eq!(
            flatten(&doc.expanded, short, deadline()).unwrap_err().code,
            "SEMANTIC_LIMIT"
        );
        assert_eq!(
            flatten(&doc.expanded, limits, Deadline::after(Duration::ZERO))
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
    }
}
