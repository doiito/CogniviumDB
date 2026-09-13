use super::*;

#[derive(Debug, Default)]
pub(crate) struct SemanticState {
    pub contexts: HashMap<(String, String), ContextRecord>,
    pub active_contexts: HashMap<(String, String), String>,
    pub shape_sets: BTreeMap<(String, String, u64), ShapeSetRecord>,
    pub active_shape_sets: BTreeMap<(String, String), u64>,
    pub compiled_shapes: BTreeMap<(String, String, u64), CompiledShapeSet>,
    pub ontologies: BTreeMap<(String, String, u64), OntologyRecord>,
    pub active_ontologies: BTreeMap<(String, String), u64>,
    pub compiled_ontologies: BTreeMap<(String, String, u64), CompiledOntology>,
    pub projection_sets: BTreeMap<(String, String, u64), ProjectionSetRecord>,
    pub active_projection_sets: BTreeMap<(String, String), u64>,
    pub compiled_projection_sets: BTreeMap<(String, String, u64), CompiledProjectionSet>,
    pub semantic_documents: HashMap<String, SemanticDocumentRecord>,
    pub semantic_document_versions: Vec<SemanticDocumentRecord>,
    pub derived_semantics: Vec<DerivedSemanticRecord>,
    pub projection_rows: Vec<TypedProjectionRecord>,
}
