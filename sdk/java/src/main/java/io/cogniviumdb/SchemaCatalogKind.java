package io.cogniviumdb;

public enum SchemaCatalogKind {
    CONTEXT("/v1/schema/contexts/pages", "content_hash", false),
    SHAPE_SET("/v1/schema/shapes/pages", "shape_set_id", true),
    ONTOLOGY("/v1/schema/ontologies/pages", "ontology_id", true),
    PROJECTION_SET("/v1/schema/projections/pages", "projection_set_id", true);

    private final String path;
    private final String identityField;
    private final boolean generation;

    SchemaCatalogKind(String endpointPath, String field, boolean hasGeneration) {
        path = endpointPath;
        identityField = field;
        generation = hasGeneration;
    }

    String path() { return path; }
    String identityField() { return identityField; }
    boolean hasGeneration() { return generation; }
}
