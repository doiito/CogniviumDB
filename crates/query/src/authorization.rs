use super::*;
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_QUERY_AUTHORIZATION_FIELDS: usize = 64;
pub const QUERY_AUTHORIZATION_PROFILE: &str = "cognivium.query-authorization.v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueryAuthorizationTarget {
    alias: String,
    entity: EntityKind,
    entire_object: bool,
    fields: Vec<String>,
}

impl QueryAuthorizationTarget {
    pub fn alias(&self) -> &str {
        &self.alias
    }

    pub fn entity(&self) -> EntityKind {
        self.entity
    }

    pub fn requires_entire_object(&self) -> bool {
        self.entire_object
    }

    pub fn fields(&self) -> &[String] {
        &self.fields
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryRelationshipDirection {
    Outgoing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueryRelationshipAuthorization {
    kind: RelationshipKind,
    direction: QueryRelationshipDirection,
    source_alias: String,
    target_alias: String,
}

impl QueryRelationshipAuthorization {
    pub fn kind(&self) -> RelationshipKind {
        self.kind
    }

    pub fn direction(&self) -> QueryRelationshipDirection {
        self.direction
    }

    pub fn source_alias(&self) -> &str {
        &self.source_alias
    }

    pub fn target_alias(&self) -> &str {
        &self.target_alias
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[must_use]
pub struct QueryAuthorizationPlan {
    profile: String,
    targets: Vec<QueryAuthorizationTarget>,
    relationship: Option<QueryRelationshipAuthorization>,
    digest: Digest,
}

impl QueryAuthorizationPlan {
    pub fn profile(&self) -> &str {
        &self.profile
    }

    pub fn targets(&self) -> &[QueryAuthorizationTarget] {
        &self.targets
    }

    pub fn relationship(&self) -> Option<&QueryRelationshipAuthorization> {
        self.relationship.as_ref()
    }

    pub fn digest(&self) -> &Digest {
        &self.digest
    }
}

struct TargetBuilder {
    entity: EntityKind,
    entire_object: bool,
    fields: BTreeSet<String>,
}

impl BoundQuery {
    /// Recomputes the canonical object/field access required by this bound
    /// query. Network callers cannot supply or narrow this manifest.
    pub fn authorization_plan(&self) -> Result<QueryAuthorizationPlan> {
        validate_alias(&self.primary_alias)?;
        if self.entity == EntityKind::Evidence {
            return Err(authorization_error(
                "Evidence cannot be the primary authorization target",
            ));
        }
        let mut targets = BTreeMap::from([(
            self.primary_alias.clone(),
            TargetBuilder {
                entity: self.entity,
                entire_object: false,
                fields: BTreeSet::new(),
            },
        )]);
        let relationship = self
            .relationship
            .as_ref()
            .map(|relationship| {
                validate_relationship(self, relationship)?;
                targets.insert(
                    relationship.alias.clone(),
                    TargetBuilder {
                        entity: relationship.entity,
                        entire_object: false,
                        fields: BTreeSet::new(),
                    },
                );
                Ok(QueryRelationshipAuthorization {
                    kind: relationship.kind,
                    direction: QueryRelationshipDirection::Outgoing,
                    source_alias: self.primary_alias.clone(),
                    target_alias: relationship.alias.clone(),
                })
            })
            .transpose()?;

        validate_redundant_projection_state(self)?;
        for predicate in &self.predicates {
            add_explicit_field(&mut targets, &predicate.alias, &predicate.field)?;
        }
        for projection in &self.output {
            match projection {
                BoundProjection::Entity { alias } => {
                    target_mut(&mut targets, alias)?.entire_object = true
                }
                BoundProjection::Field { alias, field } => {
                    add_explicit_field(&mut targets, alias, field)?
                }
                BoundProjection::Count => {}
            }
        }
        for sort in &self.order_by {
            add_explicit_field(&mut targets, &sort.alias, &sort.field)?;
        }

        if !self.aggregate_count {
            for target in targets.values_mut() {
                target.fields.insert("id".into());
            }
        }
        if let Some(relationship) = &self.relationship {
            add_relationship_fields(&mut targets, self, relationship)?;
        }

        let targets = targets
            .into_iter()
            .map(|(alias, target)| {
                if target.fields.len() > MAX_QUERY_AUTHORIZATION_FIELDS {
                    return Err(error(
                        "AUTHORIZATION_FIELDS_EXCEEDED",
                        "query observes too many fields for one authorization target",
                    ));
                }
                Ok(QueryAuthorizationTarget {
                    alias,
                    entity: target.entity,
                    entire_object: target.entire_object,
                    fields: target.fields.into_iter().collect(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let profile = QUERY_AUTHORIZATION_PROFILE.to_owned();
        let body = serde_json::to_vec(&(&profile, &targets, &relationship)).map_err(|_| {
            error(
                "AUTHORIZATION_PLAN_SERIALIZATION",
                "query authorization plan serialization failed",
            )
        })?;
        let mut digest_input = b"cognivium.query-authorization-plan.v1\0".to_vec();
        digest_input.extend_from_slice(&(body.len() as u64).to_le_bytes());
        digest_input.extend_from_slice(&body);
        Ok(QueryAuthorizationPlan {
            profile,
            targets,
            relationship,
            digest: Digest::blake3(&digest_input),
        })
    }
}

fn validate_alias(alias: &str) -> Result<()> {
    if alias.is_empty()
        || alias.len() > 256
        || alias.trim() != alias
        || alias.chars().any(char::is_control)
    {
        Err(authorization_error("query authorization alias is invalid"))
    } else {
        Ok(())
    }
}

fn validate_relationship(query: &BoundQuery, relationship: &BoundRelationship) -> Result<()> {
    validate_alias(&relationship.alias)?;
    if relationship.alias == query.primary_alias {
        return Err(authorization_error(
            "query authorization aliases must be distinct",
        ));
    }
    let valid = match relationship.kind {
        RelationshipKind::Subject | RelationshipKind::Object => {
            query.entity == EntityKind::Claim
                && relationship.entity == EntityKind::Resource
                && relationship.min_hops == 1
                && relationship.max_hops == 1
        }
        RelationshipKind::EvidencedBy => {
            query.entity == EntityKind::Claim
                && relationship.entity == EntityKind::Evidence
                && relationship.min_hops == 1
                && relationship.max_hops == 1
        }
        RelationshipKind::Related => {
            query.entity == EntityKind::Claim
                && relationship.entity == EntityKind::Claim
                && relationship.min_hops == 1
                && relationship.max_hops >= relationship.min_hops
                && relationship.max_hops <= 8
        }
    };
    if valid {
        Ok(())
    } else {
        Err(authorization_error(
            "query authorization relationship shape is invalid",
        ))
    }
}

fn validate_redundant_projection_state(query: &BoundQuery) -> Result<()> {
    if query.aggregate_count {
        if query.return_entity
            || !query.projections.is_empty()
            || query.output.as_slice() != [BoundProjection::Count]
        {
            return Err(authorization_error(
                "aggregate authorization projection is inconsistent",
            ));
        }
        return Ok(());
    }
    if query
        .output
        .iter()
        .any(|projection| matches!(projection, BoundProjection::Count))
    {
        return Err(authorization_error(
            "non-aggregate authorization projection contains COUNT",
        ));
    }
    if query.relationship.is_some() {
        if query.return_entity || !query.projections.is_empty() {
            return Err(authorization_error(
                "relationship authorization projection is inconsistent",
            ));
        }
        return Ok(());
    }
    if query.return_entity {
        let valid = query.projections.is_empty()
            && !query.output.is_empty()
            && query.output.iter().all(|projection| {
                matches!(projection, BoundProjection::Entity { alias } if alias == &query.primary_alias)
            });
        if !valid {
            return Err(authorization_error(
                "entity authorization projection is inconsistent",
            ));
        }
        return Ok(());
    }
    let output_fields = query
        .output
        .iter()
        .map(|projection| match projection {
            BoundProjection::Field { alias, field } if alias == &query.primary_alias => {
                Ok(field.clone())
            }
            _ => Err(authorization_error(
                "field authorization projection is inconsistent",
            )),
        })
        .collect::<Result<Vec<_>>>()?;
    if output_fields != query.projections {
        return Err(authorization_error(
            "field authorization projection disagrees with execution projection",
        ));
    }
    Ok(())
}

fn target_mut<'a>(
    targets: &'a mut BTreeMap<String, TargetBuilder>,
    alias: &str,
) -> Result<&'a mut TargetBuilder> {
    targets
        .get_mut(alias)
        .ok_or_else(|| authorization_error("query authorization alias is not declared"))
}

fn add_explicit_field(
    targets: &mut BTreeMap<String, TargetBuilder>,
    alias: &str,
    field: &str,
) -> Result<()> {
    let target = target_mut(targets, alias)?;
    if field.len() > 256
        || field.trim() != field
        || field.chars().any(char::is_control)
        || validate_field(target.entity, field).is_err()
    {
        return Err(authorization_error("query authorization field is invalid"));
    }
    target.fields.insert(field.to_owned());
    Ok(())
}

fn add_internal_fields(
    targets: &mut BTreeMap<String, TargetBuilder>,
    alias: &str,
    fields: &[&str],
) -> Result<()> {
    let target = target_mut(targets, alias)?;
    target
        .fields
        .extend(fields.iter().map(|field| (*field).to_owned()));
    Ok(())
}

fn add_relationship_fields(
    targets: &mut BTreeMap<String, TargetBuilder>,
    query: &BoundQuery,
    relationship: &BoundRelationship,
) -> Result<()> {
    match relationship.kind {
        RelationshipKind::Subject => {
            add_internal_fields(targets, &query.primary_alias, &["subject"])?;
            add_internal_fields(targets, &relationship.alias, &["canonical_id", "id"])
        }
        RelationshipKind::Object => {
            add_internal_fields(targets, &query.primary_alias, &["object"])?;
            add_internal_fields(targets, &relationship.alias, &["canonical_id", "id"])
        }
        RelationshipKind::EvidencedBy => {
            add_internal_fields(targets, &query.primary_alias, &["evidence_ids"])?;
            add_internal_fields(targets, &relationship.alias, &["id"])
        }
        RelationshipKind::Related => {
            add_internal_fields(targets, &query.primary_alias, &["object", "subject"])?;
            add_internal_fields(targets, &relationship.alias, &["object", "subject"])
        }
    }
}

fn authorization_error(message: &'static str) -> StableError {
    error("INVALID_AUTHORIZATION_PLAN", message)
}
