//! Bounded raw/effective proof for deterministic Resource Hook list rewrites.
use super::*;
use cognivium_hook_ir::ResourceListField;

fn list(payload: &ResourcePayload, field: ResourceListField) -> Option<&Vec<String>> {
    match (payload, field) {
        (ResourcePayload::Resource { types, .. }, ResourceListField::Types) => Some(types),
        (ResourcePayload::Entity { aliases, .. }, ResourceListField::Aliases) => Some(aliases),
        _ => None,
    }
}

fn list_mut(payload: &mut ResourcePayload, field: ResourceListField) -> Option<&mut Vec<String>> {
    match (payload, field) {
        (ResourcePayload::Resource { types, .. }, ResourceListField::Types) => Some(types),
        (ResourcePayload::Entity { aliases, .. }, ResourceListField::Aliases) => Some(aliases),
        _ => None,
    }
}

fn within_bounds(values: &[String]) -> bool {
    values.len() <= MAX_HOOK_RESOURCE_LIST_VALUES
        && values
            .iter()
            .try_fold(0usize, |total, value| {
                if value.trim().is_empty() || value.len() > MAX_IDENTIFIER_BYTES {
                    return None;
                }
                total.checked_add(value.len())
            })
            .is_some_and(|total| total <= MAX_HOOK_RESOURCE_LIST_BYTES)
}

fn canonicalize(values: &mut Vec<String>) {
    values.sort_unstable();
    values.dedup();
}

/// Build the only extra full-list copy required by format 6, then construct
/// the effective payload that replaces the old object payload clone.
pub(super) fn prepare(
    payload: &ResourcePayload,
    field: ResourceListField,
) -> Result<(ResourcePayload, ResourceListTransformation)> {
    let original = list(payload, field).ok_or(Error::Forbidden)?;
    if !within_bounds(original) {
        return Err(hook_rules::hook_budget());
    }
    let proof = ResourceListTransformation {
        field,
        original_values: original.clone(),
    };
    let mut effective = payload.clone();
    canonicalize(list_mut(&mut effective, field).expect("payload kind was checked above"));
    Ok((effective, proof))
}

/// Validate raw/effective equivalence and reconstruct the exact caller
/// payload used by the authenticated request digest.
pub(super) fn restore_original(
    effective: &ResourcePayload,
    proof: &ResourceListTransformation,
) -> Result<ResourcePayload> {
    if !within_bounds(&proof.original_values) {
        return Err(corrupt_message(
            "Resource Hook list proof exceeds its durable bound",
        ));
    }
    let actual = list(effective, proof.field)
        .ok_or_else(|| corrupt_message("Resource Hook list field does not match payload kind"))?;
    let mut expected = proof.original_values.clone();
    canonicalize(&mut expected);
    if actual != &expected {
        return Err(corrupt_message(
            "Resource Hook effective list differs from its raw-input proof",
        ));
    }
    let mut original = effective.clone();
    *list_mut(&mut original, proof.field).expect("payload kind was checked above") =
        proof.original_values.clone();
    Ok(original)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalization_is_exact_bounded_and_reversible() {
        let raw = ResourcePayload::Resource {
            iri: "urn:test".into(),
            types: vec!["z".into(), " A".into(), "z".into(), "a".into()],
            scope: "scope".into(),
        };
        let (effective, proof) = prepare(&raw, ResourceListField::Types).unwrap();
        let ResourcePayload::Resource { types, .. } = &effective else {
            panic!("resource")
        };
        assert_eq!(types, &[" A", "a", "z"]);
        assert_eq!(restore_original(&effective, &proof).unwrap(), raw);

        assert!(matches!(
            prepare(&raw, ResourceListField::Aliases),
            Err(Error::Forbidden)
        ));

        let mut excessive = raw.clone();
        let ResourcePayload::Resource { types, .. } = &mut excessive else {
            unreachable!()
        };
        *types = (0..=MAX_HOOK_RESOURCE_LIST_VALUES)
            .map(|value| value.to_string())
            .collect();
        assert!(matches!(
            prepare(&excessive, ResourceListField::Types),
            Err(Error::Backpressure { ref code, .. }) if code == "HOOK_BUDGET"
        ));

        let byte_boundary = ResourcePayload::Resource {
            iri: "urn:byte-boundary".into(),
            types: vec!["x".repeat(MAX_IDENTIFIER_BYTES); 4],
            scope: "scope".into(),
        };
        let (_, boundary_proof) = prepare(&byte_boundary, ResourceListField::Types).unwrap();
        assert_eq!(
            boundary_proof
                .original_values
                .iter()
                .map(String::len)
                .sum::<usize>(),
            MAX_HOOK_RESOURCE_LIST_BYTES
        );
        let mut byte_excessive = byte_boundary;
        let ResourcePayload::Resource { types, .. } = &mut byte_excessive else {
            unreachable!()
        };
        types.push("x".into());
        assert!(matches!(
            prepare(&byte_excessive, ResourceListField::Types),
            Err(Error::Backpressure { ref code, .. }) if code == "HOOK_BUDGET"
        ));

        let mut corrupted = effective;
        let ResourcePayload::Resource { types, .. } = &mut corrupted else {
            unreachable!()
        };
        types.push("tampered".into());
        assert!(matches!(
            restore_original(&corrupted, &proof),
            Err(Error::Corruption { .. })
        ));
    }
}
