use super::*;
mod legacy {
    use super::*;
    pub(super) fn canonical_open_request(
        request: &OpenContradictionRequest,
    ) -> Result<([ContradictionClaimRef; 2], Vec<ContradictionEvidenceLink>)> {
        validate_text(&request.actor, MAX_ACTOR_BYTES, "actor")?;
        validate_text(&request.reason_code, MAX_REASON_CODE_BYTES, "reason_code")?;
        validate_text(&request.reason, MAX_REASON_BYTES, "reason")?;
        if request.expected_relation_system_from == Some(0) {
            return Err(Error::InvalidInput(
                "expected relation system_from must be positive".into(),
            ));
        }
        let mut claims = request.claims.clone();
        claims.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
        validate_claim_refs(&claims, false)?;
        let mut links = request.evidence_links.clone();
        links.sort();
        validate_links(&links, &claims, false)?;
        Ok((claims, links))
    }

    pub(super) fn canonical_resolution_request(
        request: &ResolveContradictionRequest,
    ) -> Result<[ContradictionClaimRef; 2]> {
        if request.expected_relation_system_from == 0 {
            return Err(Error::InvalidInput(
                "expected relation system_from must be positive".into(),
            ));
        }
        validate_resolution(&request.resolution, None, false)?;
        let mut claims = request.claims.clone();
        claims.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
        validate_claim_refs(&claims, false)?;
        Ok(claims)
    }

    pub(super) fn validate_claim_refs(
        claims: &[ContradictionClaimRef; 2],
        durable: bool,
    ) -> Result<()> {
        let valid = claims[0].claim_id < claims[1].claim_id
            && claims.iter().all(|claim| {
                !claim.claim_id.trim().is_empty()
                    && claim.claim_id.len() <= MAX_IDENTIFIER_BYTES
                    && claim.expected_system_from > 0
            });
        shape_result(valid, durable, "contradiction Claim references are invalid")
    }

    fn validate_links_shape(
        links: &[ContradictionEvidenceLink],
        relation: &ContradictionRelation,
    ) -> Result<()> {
        if links.is_empty()
            || links.len() > MAX_EVIDENCE_LINKS
            || links.windows(2).any(|pair| pair[0] >= pair[1])
            || links.iter().any(|link| {
                link.evidence_id.trim().is_empty()
                    || link.evidence_id.len() > MAX_IDENTIFIER_BYTES
                    || (link.claim_id != relation.left_claim_id
                        && link.claim_id != relation.right_claim_id)
            })
        {
            return Err(corrupt_message(
                "contradiction Evidence links are not canonical",
            ));
        }
        for claim_id in [&relation.left_claim_id, &relation.right_claim_id] {
            if !links.iter().any(|link| {
                &link.claim_id == claim_id
                    && link.polarity == ContradictionEvidencePolarity::Support
            }) {
                return Err(corrupt_message(
                    "each contradiction endpoint requires supporting Evidence",
                ));
            }
        }
        if !links
            .iter()
            .any(|link| link.polarity == ContradictionEvidencePolarity::Refute)
        {
            return Err(corrupt_message(
                "a contradiction requires explicit refuting Evidence",
            ));
        }
        Ok(())
    }

    fn validate_links(
        links: &[ContradictionEvidenceLink],
        claims: &[ContradictionClaimRef; 2],
        durable: bool,
    ) -> Result<()> {
        let placeholder = ContradictionRelation {
            id: String::new(),
            tenant_id: String::new(),
            left_claim_id: claims[0].claim_id.clone(),
            right_claim_id: claims[1].claim_id.clone(),
            status: ContradictionStatus::Open,
            evidence_links: Vec::new(),
            reason_code: String::new(),
            reason: String::new(),
            created_commit_seq: 1,
            opened_commit_seq: 1,
            system_from: 1,
            system_to: None,
            resolution: None,
            resolved_commit_seq: None,
        };
        validate_links_shape(links, &placeholder).map_err(|error| {
            if durable {
                error
            } else {
                Error::InvalidInput("contradiction Evidence links are invalid".into())
            }
        })
    }

    fn validate_resolution(
        resolution: &ContradictionResolution,
        relation: Option<&ContradictionRelation>,
        durable: bool,
    ) -> Result<()> {
        let policy_shape = match resolution.resolver.kind {
            ContradictionResolverKind::Reviewer => resolution.resolver.version.is_none(),
            ContradictionResolverKind::Policy => resolution
                .resolver
                .version
                .as_ref()
                .is_some_and(|version| text_valid(version, MAX_REASON_CODE_BYTES)),
        };
        let dominant_shape = match resolution.kind {
            ContradictionResolutionKind::DominantClaim => {
                resolution.dominant_claim_id.as_ref().is_some_and(|id| {
                    relation.is_none_or(|relation| {
                        id == &relation.left_claim_id || id == &relation.right_claim_id
                    })
                })
            }
            ContradictionResolutionKind::ContextDependent
            | ContradictionResolutionKind::FalsePositive => resolution.dominant_claim_id.is_none(),
        };
        shape_result(
            policy_shape
                && dominant_shape
                && text_valid(&resolution.resolver.id, MAX_ACTOR_BYTES)
                && text_valid(&resolution.reason_code, MAX_REASON_CODE_BYTES)
                && text_valid(&resolution.reason, MAX_REASON_BYTES),
            durable,
            "contradiction resolution is invalid",
        )
    }

    fn validate_text(value: &str, maximum: usize, name: &str) -> Result<()> {
        if text_valid(value, maximum) {
            Ok(())
        } else {
            Err(Error::InvalidInput(format!(
                "{name} is required and exceeds its allowed bound"
            )))
        }
    }

    fn text_valid(value: &str, maximum: usize) -> bool {
        !value.trim().is_empty() && value.len() <= maximum
    }

    fn shape_result(valid: bool, durable: bool, message: &str) -> Result<()> {
        if valid {
            Ok(())
        } else if durable {
            Err(corrupt_message(message))
        } else {
            Err(Error::InvalidInput(message.into()))
        }
    }
}
fn result<T>(value: Result<T>) -> std::result::Result<(), String> {
    value.map(|_| ()).map_err(|e| format!("{e:?}"))
}
#[test]
fn borrowed_contradiction_open_and_resolution_preserve_original_validation_contracts() {
    let claims = [
        ContradictionClaimRef {
            claim_id: "a".into(),
            expected_system_from: 1,
        },
        ContradictionClaimRef {
            claim_id: "b".into(),
            expected_system_from: 2,
        },
    ];
    let links = vec![
        ContradictionEvidenceLink {
            claim_id: "a".into(),
            evidence_id: "e1".into(),
            polarity: ContradictionEvidencePolarity::Support,
        },
        ContradictionEvidenceLink {
            claim_id: "b".into(),
            evidence_id: "e2".into(),
            polarity: ContradictionEvidencePolarity::Support,
        },
        ContradictionEvidenceLink {
            claim_id: "a".into(),
            evidence_id: "e2".into(),
            polarity: ContradictionEvidencePolarity::Refute,
        },
    ];
    for reverse in [false, true] {
        for defect in 0..12 {
            let mut request = OpenContradictionRequest {
                claims: claims.clone(),
                evidence_links: links.clone(),
                expected_relation_system_from: None,
                actor: "actor".into(),
                reason_code: "conflict".into(),
                reason: "reason".into(),
            };
            if reverse {
                request.claims.reverse();
                request.evidence_links.reverse();
            }
            match defect {
                1 => request.actor.clear(),
                2 => request.reason.clear(),
                3 => request.reason_code = "c".repeat(129),
                4 => request.expected_relation_system_from = Some(0),
                5 => request.claims[1] = request.claims[0].clone(),
                6 => request.claims[0].expected_system_from = 0,
                7 => request.evidence_links.clear(),
                8 => request.evidence_links = vec![links[0].clone(); 65],
                9 => {
                    let _ = request.evidence_links.pop();
                }
                10 => request.evidence_links[0].evidence_id = "e".repeat(4097),
                11 => request
                    .evidence_links
                    .push(request.evidence_links[0].clone()),
                _ => {}
            }
            assert_eq!(
                result(validate_open_borrowed(&request)),
                result(legacy::canonical_open_request(&request)),
                "reverse={reverse} defect={defect}"
            );
            assert_eq!(
                result(canonical_open_request(&request)),
                result(legacy::canonical_open_request(&request))
            );
        }
        for defect in 0..8 {
            let mut request = ResolveContradictionRequest {
                expected_relation_system_from: 3,
                claims: claims.clone(),
                resolution: ContradictionResolution {
                    kind: ContradictionResolutionKind::ContextDependent,
                    dominant_claim_id: None,
                    resolver: ContradictionResolver {
                        kind: ContradictionResolverKind::Reviewer,
                        id: "reviewer".into(),
                        version: None,
                    },
                    reason_code: "resolved".into(),
                    reason: "reason".into(),
                },
            };
            if reverse {
                request.claims.reverse();
            }
            match defect {
                1 => request.expected_relation_system_from = 0,
                2 => request.resolution.resolver.id.clear(),
                3 => request.resolution.reason.clear(),
                4 => request.claims[0].expected_system_from = 0,
                5 => request.claims[1] = request.claims[0].clone(),
                6 => request.resolution.resolver.version = Some("unexpected".into()),
                7 => request.resolution.dominant_claim_id = Some("a".into()),
                _ => {}
            }
            assert_eq!(
                result(validate_resolution_borrowed(&request)),
                result(legacy::canonical_resolution_request(&request)),
                "reverse={reverse} defect={defect}"
            );
        }
    }
}
