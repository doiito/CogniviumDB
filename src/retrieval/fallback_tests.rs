//! Independent, full-materialization oracles for degraded ranking.
use super::*;
use std::collections::BTreeMap;

fn claim(i: usize, object: TypedValue) -> Claim {
    Claim {
        id: format!("c-{}", i * 47 % 257),
        tenant_id: "t".into(),
        subject: format!("节点-{}", i % 37),
        predicate: "links".into(),
        object,
        status: ClaimStatus::Verified,
        valid_from: 0,
        valid_to: None,
        system_from: 1,
        system_to: None,
        evidence_ids: vec![],
        confidence: 1.0,
        text: "知识数据库 中文 中文 Agent-OS".into(),
        embedding: vec![],
        observation_id: "o".into(),
        attributes: BTreeMap::new(),
        superseded_by: None,
    }
}

#[test]
fn terms_and_overlap_match_full_sets_including_non_token_queries() {
    let inputs = [
        "节点-1",
        "知识数据库",
        "知识库",
        "iİẞ İ示例ı",
        "中文 中文",
        "中文_中文-abc",
        "🇨🇳！",
        "----",
        "42",
        "agent-OS",
        "数据 中文 中文 ABC",
        "〇龥豈 一二 三四",
        "!!! ??? ... …",
    ];
    let objects = [
        TypedValue::String("中文 中文".into()),
        TypedValue::Resource("节点-1".into()),
        TypedValue::Integer(42),
        TypedValue::Boolean(true),
        TypedValue::Float(2.5),
        TypedValue::Json(serde_json::json!({"key":["中文",2]})),
    ];
    for query in inputs {
        let terms = analyze(query);
        assert_eq!(terms, reference_terms(query));
        let mut matcher = matcher::Matcher::default();
        for object in &objects {
            let mut row = claim(1, object.clone());
            for text in inputs {
                row.text = text.to_owned();
                let doc = format!(
                    "{} {} {} {}",
                    row.subject,
                    row.predicate,
                    row.object.as_search_text(),
                    row.text
                );
                let tokens = reference_terms(&doc);
                assert_eq!(analyze(&doc), tokens);
                let n = tokens.intersection(&terms).count();
                let expected =
                    (n > 0 || doc == query).then(|| n as f32 / terms.len().max(1) as f32);
                assert_eq!(matcher.score(&row, query, &terms), expected);
            }
        }
    }
    let mut row = claim(1, TypedValue::String("...".into()));
    row.subject = "!!!".into();
    row.predicate = "???".into();
    row.text = "…".into();
    let empty = HashSet::new();
    assert_eq!(
        matcher::Matcher::default().score(&row, "!!! ??? ... …", &empty),
        Some(0.0)
    );
}

#[test]
fn exact_graph_matches_sorted_adjacency_across_cycles_missing_seeds_and_limits() {
    let rows = (0..257)
        .map(|i| {
            claim(
                i,
                if i % 5 == 0 {
                    TypedValue::String("节点-1".to_owned())
                } else {
                    TypedValue::Resource(format!("节点-{}", (i * 5 + 1) % 37))
                },
            )
        })
        .collect::<Vec<_>>();
    let visible = rows.iter().rev().collect::<Vec<_>>();
    let by_id = visible
        .iter()
        .map(|c| (c.id.as_str(), *c))
        .collect::<HashMap<_, _>>();
    let seeds = vec![
        "absent".into(),
        rows[0].id.clone(),
        rows[13].id.clone(),
        rows[13].id.clone(),
    ];
    for k in [1, 5, 128, 512] {
        for hops in [0, 1, 2, 5, 8] {
            let actual =
                authority_graph_ranked(&visible, &by_id, &seeds, hops, k, Deadline::unbounded())
                    .unwrap();
            assert_eq!(actual, reference_graph(&visible, &seeds, hops, k));
        }
    }
    assert!(
        authority_graph_ranked(
            &visible,
            &by_id,
            &seeds,
            1,
            5,
            Deadline::after(Duration::ZERO)
        )
        .is_err()
    );
}

fn reference_terms(text: &str) -> HashSet<String> {
    let mut terms = HashSet::new();
    let mut latin = String::new();
    let mut cjk = Vec::new();
    let flush_latin = |latin: &mut String, terms: &mut HashSet<String>| {
        if !latin.is_empty() {
            terms.insert(std::mem::take(latin));
        }
    };
    for ch in text.chars().flat_map(char::to_lowercase) {
        if is_cjk(ch) {
            flush_latin(&mut latin, &mut terms);
            terms.insert(ch.to_string());
            cjk.push(ch);
        } else if ch.is_alphanumeric() || ch == '_' || ch == '-' {
            latin.push(ch);
            cjk.clear();
        } else {
            flush_latin(&mut latin, &mut terms);
            cjk.clear();
        }
        if cjk.len() >= 2 {
            terms.insert(cjk[cjk.len() - 2..].iter().collect());
        }
        if cjk.len() >= 3 {
            terms.insert(cjk[cjk.len() - 3..].iter().collect());
        }
    }
    flush_latin(&mut latin, &mut terms);
    terms
}

fn reference_graph(
    visible: &[&Claim],
    seeds: &[String],
    max_hops: u8,
    max_candidates: usize,
) -> Vec<String> {
    if max_hops == 0 || max_candidates == 0 || seeds.is_empty() {
        return Vec::new();
    }
    let mut entity_to_claims: BTreeMap<&str, Vec<&Claim>> = BTreeMap::new();
    for claim in visible {
        entity_to_claims
            .entry(&claim.subject)
            .or_default()
            .push(claim);
        if let Some(object) = claim.object.resource_id() {
            entity_to_claims.entry(object).or_default().push(claim);
        }
    }
    for claims in entity_to_claims.values_mut() {
        claims.sort_by(|left, right| left.id.cmp(&right.id));
    }
    let claim_by_id: BTreeMap<&str, &Claim> = visible
        .iter()
        .map(|claim| (claim.id.as_str(), *claim))
        .collect();
    let mut frontier = seeds.iter().cloned().collect::<BTreeSet<_>>();
    let mut visited = frontier.clone();
    let mut ranked = Vec::new();
    for _hop in 1..=max_hops {
        if frontier.is_empty() || ranked.len() >= max_candidates {
            break;
        }
        let mut next = BTreeSet::new();
        for id in &frontier {
            let Some(claim) = claim_by_id.get(id.as_str()) else {
                continue;
            };
            let mut entities = vec![claim.subject.as_str()];
            if let Some(object) = claim.object.resource_id() {
                entities.push(object);
            }
            for entity in entities {
                for neighbor in entity_to_claims.get(entity).into_iter().flatten() {
                    if !visited.contains(&neighbor.id) {
                        next.insert(neighbor.id.clone());
                    }
                }
            }
        }
        let remaining = max_candidates - ranked.len();
        if next.len() > remaining {
            next = next.into_iter().take(remaining).collect();
        }
        visited.extend(next.iter().cloned());
        ranked.extend(next.iter().cloned());
        frontier = next;
    }
    ranked
}
