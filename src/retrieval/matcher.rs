//! One tokenizer for index queries and exact re-ranking. Keep the document
//! workspace reusable even when a long document matches only a single token.
use super::{Claim, HashSet, TypedValue, is_cjk};
use std::borrow::Cow;

#[derive(Default)]
struct Analyzer {
    latin: String,
    cjk: String,
}

impl Analyzer {
    // A visitor can stop once every distinct query term has matched.
    fn visit(&mut self, text: &str, mut emit: impl FnMut(&str) -> bool) -> bool {
        self.latin.clear();
        self.cjk.clear();
        for ch in text.chars().flat_map(char::to_lowercase) {
            if !is_cjk(ch) && (ch.is_alphanumeric() || ch == '_' || ch == '-') {
                self.latin.push(ch);
                self.cjk.clear();
                continue;
            }
            if !self.latin.is_empty() {
                if emit(&self.latin) {
                    return true;
                }
                self.latin.clear();
            }
            if is_cjk(ch) {
                self.cjk.push(ch);
                for (start, _) in self.cjk.char_indices().rev() {
                    if emit(&self.cjk[start..]) {
                        return true;
                    }
                }
                if self.cjk.chars().count() == 3 {
                    self.cjk.remove(0);
                }
            } else {
                self.cjk.clear();
            }
        }
        !self.latin.is_empty() && emit(&self.latin)
    }
}

pub(super) fn analyze(text: &str) -> HashSet<String> {
    let mut terms = HashSet::new();
    Analyzer::default().visit(text, |term| {
        terms.insert(term.to_owned());
        false
    });
    terms
}

#[derive(Default)]
pub(super) struct Matcher<'a> {
    analyzer: Analyzer,
    found: HashSet<&'a str>,
}

impl<'a> Matcher<'a> {
    pub(super) fn score(
        &mut self,
        claim: &Claim,
        query: &str,
        terms: &'a HashSet<String>,
    ) -> Option<f32> {
        let object = match &claim.object {
            TypedValue::Resource(s) | TypedValue::String(s) => Cow::Borrowed(s.as_str()),
            other => Cow::Owned(other.as_search_text()),
        };
        if terms.is_empty() {
            return (format!(
                "{} {} {} {}",
                claim.subject, claim.predicate, object, claim.text
            ) == query)
                .then_some(0.0);
        }
        // A space in the original searchable text always breaks a token.
        self.found.clear();
        let single = (terms.len() == 1).then(|| terms.iter().next().unwrap().as_str());
        for text in [
            claim.subject.as_str(),
            &claim.predicate,
            &object,
            &claim.text,
        ] {
            if self.analyzer.visit(text, |token| {
                if let Some(needle) = single {
                    return needle == token;
                }
                if let Some(term) = terms.get(token) {
                    self.found.insert(term);
                }
                self.found.len() == terms.len()
            }) {
                return Some(1.0);
            }
        }
        (!self.found.is_empty()).then(|| self.found.len() as f32 / terms.len() as f32)
    }
}
