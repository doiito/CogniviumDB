#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const MAX_QUERY_BYTES: usize = 65_536;
const MAX_TOKENS: usize = 2_048;
pub const MAX_QUERY_ROWS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExplainMode {
    Execute,
    Explain,
    Analyze,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Claim,
    Resource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    Parameter(String),
    Literal(Value),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Predicate {
    pub field: String,
    pub value: Expression,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Projection {
    Entity,
    Field(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryAst {
    pub explain: ExplainMode,
    pub alias: String,
    pub entity: EntityKind,
    pub valid_time: Option<Expression>,
    pub system_time: Option<Expression>,
    pub predicates: Vec<Predicate>,
    pub projections: Vec<Projection>,
    pub limit: Option<Expression>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundPredicate {
    pub field: String,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundQuery {
    pub explain: ExplainMode,
    pub entity: EntityKind,
    pub valid_time: i64,
    pub snapshot: u64,
    pub predicates: Vec<BoundPredicate>,
    pub projections: Vec<String>,
    pub return_entity: bool,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalOperator {
    TenantFilter,
    ClaimCurrentScan,
    ResourceScan,
    TemporalAsOf,
    PolicyFilter,
    PredicateFilter,
    Project,
    Limit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalPlan {
    pub operators: Vec<LogicalOperator>,
    pub digest: Digest,
}

pub fn compile(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
) -> Result<(BoundQuery, LogicalPlan)> {
    let ast = Parser::new(lex(query)?)?.parse()?;
    let bound = bind(ast, parameters, durable_head, default_valid_time, max_rows)?;
    let plan = plan(&bound)?;
    Ok((bound, plan))
}

fn bind(
    ast: QueryAst,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
) -> Result<BoundQuery> {
    if max_rows == 0 || max_rows > MAX_QUERY_ROWS {
        return Err(error("INVALID_BUDGET", "max_rows must be within 1..10000"));
    }
    let snapshot = ast
        .system_time
        .as_ref()
        .map(|value| unsigned(value, parameters, "system time"))
        .transpose()?
        .unwrap_or(durable_head);
    if snapshot > durable_head {
        return Err(error(
            "FUTURE_SNAPSHOT",
            "system time is newer than durable head",
        ));
    }
    let valid_time = ast
        .valid_time
        .as_ref()
        .map(|value| signed(value, parameters, "valid time"))
        .transpose()?
        .unwrap_or(default_valid_time);
    let requested_limit = ast
        .limit
        .as_ref()
        .map(|value| unsigned(value, parameters, "limit"))
        .transpose()?
        .unwrap_or(100.min(max_rows as u64));
    let requested_limit = usize::try_from(requested_limit)
        .map_err(|_| error("INVALID_LIMIT", "limit exceeds platform range"))?;
    if requested_limit == 0 || requested_limit > max_rows || requested_limit > MAX_QUERY_ROWS {
        return Err(error(
            "INVALID_LIMIT",
            "limit must be within the QueryContext row budget",
        ));
    }
    let mut predicates = Vec::with_capacity(ast.predicates.len());
    for predicate in ast.predicates {
        validate_field(ast.entity, &predicate.field)?;
        predicates.push(BoundPredicate {
            field: predicate.field,
            value: resolve(&predicate.value, parameters)?,
        });
    }
    let mut projections = Vec::new();
    let mut return_entity = false;
    for projection in ast.projections {
        match projection {
            Projection::Entity => return_entity = true,
            Projection::Field(field) => {
                validate_field(ast.entity, &field)?;
                projections.push(field);
            }
        }
    }
    if return_entity && !projections.is_empty() {
        return Err(error(
            "UNSUPPORTED_QUERY",
            "entity and field projections cannot be mixed in this query version",
        ));
    }
    Ok(BoundQuery {
        explain: ast.explain,
        entity: ast.entity,
        valid_time,
        snapshot,
        predicates,
        projections,
        return_entity,
        limit: requested_limit,
    })
}

fn plan(query: &BoundQuery) -> Result<LogicalPlan> {
    let scan = match query.entity {
        EntityKind::Claim => LogicalOperator::ClaimCurrentScan,
        EntityKind::Resource => LogicalOperator::ResourceScan,
    };
    let mut operators = vec![
        LogicalOperator::TenantFilter,
        scan,
        LogicalOperator::TemporalAsOf,
        LogicalOperator::PolicyFilter,
    ];
    if !query.predicates.is_empty() {
        operators.push(LogicalOperator::PredicateFilter);
    }
    operators.push(LogicalOperator::Project);
    operators.push(LogicalOperator::Limit);
    let bytes = serde_json::to_vec(&(
        query.entity,
        query.valid_time,
        query.snapshot,
        &query.predicates,
        &query.projections,
        query.return_entity,
        query.limit,
        &operators,
    ))
    .map_err(|_| error("PLAN_SERIALIZATION", "logical plan serialization failed"))?;
    Ok(LogicalPlan {
        operators,
        digest: Digest::blake3(&bytes),
    })
}

fn validate_field(entity: EntityKind, field: &str) -> Result<()> {
    let valid = match entity {
        EntityKind::Claim => matches!(
            field,
            "id" | "subject"
                | "predicate"
                | "object"
                | "status"
                | "valid_from"
                | "valid_to"
                | "system_from"
                | "system_to"
        ),
        EntityKind::Resource => {
            matches!(
                field,
                "id" | "kind" | "version" | "system_from" | "system_to" | "deleted"
            ) || field
                .strip_prefix("attr.")
                .is_some_and(|name| !name.is_empty() && name.len() <= 256)
        }
    };
    if valid {
        Ok(())
    } else {
        Err(error(
            "UNKNOWN_FIELD",
            "field is not available for this label",
        ))
    }
}

fn resolve(expression: &Expression, parameters: &BTreeMap<String, Value>) -> Result<Value> {
    match expression {
        Expression::Literal(value) => Ok(value.clone()),
        Expression::Parameter(name) => parameters.get(name).cloned().ok_or_else(|| {
            error(
                "MISSING_PARAMETER",
                format!("parameter ${name} is required"),
            )
        }),
    }
}

fn unsigned(
    expression: &Expression,
    parameters: &BTreeMap<String, Value>,
    label: &str,
) -> Result<u64> {
    resolve(expression, parameters)?.as_u64().ok_or_else(|| {
        error(
            "PARAMETER_TYPE",
            format!("{label} must be an unsigned integer"),
        )
    })
}

fn signed(
    expression: &Expression,
    parameters: &BTreeMap<String, Value>,
    label: &str,
) -> Result<i64> {
    resolve(expression, parameters)?
        .as_i64()
        .ok_or_else(|| error("PARAMETER_TYPE", format!("{label} must be an integer")))
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Parameter(String),
    String(String),
    Integer(u64),
    LeftParen,
    RightParen,
    Colon,
    Dot,
    Comma,
    Equal,
    Semicolon,
}

fn lex(input: &str) -> Result<Vec<Token>> {
    if input.is_empty() || input.len() > MAX_QUERY_BYTES {
        return Err(error(
            "INVALID_QUERY",
            "query length is outside the supported range",
        ));
    }
    let chars: Vec<char> = input.chars().collect();
    let mut tokens = Vec::new();
    let mut cursor = 0;
    while cursor < chars.len() {
        let value = chars[cursor];
        if value.is_whitespace() {
            cursor += 1;
            continue;
        }
        if tokens.len() >= MAX_TOKENS {
            return Err(error("QUERY_TOO_COMPLEX", "query token budget exceeded"));
        }
        let token = match value {
            '(' => Token::LeftParen,
            ')' => Token::RightParen,
            ':' => Token::Colon,
            '.' => Token::Dot,
            ',' => Token::Comma,
            '=' => Token::Equal,
            ';' => Token::Semicolon,
            '$' => {
                cursor += 1;
                let name = take_identifier(&chars, &mut cursor);
                if name.is_empty() {
                    return Err(error("INVALID_QUERY", "parameter name is missing"));
                }
                tokens.push(Token::Parameter(name));
                continue;
            }
            '\'' => {
                cursor += 1;
                let mut text = String::new();
                let mut closed = false;
                while cursor < chars.len() {
                    match chars[cursor] {
                        '\\' if cursor + 1 < chars.len() => {
                            cursor += 1;
                            text.push(chars[cursor]);
                        }
                        '\'' => {
                            closed = true;
                            cursor += 1;
                            break;
                        }
                        character => text.push(character),
                    }
                    cursor += 1;
                }
                if !closed {
                    return Err(error("INVALID_QUERY", "unterminated string literal"));
                }
                tokens.push(Token::String(text));
                continue;
            }
            character if character.is_ascii_digit() => {
                let start = cursor;
                while cursor < chars.len() && chars[cursor].is_ascii_digit() {
                    cursor += 1;
                }
                let number: String = chars[start..cursor].iter().collect();
                let parsed = number
                    .parse()
                    .map_err(|_| error("INVALID_QUERY", "integer literal is too large"))?;
                tokens.push(Token::Integer(parsed));
                continue;
            }
            character if identifier_start(character) => {
                tokens.push(Token::Word(take_identifier(&chars, &mut cursor)));
                continue;
            }
            _ => {
                return Err(error(
                    "INVALID_QUERY",
                    "query contains an unsupported token",
                ));
            }
        };
        tokens.push(token);
        cursor += 1;
    }
    Ok(tokens)
}

fn take_identifier(chars: &[char], cursor: &mut usize) -> String {
    let start = *cursor;
    while *cursor < chars.len() && identifier_continue(chars[*cursor]) {
        *cursor += 1;
    }
    chars[start..*cursor].iter().collect()
}

fn identifier_start(value: char) -> bool {
    value.is_ascii_alphabetic() || value == '_'
}

fn identifier_continue(value: char) -> bool {
    value.is_ascii_alphanumeric() || value == '_'
}

#[derive(Debug)]
struct Parser {
    tokens: Vec<Token>,
    cursor: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Result<Self> {
        if tokens.is_empty() {
            return Err(error("INVALID_QUERY", "query is empty"));
        }
        Ok(Self { tokens, cursor: 0 })
    }

    fn parse(mut self) -> Result<QueryAst> {
        let explain = if self.consume_word("EXPLAIN") {
            if self.consume_word("ANALYZE") {
                ExplainMode::Analyze
            } else {
                ExplainMode::Explain
            }
        } else {
            ExplainMode::Execute
        };
        self.expect_word("MATCH")?;
        self.expect(Token::LeftParen)?;
        let alias = self.word("node alias")?;
        self.expect(Token::Colon)?;
        let entity = match self.word("node label")?.to_ascii_lowercase().as_str() {
            "claim" => EntityKind::Claim,
            "resource" => EntityKind::Resource,
            _ => {
                return Err(error(
                    "UNKNOWN_LABEL",
                    "only Claim and Resource are supported",
                ));
            }
        };
        self.expect(Token::RightParen)?;
        let valid_time = if self.consume_word("FOR") {
            self.expect_word("VALID")?;
            self.expect_word("TIME")?;
            self.expect_word("AS")?;
            self.expect_word("OF")?;
            Some(self.expression()?)
        } else {
            None
        };
        let system_time = if self.consume_word("AS") {
            self.expect_word("OF")?;
            self.expect_word("SYSTEM")?;
            self.expect_word("TIME")?;
            Some(self.expression()?)
        } else {
            None
        };
        let mut predicates = Vec::new();
        if self.consume_word("WHERE") {
            loop {
                let (owner, field) = self.field()?;
                if owner != alias {
                    return Err(error(
                        "UNKNOWN_ALIAS",
                        "predicate alias does not match MATCH",
                    ));
                }
                self.expect(Token::Equal)?;
                predicates.push(Predicate {
                    field,
                    value: self.expression()?,
                });
                if !self.consume_word("AND") {
                    break;
                }
            }
        }
        self.expect_word("RETURN")?;
        let mut projections = Vec::new();
        loop {
            let owner = self.word("projection alias")?;
            if owner != alias {
                return Err(error(
                    "UNKNOWN_ALIAS",
                    "projection alias does not match MATCH",
                ));
            }
            if self.consume(Token::Dot) {
                projections.push(Projection::Field(self.field_tail()?));
            } else {
                projections.push(Projection::Entity);
            }
            if !self.consume(Token::Comma) {
                break;
            }
        }
        let limit = if self.consume_word("LIMIT") {
            Some(self.expression()?)
        } else {
            None
        };
        self.consume(Token::Semicolon);
        if self.cursor != self.tokens.len() {
            return Err(error(
                "UNSUPPORTED_QUERY",
                "query contains an unsupported or trailing clause",
            ));
        }
        Ok(QueryAst {
            explain,
            alias,
            entity,
            valid_time,
            system_time,
            predicates,
            projections,
            limit,
        })
    }

    fn field(&mut self) -> Result<(String, String)> {
        let alias = self.word("field alias")?;
        self.expect(Token::Dot)?;
        Ok((alias, self.field_tail()?))
    }

    fn field_tail(&mut self) -> Result<String> {
        let mut field = self.word("field name")?;
        if self.consume(Token::Dot) {
            field.push('.');
            field.push_str(&self.word("attribute name")?);
        }
        Ok(field)
    }

    fn expression(&mut self) -> Result<Expression> {
        match self.next() {
            Some(Token::Parameter(value)) => Ok(Expression::Parameter(value)),
            Some(Token::String(value)) => Ok(Expression::Literal(Value::String(value))),
            Some(Token::Integer(value)) => Ok(Expression::Literal(Value::from(value))),
            _ => Err(error("INVALID_QUERY", "expected literal or parameter")),
        }
    }

    fn word(&mut self, label: &str) -> Result<String> {
        match self.next() {
            Some(Token::Word(value)) => Ok(value),
            _ => Err(error("INVALID_QUERY", format!("expected {label}"))),
        }
    }

    fn expect_word(&mut self, expected: &str) -> Result<()> {
        if self.consume_word(expected) {
            Ok(())
        } else {
            Err(error("INVALID_QUERY", format!("expected {expected}")))
        }
    }

    fn consume_word(&mut self, expected: &str) -> bool {
        if matches!(self.peek(), Some(Token::Word(value)) if value.eq_ignore_ascii_case(expected)) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: Token) -> Result<()> {
        if self.consume(expected) {
            Ok(())
        } else {
            Err(error("INVALID_QUERY", "required query token is missing"))
        }
    }

    fn consume(&mut self, expected: Token) -> bool {
        if self.peek() == Some(&expected) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.cursor)
    }

    fn next(&mut self) -> Option<Token> {
        let value = self.tokens.get(self.cursor).cloned();
        self.cursor += usize::from(value.is_some());
        value
    }
}

fn error(code: impl Into<String>, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_parameterized_bitemporal_claim_query() {
        let parameters = BTreeMap::from([
            ("valid".into(), Value::from(10)),
            ("snapshot".into(), Value::from(7)),
            ("status".into(), Value::from("verified")),
            ("rows".into(), Value::from(25)),
        ]);
        let (query, plan) = compile(
            "EXPLAIN ANALYZE MATCH (c:Claim) FOR VALID TIME AS OF $valid AS OF SYSTEM TIME $snapshot WHERE c.status = $status RETURN c.id, c.subject LIMIT $rows;",
            &parameters,
            9,
            0,
            100,
        )
        .unwrap();
        assert_eq!(query.explain, ExplainMode::Analyze);
        assert_eq!(query.snapshot, 7);
        assert_eq!(query.valid_time, 10);
        assert_eq!(query.limit, 25);
        assert_eq!(plan.operators[0], LogicalOperator::TenantFilter);
        assert!(plan.operators.contains(&LogicalOperator::PolicyFilter));
    }

    #[test]
    fn rejects_unknown_fields_missing_parameters_and_future_snapshots() {
        assert!(
            compile(
                "MATCH (c:Claim) WHERE c.secret = 'x' RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (r:Resource) RETURN r LIMIT $missing",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (r:Resource) AS OF SYSTEM TIME 2 RETURN r",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_writes_relationships_and_alias_bypass() {
        assert!(
            compile(
                "MATCH (c:Claim)-[:ABOUT]->(e:Resource) RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (c:Claim) DELETE c RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (c:Claim) WHERE other.status = 'verified' RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
    }

    #[test]
    fn plan_digest_is_stable_and_config_sensitive() {
        let (_, first) = compile(
            "MATCH (r:Resource) RETURN r LIMIT 5",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        let (_, second) = compile(
            "match (r:Resource) return r limit 5",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        let (_, third) = compile(
            "MATCH (r:Resource) RETURN r LIMIT 6",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.digest, third.digest);
    }
}
