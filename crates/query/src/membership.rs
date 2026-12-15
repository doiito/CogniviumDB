//! Query-wide bounds for scalar membership operands, applied before cloning parameters.
use super::*;

const MAX_MEMBERS: usize = 256;

#[derive(Default)]
pub(super) struct MembershipBudget {
    members: usize,
    string_bytes: usize,
}

impl MembershipBudget {
    pub(super) fn bind(
        &mut self,
        entity: EntityKind,
        field: &str,
        expression: &Expression,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<Value> {
        let mut values = Vec::new();
        match expression {
            Expression::List(entries) => {
                self.admit_members(entries.len())?;
                for entry in entries {
                    self.push(&mut values, entity, field, resolve(entry, parameters)?)?;
                }
            }
            _ => {
                let entries = resolve(expression, parameters)?.as_array().ok_or_else(|| {
                    error("PARAMETER_TYPE", "IN expects an array of scalar values")
                })?;
                self.admit_members(entries.len())?;
                for entry in entries {
                    self.push(&mut values, entity, field, entry)?;
                }
            }
        }
        Ok(Value::Array(values))
    }

    fn admit_members(&mut self, count: usize) -> Result<()> {
        if count > MAX_MEMBERS - self.members {
            return Err(error("QUERY_TOO_COMPLEX", "IN member budget exceeded"));
        }
        self.members += count;
        Ok(())
    }

    fn push(
        &mut self,
        values: &mut Vec<Value>,
        entity: EntityKind,
        field: &str,
        value: &Value,
    ) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        if value.is_array() || value.is_object() {
            return Err(error("PARAMETER_TYPE", "IN members must be scalar values"));
        }
        if let Some(text) = value.as_str() {
            if text.len() > MAX_QUERY_BYTES - self.string_bytes {
                return Err(error("QUERY_TOO_COMPLEX", "IN string byte budget exceeded"));
            }
            self.string_bytes += text.len();
        }
        validate_predicate_value(entity, field, PredicateOperator::Equal, value)?;
        if !values.contains(value) {
            values.push(value.clone());
        }
        Ok(())
    }
}

impl Parser {
    pub(super) fn membership_expression(&mut self) -> Result<Expression> {
        if !self.consume(Token::LeftBracket) {
            return self.expression();
        }
        let mut entries = Vec::new();
        if !self.consume(Token::RightBracket) {
            loop {
                if entries.len() == MAX_MEMBERS {
                    return Err(error("QUERY_TOO_COMPLEX", "IN member budget exceeded"));
                }
                let entry = if self.consume_word("null") {
                    Expression::Literal(Value::Null)
                } else if self.consume_word("true") {
                    Expression::Literal(Value::Bool(true))
                } else if self.consume_word("false") {
                    Expression::Literal(Value::Bool(false))
                } else if self.consume(Token::Minus) {
                    let magnitude = self.integer("integer after minus")?;
                    let value = i64::try_from(-i128::from(magnitude))
                        .map_err(|_| error("INVALID_QUERY", "signed integer out of range"))?;
                    Expression::Literal(Value::from(value))
                } else {
                    self.expression()?
                };
                entries.push(entry);
                if !self.consume(Token::Comma) {
                    break;
                }
            }
            self.expect(Token::RightBracket)?;
        }
        Ok(Expression::List(entries))
    }
}
