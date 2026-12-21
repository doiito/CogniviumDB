//! Lossless hints from bound expressions. DataFusion retains every predicate.
//! Never peel a cast or push only one arm of a disjunction.
use arrow_schema::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};

const MAX_MEMBERS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Literal {
    Text(String),
    Signed(i64),
    Unsigned(u64),
    Boolean(bool),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    Equal,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    Prefix,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    Compare(Comparison, Literal),
    In(Vec<Literal>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Predicate {
    pub field: String,
    pub condition: Condition,
}

impl Predicate {
    pub(crate) fn single_id(&self) -> Option<&str> {
        match &self.condition {
            Condition::Compare(Comparison::Equal, Literal::Text(s)) if self.field == "id" => {
                Some(s)
            }
            _ => None,
        }
    }
}

fn column<'a>(schema: &'a Schema, expr: &'a Expr) -> Option<(&'a str, &'a DataType)> {
    let Expr::Column(c) = expr else { return None };
    let field = schema.field_with_name(&c.name).ok()?;
    Some((field.name(), field.data_type()))
}

fn literal(ty: &DataType, expr: &Expr) -> Option<Literal> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    Some(match (ty, value) {
        (DataType::Utf8, ScalarValue::Utf8(Some(x)) | ScalarValue::Utf8View(Some(x))) => {
            Literal::Text(x.clone())
        }
        (DataType::Boolean, ScalarValue::Boolean(Some(x))) => Literal::Boolean(*x),
        (DataType::Int64, ScalarValue::Int64(Some(x))) => Literal::Signed(*x),
        (DataType::UInt64, ScalarValue::UInt64(Some(x))) => Literal::Unsigned(*x),
        _ => return None,
    })
}

fn comparison(schema: &Schema, expr: &Expr) -> Option<Predicate> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    let ((field, ty), value, flipped) = if let Some(c) = column(schema, &b.left) {
        (c, &b.right, false)
    } else {
        (column(schema, &b.right)?, &b.left, true)
    };
    use Comparison::*;
    let op = match (b.op, flipped) {
        (Operator::Eq, _) => Equal,
        (Operator::Lt, false) | (Operator::Gt, true) => Less,
        (Operator::LtEq, false) | (Operator::GtEq, true) => LessEqual,
        (Operator::Gt, false) | (Operator::Lt, true) => Greater,
        (Operator::GtEq, false) | (Operator::LtEq, true) => GreaterEqual,
        _ => return None,
    };
    if ty == &DataType::Boolean && op != Equal {
        return None;
    }
    Some(Predicate {
        field: field.into(),
        condition: Condition::Compare(op, literal(ty, value)?),
    })
}

fn alternative(schema: &Schema, expr: &Expr) -> Option<Predicate> {
    if let Expr::InList(list) = expr {
        if list.negated || !(1..=MAX_MEMBERS).contains(&list.list.len()) {
            return None;
        }
        let (field, ty) = column(schema, &list.expr)?;
        let values = list
            .list
            .iter()
            .map(|e| literal(ty, e))
            .collect::<Option<_>>()?;
        return Some(Predicate {
            field: field.into(),
            condition: Condition::In(values),
        });
    }
    comparison(schema, expr)
}

fn membership(schema: &Schema, expr: &Expr) -> Option<Predicate> {
    let mut stack = vec![expr];
    let mut values = Vec::new();
    let mut field = None;
    while let Some(expr) = stack.pop() {
        if let Expr::BinaryExpr(b) = expr
            && b.op == Operator::Or
        {
            if stack.len() >= MAX_MEMBERS {
                return None;
            }
            stack.extend([b.left.as_ref(), b.right.as_ref()]);
            continue;
        }
        let p = alternative(schema, expr)?;
        if field.as_ref().is_some_and(|name| name != &p.field) {
            return None;
        }
        field = Some(p.field);
        match p.condition {
            Condition::Compare(Comparison::Equal, value) => values.push(value),
            Condition::In(members) => values.extend(members),
            _ => return None,
        }
        if values.len() > MAX_MEMBERS {
            return None;
        }
    }
    values.sort_unstable();
    values.dedup();
    Some(Predicate {
        field: field?,
        condition: Condition::In(values),
    })
}

pub(crate) fn translate(schema: &Schema, expr: &Expr) -> Option<Predicate> {
    match expr {
        Expr::InList(_) => membership(schema, expr),
        Expr::BinaryExpr(b) if b.op == Operator::Or => membership(schema, expr),
        Expr::Like(like)
            if !like.negated && !like.case_insensitive && like.escape_char.is_none() =>
        {
            let (field, ty) = column(schema, &like.expr)?;
            let Literal::Text(pattern) = literal(ty, &like.pattern)? else {
                return None;
            };
            let prefix = pattern.strip_suffix('%')?;
            if prefix.is_empty() || prefix.contains(['_', '%', '\\']) {
                return None;
            }
            Some(Predicate {
                field: field.into(),
                condition: Condition::Compare(Comparison::Prefix, Literal::Text(prefix.into())),
            })
        }
        _ => comparison(schema, expr),
    }
}
