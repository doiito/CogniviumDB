use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Result, StableError};

use super::{TypedColumnValue, TypedValueKind};
use crate::typed::contract::MAX_TYPED_VALUE_BYTES;

const BUILTIN_SCALAR_ID: u32 = 1;
const FIRST_EXTENSION_ID: u32 = 1_024;
const MAX_ALGORITHMS: usize = 4_096;
const MAX_ALGORITHM_NAME_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypedPredicateAlgorithmKey {
    pub id: u32,
    pub version: u16,
}

impl TypedPredicateAlgorithmKey {
    pub const fn new(id: u32, version: u16) -> Self {
        Self { id, version }
    }

    pub const fn scalar_v1() -> Self {
        Self::new(BUILTIN_SCALAR_ID, 1)
    }

    fn validate(self) -> Result<()> {
        if self.id == 0 || self.version == 0 {
            return Err(invalid(
                "typed predicate algorithm identity must be non-zero",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TypedPredicateOperator {
    IsNull = 1,
    IsNotNull = 2,
    Equal = 3,
    LessThan = 4,
    LessOrEqual = 5,
    GreaterThan = 6,
    GreaterOrEqual = 7,
    Between = 8,
    Prefix = 9,
}

const KINDS: [TypedValueKind; 7] = [
    TypedValueKind::Boolean,
    TypedValueKind::SignedInteger,
    TypedValueKind::FiniteFloat,
    TypedValueKind::TimestampMillis,
    TypedValueKind::Utf8String,
    TypedValueKind::ResourceReference,
    TypedValueKind::UnsignedInteger,
];

const OPERATORS: [TypedPredicateOperator; 9] = [
    TypedPredicateOperator::IsNull,
    TypedPredicateOperator::IsNotNull,
    TypedPredicateOperator::Equal,
    TypedPredicateOperator::LessThan,
    TypedPredicateOperator::LessOrEqual,
    TypedPredicateOperator::GreaterThan,
    TypedPredicateOperator::GreaterOrEqual,
    TypedPredicateOperator::Between,
    TypedPredicateOperator::Prefix,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPredicateBound {
    pub value: TypedColumnValue,
    pub inclusive: bool,
}

impl TypedPredicateBound {
    pub const fn new(value: TypedColumnValue, inclusive: bool) -> Self {
        Self { value, inclusive }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPredicate {
    algorithm: TypedPredicateAlgorithmKey,
    kind: TypedValueKind,
    operator: TypedPredicateOperator,
    lower: Option<TypedPredicateBound>,
    upper: Option<TypedPredicateBound>,
}

impl TypedPredicate {
    pub fn is_null(algorithm: TypedPredicateAlgorithmKey, kind: TypedValueKind) -> Result<Self> {
        Self::new(algorithm, kind, TypedPredicateOperator::IsNull, None, None)
    }

    pub fn is_not_null(
        algorithm: TypedPredicateAlgorithmKey,
        kind: TypedValueKind,
    ) -> Result<Self> {
        Self::new(
            algorithm,
            kind,
            TypedPredicateOperator::IsNotNull,
            None,
            None,
        )
    }

    pub fn equal(algorithm: TypedPredicateAlgorithmKey, value: TypedColumnValue) -> Result<Self> {
        let kind = value.kind();
        Self::new(
            algorithm,
            kind,
            TypedPredicateOperator::Equal,
            Some(TypedPredicateBound::new(value, true)),
            None,
        )
    }

    pub fn compare(
        algorithm: TypedPredicateAlgorithmKey,
        operator: TypedPredicateOperator,
        value: TypedColumnValue,
    ) -> Result<Self> {
        let kind = value.kind();
        let inclusive = matches!(
            operator,
            TypedPredicateOperator::LessOrEqual | TypedPredicateOperator::GreaterOrEqual
        );
        let bound = TypedPredicateBound::new(value, inclusive);
        match operator {
            TypedPredicateOperator::LessThan | TypedPredicateOperator::LessOrEqual => {
                Self::new(algorithm, kind, operator, None, Some(bound))
            }
            TypedPredicateOperator::GreaterThan | TypedPredicateOperator::GreaterOrEqual => {
                Self::new(algorithm, kind, operator, Some(bound), None)
            }
            _ => Err(invalid(
                "typed comparison requires a one-sided range operator",
            )),
        }
    }

    pub fn between(
        algorithm: TypedPredicateAlgorithmKey,
        lower: TypedPredicateBound,
        upper: TypedPredicateBound,
    ) -> Result<Self> {
        let kind = lower.value.kind();
        Self::new(
            algorithm,
            kind,
            TypedPredicateOperator::Between,
            Some(lower),
            Some(upper),
        )
    }

    pub fn prefix(
        algorithm: TypedPredicateAlgorithmKey,
        kind: TypedValueKind,
        prefix: impl Into<String>,
    ) -> Result<Self> {
        let prefix = prefix.into();
        let value = match kind {
            TypedValueKind::Utf8String => TypedColumnValue::Utf8String(prefix),
            TypedValueKind::ResourceReference => TypedColumnValue::ResourceReference(prefix),
            _ => return Err(invalid("typed prefix requires a string or reference kind")),
        };
        Self::new(
            algorithm,
            kind,
            TypedPredicateOperator::Prefix,
            Some(TypedPredicateBound::new(value, true)),
            None,
        )
    }

    fn new(
        algorithm: TypedPredicateAlgorithmKey,
        kind: TypedValueKind,
        operator: TypedPredicateOperator,
        lower: Option<TypedPredicateBound>,
        upper: Option<TypedPredicateBound>,
    ) -> Result<Self> {
        algorithm.validate()?;
        let predicate = Self {
            algorithm,
            kind,
            operator,
            lower,
            upper,
        };
        predicate.validate()?;
        Ok(predicate)
    }

    pub const fn algorithm(&self) -> TypedPredicateAlgorithmKey {
        self.algorithm
    }

    pub const fn kind(&self) -> TypedValueKind {
        self.kind
    }

    pub const fn operator(&self) -> TypedPredicateOperator {
        self.operator
    }

    pub const fn lower(&self) -> Option<&TypedPredicateBound> {
        self.lower.as_ref()
    }

    pub const fn upper(&self) -> Option<&TypedPredicateBound> {
        self.upper.as_ref()
    }

    fn validate(&self) -> Result<()> {
        let expected_shape = match self.operator {
            TypedPredicateOperator::IsNull | TypedPredicateOperator::IsNotNull => {
                self.lower.is_none() && self.upper.is_none()
            }
            TypedPredicateOperator::Equal | TypedPredicateOperator::Prefix => {
                self.lower.is_some() && self.upper.is_none()
            }
            TypedPredicateOperator::LessThan | TypedPredicateOperator::LessOrEqual => {
                self.lower.is_none() && self.upper.is_some()
            }
            TypedPredicateOperator::GreaterThan | TypedPredicateOperator::GreaterOrEqual => {
                self.lower.is_some() && self.upper.is_none()
            }
            TypedPredicateOperator::Between => self.lower.is_some() && self.upper.is_some(),
        };
        if !expected_shape {
            return Err(invalid("typed predicate operand shape is invalid"));
        }
        for bound in self.lower.iter().chain(&self.upper) {
            if bound.value.kind() != self.kind || bound.value.value_bytes() > MAX_TYPED_VALUE_BYTES
            {
                return Err(invalid("typed predicate operand kind or size is invalid"));
            }
        }
        if self.operator == TypedPredicateOperator::Prefix
            && !matches!(
                self.kind,
                TypedValueKind::Utf8String | TypedValueKind::ResourceReference
            )
        {
            return Err(invalid("typed prefix kind is invalid"));
        }
        if let (Some(lower), Some(upper)) = (&self.lower, &self.upper) {
            match lower.value.cmp(&upper.value) {
                Ordering::Greater => return Err(invalid("typed predicate range is reversed")),
                Ordering::Equal if !(lower.inclusive && upper.inclusive) => {
                    return Err(invalid("typed predicate range is empty"));
                }
                Ordering::Less | Ordering::Equal => {}
            }
        }
        Ok(())
    }
}

pub trait TypedPredicateAlgorithm: std::fmt::Debug + Send + Sync {
    fn key(&self) -> TypedPredicateAlgorithmKey;

    fn name(&self) -> &'static str;

    fn supports(&self, kind: TypedValueKind, operator: TypedPredicateOperator) -> bool;

    fn evaluate(
        &self,
        predicate: &TypedPredicate,
        value: Option<&TypedColumnValue>,
    ) -> Result<bool>;
}

#[derive(Debug, Clone, Default)]
pub struct TypedPredicateRegistry {
    algorithms: BTreeMap<TypedPredicateAlgorithmKey, Arc<dyn TypedPredicateAlgorithm>>,
}

impl TypedPredicateRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .insert_builtin(Arc::new(ScalarPredicateV1))
            .expect("built-in typed predicate identity is valid and unique");
        registry
    }

    pub fn register(&mut self, algorithm: Arc<dyn TypedPredicateAlgorithm>) -> Result<()> {
        if algorithm.key().id < FIRST_EXTENSION_ID {
            return Err(invalid(
                "typed predicate extension uses a reserved algorithm ID",
            ));
        }
        self.insert(algorithm)
    }

    pub fn evaluate(
        &self,
        predicate: &TypedPredicate,
        value: Option<&TypedColumnValue>,
    ) -> Result<bool> {
        predicate.validate()?;
        if value.is_some_and(|value| value.kind() != predicate.kind) {
            return Err(invalid("typed predicate candidate kind is invalid"));
        }
        let algorithm = self.algorithms.get(&predicate.algorithm).ok_or_else(|| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                "typed predicate algorithm is not registered",
            )
        })?;
        if !algorithm.supports(predicate.kind, predicate.operator) {
            return Err(unsupported(
                "typed predicate algorithm does not support the kind/operator",
            ));
        }
        algorithm.evaluate(predicate, value)
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.typed-predicate-registry.v1\0");
        hasher.update(&(self.algorithms.len() as u32).to_le_bytes());
        for (key, algorithm) in &self.algorithms {
            hasher.update(&key.id.to_le_bytes());
            hasher.update(&key.version.to_le_bytes());
            let name = algorithm.name().as_bytes();
            hasher.update(&(name.len() as u32).to_le_bytes());
            hasher.update(name);
            for kind in KINDS {
                for operator in OPERATORS {
                    hasher.update(&[u8::from(algorithm.supports(kind, operator))]);
                }
            }
        }
        *hasher.finalize().as_bytes()
    }

    fn insert_builtin(&mut self, algorithm: Arc<dyn TypedPredicateAlgorithm>) -> Result<()> {
        self.insert(algorithm)
    }

    fn insert(&mut self, algorithm: Arc<dyn TypedPredicateAlgorithm>) -> Result<()> {
        let key = algorithm.key();
        key.validate()?;
        let name = algorithm.name();
        if name.trim().is_empty() || name.len() > MAX_ALGORITHM_NAME_BYTES {
            return Err(invalid("typed predicate algorithm name is invalid"));
        }
        if !KINDS
            .iter()
            .any(|kind| OPERATORS.iter().any(|op| algorithm.supports(*kind, *op)))
        {
            return Err(invalid("typed predicate algorithm has no capability"));
        }
        if self.algorithms.len() >= MAX_ALGORITHMS {
            return Err(invalid("typed predicate registry exceeds its hard limit"));
        }
        if self.algorithms.contains_key(&key) {
            return Err(invalid("typed predicate algorithm is already registered"));
        }
        self.algorithms.insert(key, algorithm);
        Ok(())
    }
}

#[derive(Debug)]
struct ScalarPredicateV1;

impl TypedPredicateAlgorithm for ScalarPredicateV1 {
    fn key(&self) -> TypedPredicateAlgorithmKey {
        TypedPredicateAlgorithmKey::scalar_v1()
    }

    fn name(&self) -> &'static str {
        "scalar"
    }

    fn supports(&self, kind: TypedValueKind, operator: TypedPredicateOperator) -> bool {
        match operator {
            TypedPredicateOperator::IsNull
            | TypedPredicateOperator::IsNotNull
            | TypedPredicateOperator::Equal => true,
            TypedPredicateOperator::Prefix => matches!(
                kind,
                TypedValueKind::Utf8String | TypedValueKind::ResourceReference
            ),
            TypedPredicateOperator::LessThan
            | TypedPredicateOperator::LessOrEqual
            | TypedPredicateOperator::GreaterThan
            | TypedPredicateOperator::GreaterOrEqual
            | TypedPredicateOperator::Between => kind != TypedValueKind::Boolean,
        }
    }

    fn evaluate(
        &self,
        predicate: &TypedPredicate,
        value: Option<&TypedColumnValue>,
    ) -> Result<bool> {
        match predicate.operator {
            TypedPredicateOperator::IsNull => return Ok(value.is_none()),
            TypedPredicateOperator::IsNotNull => return Ok(value.is_some()),
            _ if value.is_none() => return Ok(false),
            _ => {}
        }
        let value = value.expect("null was handled above");
        match predicate.operator {
            TypedPredicateOperator::Equal => Ok(value == &predicate.lower().unwrap().value),
            TypedPredicateOperator::LessThan | TypedPredicateOperator::LessOrEqual => {
                Ok(meets_upper(value, predicate.upper().unwrap()))
            }
            TypedPredicateOperator::GreaterThan | TypedPredicateOperator::GreaterOrEqual => {
                Ok(meets_lower(value, predicate.lower().unwrap()))
            }
            TypedPredicateOperator::Between => Ok(meets_lower(value, predicate.lower().unwrap())
                && meets_upper(value, predicate.upper().unwrap())),
            TypedPredicateOperator::Prefix => match (value, &predicate.lower().unwrap().value) {
                (TypedColumnValue::Utf8String(value), TypedColumnValue::Utf8String(prefix))
                | (
                    TypedColumnValue::ResourceReference(value),
                    TypedColumnValue::ResourceReference(prefix),
                ) => Ok(value.starts_with(prefix)),
                _ => Err(invalid("typed prefix operand is inconsistent")),
            },
            TypedPredicateOperator::IsNull | TypedPredicateOperator::IsNotNull => unreachable!(),
        }
    }
}

fn meets_lower(value: &TypedColumnValue, bound: &TypedPredicateBound) -> bool {
    match value.cmp(&bound.value) {
        Ordering::Greater => true,
        Ordering::Equal => bound.inclusive,
        Ordering::Less => false,
    }
}

fn meets_upper(value: &TypedColumnValue, bound: &TypedPredicateBound) -> bool {
    match value.cmp(&bound.value) {
        Ordering::Less => true,
        Ordering::Equal => bound.inclusive,
        Ordering::Greater => false,
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_PREDICATE", message)
}

fn unsupported(message: impl Into<String>) -> StableError {
    StableError::new("UNSUPPORTED_TYPED_PREDICATE", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_null_exact_range_and_prefix_are_canonical() {
        let registry = TypedPredicateRegistry::with_builtins();
        let scalar = TypedPredicateAlgorithmKey::scalar_v1();
        for value in [
            TypedColumnValue::Boolean(false),
            TypedColumnValue::SignedInteger(i64::MIN),
            TypedColumnValue::UnsignedInteger(u64::MAX),
            TypedColumnValue::FiniteFloat(crate::FiniteF64::new(-0.0).unwrap()),
            TypedColumnValue::TimestampMillis(-1),
            TypedColumnValue::Utf8String("知识".into()),
            TypedColumnValue::ResourceReference("resource:1".into()),
        ] {
            let exact = TypedPredicate::equal(scalar, value.clone()).unwrap();
            assert!(registry.evaluate(&exact, Some(&value)).unwrap());
            assert!(!registry.evaluate(&exact, None).unwrap());
            let not_null = TypedPredicate::is_not_null(scalar, value.kind()).unwrap();
            assert!(registry.evaluate(&not_null, Some(&value)).unwrap());
        }
        let is_null = TypedPredicate::is_null(scalar, TypedValueKind::SignedInteger).unwrap();
        assert!(registry.evaluate(&is_null, None).unwrap());
        assert!(
            !registry
                .evaluate(&is_null, Some(&TypedColumnValue::SignedInteger(1)))
                .unwrap()
        );
        let exact = TypedPredicate::equal(scalar, TypedColumnValue::SignedInteger(-7)).unwrap();
        assert!(
            registry
                .evaluate(&exact, Some(&TypedColumnValue::SignedInteger(-7)))
                .unwrap()
        );
        assert!(!registry.evaluate(&exact, None).unwrap());

        let range = TypedPredicate::between(
            scalar,
            TypedPredicateBound::new(TypedColumnValue::SignedInteger(-7), false),
            TypedPredicateBound::new(TypedColumnValue::SignedInteger(9), true),
        )
        .unwrap();
        assert!(
            !registry
                .evaluate(&range, Some(&TypedColumnValue::SignedInteger(-7)))
                .unwrap()
        );
        assert!(
            registry
                .evaluate(&range, Some(&TypedColumnValue::SignedInteger(9)))
                .unwrap()
        );
        let prefix = TypedPredicate::prefix(scalar, TypedValueKind::Utf8String, "知识").unwrap();
        assert!(
            registry
                .evaluate(
                    &prefix,
                    Some(&TypedColumnValue::Utf8String("知识数据库".into()))
                )
                .unwrap()
        );
        let empty = TypedPredicate::prefix(scalar, TypedValueKind::Utf8String, "").unwrap();
        assert!(
            registry
                .evaluate(&empty, Some(&TypedColumnValue::Utf8String("any".into())))
                .unwrap()
        );
        let reference = TypedPredicate::prefix(
            scalar,
            TypedValueKind::ResourceReference,
            "tenant/resource/",
        )
        .unwrap();
        assert!(
            registry
                .evaluate(
                    &reference,
                    Some(&TypedColumnValue::ResourceReference(
                        "tenant/resource/42".into()
                    ))
                )
                .unwrap()
        );
    }

    #[test]
    fn invalid_and_unsupported_predicates_fail_closed() {
        let scalar = TypedPredicateAlgorithmKey::scalar_v1();
        assert_eq!(
            TypedPredicate::compare(
                scalar,
                TypedPredicateOperator::Equal,
                TypedColumnValue::SignedInteger(1),
            )
            .unwrap_err()
            .code,
            "INVALID_TYPED_PREDICATE"
        );
        assert_eq!(
            TypedPredicate::between(
                scalar,
                TypedPredicateBound::new(TypedColumnValue::SignedInteger(2), true),
                TypedPredicateBound::new(TypedColumnValue::SignedInteger(1), true),
            )
            .unwrap_err()
            .code,
            "INVALID_TYPED_PREDICATE"
        );
        let boolean_range = TypedPredicate::compare(
            scalar,
            TypedPredicateOperator::LessThan,
            TypedColumnValue::Boolean(true),
        )
        .unwrap();
        assert_eq!(
            TypedPredicateRegistry::with_builtins()
                .evaluate(&boolean_range, Some(&TypedColumnValue::Boolean(false)))
                .unwrap_err()
                .code,
            "UNSUPPORTED_TYPED_PREDICATE"
        );
        let unknown = TypedPredicate::equal(
            TypedPredicateAlgorithmKey::new(2_000, 1),
            TypedColumnValue::UnsignedInteger(1),
        )
        .unwrap();
        assert_eq!(
            TypedPredicateRegistry::with_builtins()
                .evaluate(&unknown, Some(&TypedColumnValue::UnsignedInteger(1)))
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert_eq!(
            TypedPredicateRegistry::with_builtins()
                .evaluate(&unknown, Some(&TypedColumnValue::SignedInteger(1)))
                .unwrap_err()
                .code,
            "INVALID_TYPED_PREDICATE"
        );
    }

    #[derive(Debug)]
    struct Never {
        key: TypedPredicateAlgorithmKey,
        name: &'static str,
    }

    impl TypedPredicateAlgorithm for Never {
        fn key(&self) -> TypedPredicateAlgorithmKey {
            self.key
        }

        fn name(&self) -> &'static str {
            self.name
        }

        fn supports(&self, _: TypedValueKind, operator: TypedPredicateOperator) -> bool {
            operator == TypedPredicateOperator::Equal
        }

        fn evaluate(&self, _: &TypedPredicate, _: Option<&TypedColumnValue>) -> Result<bool> {
            Ok(false)
        }
    }

    #[test]
    fn extension_registration_is_failure_atomic_and_digest_order_independent() {
        let first = Arc::new(Never {
            key: TypedPredicateAlgorithmKey::new(1_024, 1),
            name: "never",
        });
        let second = Arc::new(Never {
            key: TypedPredicateAlgorithmKey::new(1_025, 1),
            name: "also_never",
        });
        let mut left = TypedPredicateRegistry::with_builtins();
        left.register(second.clone()).unwrap();
        left.register(first.clone()).unwrap();
        let digest = left.digest();
        assert_eq!(
            left.register(first.clone()).unwrap_err().code,
            "INVALID_TYPED_PREDICATE"
        );
        assert_eq!(left.digest(), digest);

        let mut right = TypedPredicateRegistry::with_builtins();
        right.register(first).unwrap();
        right.register(second).unwrap();
        assert_eq!(left.digest(), right.digest());
        let predicate = TypedPredicate::equal(
            TypedPredicateAlgorithmKey::new(1_024, 1),
            TypedColumnValue::UnsignedInteger(3),
        )
        .unwrap();
        assert!(
            !left
                .evaluate(&predicate, Some(&TypedColumnValue::UnsignedInteger(3)))
                .unwrap()
        );
    }

    #[test]
    fn builtin_registry_digest_is_golden() {
        assert_eq!(
            TypedPredicateRegistry::with_builtins().digest(),
            [
                209, 199, 113, 204, 3, 195, 83, 212, 124, 185, 5, 108, 175, 90, 155, 173,
                174, 94, 72, 199, 227, 249, 145, 169, 96, 16, 230, 64, 188, 244, 218, 37,
            ]
        );
    }
}
