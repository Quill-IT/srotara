//! Bounded logical query model shared by protocol, planner, and engine.

/// Maximum accepted expression nesting.
pub const MAX_QUERY_DEPTH: usize = 32;
/// Maximum accepted expression nodes.
pub const MAX_QUERY_NODES: usize = 1_024;
/// Maximum returned documents when no lower server policy applies.
pub const MAX_QUERY_LIMIT: usize = 10_000;

/// Typed scalar accepted by predicates.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryValue {
    /// Whole field is null.
    Null,
    /// UTF-8.
    String(String),
    /// Signed integer.
    Int64(i64),
    /// IEEE-754 binary64.
    Float64(f64),
    /// Base-ten decimal text, normalized against schema by the engine.
    Decimal(String),
    /// ISO-8601 date.
    Date(String),
    /// RFC-3339 timestamp.
    Timestamp(String),
    /// Boolean.
    Boolean(bool),
    /// Uninterpreted bytes.
    Bytes(Vec<u8>),
}

/// Inclusive or exclusive range boundary.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryBound {
    /// Typed boundary value.
    pub value: QueryValue,
    /// Whether the boundary value itself matches.
    pub inclusive: bool,
}

/// Built-in comparison evaluated after indexed candidate reduction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComparisonOperator {
    /// Equal.
    Eq,
    /// Not equal.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
}

/// Boolean typed expression.
#[derive(Clone, Debug, PartialEq)]
pub enum Expression {
    /// Scalar equality or array membership.
    Equals {
        /// Schema field name.
        field: String,
        /// Exact typed value.
        value: QueryValue,
    },
    /// Numeric, date, or timestamp range. Array fields match when any element is in range.
    Range {
        /// Schema field name.
        field: String,
        /// Optional lower boundary.
        lower: Option<QueryBound>,
        /// Optional upper boundary.
        upper: Option<QueryBound>,
    },
    /// Typed residual comparison evaluated only after index candidate reduction.
    Residual {
        /// Schema field name.
        field: String,
        /// Comparison.
        operator: ComparisonOperator,
        /// Typed scalar.
        value: QueryValue,
    },
    /// All children must match.
    And(Vec<Self>),
    /// At least one child must match.
    Or(Vec<Self>),
    /// Child must not match.
    Not(Box<Self>),
}

/// Query admission failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum QueryModelError {
    /// Expression is empty or structurally invalid.
    #[error("invalid query expression")]
    Invalid,
    /// Expression exceeds a stable resource ceiling.
    #[error("query expression exceeds bounded limits")]
    Limit,
}

impl Expression {
    /// Validates shape and resource ceilings before planning.
    pub fn validate(&self) -> Result<(), QueryModelError> {
        let mut nodes = 0_usize;
        self.validate_inner(1, &mut nodes)
    }

    fn validate_inner(&self, depth: usize, nodes: &mut usize) -> Result<(), QueryModelError> {
        if depth > MAX_QUERY_DEPTH {
            return Err(QueryModelError::Limit);
        }
        *nodes = nodes.checked_add(1).ok_or(QueryModelError::Limit)?;
        if *nodes > MAX_QUERY_NODES {
            return Err(QueryModelError::Limit);
        }
        match self {
            Self::Equals { field, .. }
            | Self::Residual { field, .. }
            | Self::Range { field, .. }
                if field.is_empty() =>
            {
                Err(QueryModelError::Invalid)
            }
            Self::Range { lower, upper, .. } if lower.is_none() && upper.is_none() => {
                Err(QueryModelError::Invalid)
            }
            Self::Equals { .. } | Self::Range { .. } | Self::Residual { .. } => Ok(()),
            Self::And(children) | Self::Or(children) => {
                if children.is_empty() {
                    return Err(QueryModelError::Invalid);
                }
                for child in children {
                    child.validate_inner(depth + 1, nodes)?;
                }
                Ok(())
            }
            Self::Not(child) => child.validate_inner(depth + 1, nodes),
        }
    }
}

/// Current implementation milestone for diagnostics.
pub const PHASE_STATUS: &str = "phase-5-correlated-query-batches";

#[cfg(test)]
mod tests {
    use super::{Expression, MAX_QUERY_DEPTH, QueryModelError, QueryValue};

    #[test]
    fn rejects_empty_boolean_and_excess_depth() {
        assert_eq!(
            Expression::And(Vec::new()).validate(),
            Err(QueryModelError::Invalid)
        );
        let mut expression = Expression::Equals {
            field: "status".to_owned(),
            value: QueryValue::String("ready".to_owned()),
        };
        for _ in 0..MAX_QUERY_DEPTH {
            expression = Expression::Not(Box::new(expression));
        }
        assert_eq!(expression.validate(), Err(QueryModelError::Limit));
    }
}
