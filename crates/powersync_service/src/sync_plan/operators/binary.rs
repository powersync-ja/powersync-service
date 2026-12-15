//! Implementation for binary SQL operators.
use super::cast::{Numeric, cast_as_integer, cast_as_numeric, cast_as_text};
use crate::sync_plan::{
    EvaluationError,
    SqliteValue::{self, Float, Integer, Text},
    evaluation::Frame,
    expression::BinaryOperator,
};

// Usage: sqlite_cmp!(a, <, b)
macro_rules! sqlite_cmp {
    ($a:expr, $op:tt, $b:expr) => {{
        let (a, b): (SqliteValue, SqliteValue) = ($a, $b);
        if a.is_null() || b.is_null() {
            SqliteValue::null()
        } else {
            // Orderings are ordered too (Less < Equal < Greater), so comparing the result with
            // Equal using the operator applies the operator to the values.
            (a.compare(&b) $op std::cmp::Ordering::Equal).into()
        }
    }};
}

pub fn evaluate_binary_operator<'a>(
    frame: &Frame<'a>,
    a: SqliteValue<'a>,
    operator: BinaryOperator,
    b: SqliteValue<'a>,
) -> Result<SqliteValue<'a>, EvaluationError<'a>> {
    Ok(match operator {
        BinaryOperator::Equals => sqlite_cmp!(a, ==, b),
        BinaryOperator::Less => sqlite_cmp!(a, <, b),
        BinaryOperator::LessOrEqual => sqlite_cmp!(a, <=, b),
        BinaryOperator::Greater => sqlite_cmp!(a, >, b),
        BinaryOperator::GreaterOrEqual => sqlite_cmp!(a, >=, b),
        BinaryOperator::Is => a.compare(&b).is_eq().into(),

        BinaryOperator::Plus => math_op(false, a, b, i64::checked_add, |a, b| a + b),
        BinaryOperator::Minus => math_op(false, a, b, i64::checked_sub, |a, b| a - b),
        BinaryOperator::Multiply => math_op(false, a, b, i64::checked_mul, |a, b| a * b),
        BinaryOperator::Divide => math_op(true, a, b, i64::checked_div, |a, b| a / b),
        BinaryOperator::Modulo => math_op(
            true,
            a,
            b,
            |a, b| Some(a.overflowing_rem(b).0),
            |a, b| a % b,
        ),

        BinaryOperator::Concatenate => {
            let bump = frame.arena;
            let (Some(a), Some(b)) = (cast_as_text(a, bump), cast_as_text(b, bump)) else {
                return Ok(SqliteValue::null());
            };

            Text(bumpalo::format!(in bump, "{}{}", a, b).into_bump_str())
        }

        // This doesn't handle NULLs correctly, but matches JS
        BinaryOperator::Or => (a.is_truthy() || b.is_truthy()).into(),
        BinaryOperator::And => (a.is_truthy() && b.is_truthy()).into(),

        BinaryOperator::BinaryAnd => integer_op(a, b, |a, b| Some(a & b)),
        BinaryOperator::BinaryOr => integer_op(a, b, |a, b| Some(a | b)),
        BinaryOperator::ShiftLeft => integer_op(a, b, |a, b| Some(sqlite_shift(a, b, true))),
        BinaryOperator::ShiftRight => integer_op(a, b, |a, b| Some(sqlite_shift(a, b, false))),
    })
}

fn integer_op<'a>(
    a: SqliteValue<'a>,
    b: SqliteValue<'a>,
    operator: impl FnOnce(i64, i64) -> Option<i64>,
) -> SqliteValue<'a> {
    if let (Some(a), Some(b)) = (cast_as_integer(a), cast_as_integer(b)) {
        operator(a, b).map(Integer).unwrap_or(SqliteValue::null())
    } else {
        SqliteValue::null()
    }
}

/// Evaluates math similar to SQLite, using integer math if possible and falling back to doubles if
/// needed.
fn math_op<'a>(
    division: bool,
    a: SqliteValue<'a>,
    b: SqliteValue<'a>,
    integer: impl FnOnce(i64, i64) -> Option<i64>,
    double: impl FnOnce(f64, f64) -> f64,
) -> SqliteValue<'a> {
    match (cast_as_numeric(a), cast_as_numeric(b)) {
        (None, _) | (_, None) => SqliteValue::null(),
        (_, Some(Numeric::Integer(0))) | (_, Some(Numeric::Float(0.0))) if division => {
            SqliteValue::null()
        }
        (Some(Numeric::Integer(a)), Some(Numeric::Integer(b))) => match integer(a, b) {
            Some(result) => Integer(result),
            None => Float(double(a as f64, b as f64)),
        },
        (Some(a), Some(b)) => Float(double(a.as_real(), b.as_real())),
    }
}

/// Shifts like SQLite: negative amounts shift in the other direction, and shifting by 64 or more
/// bits yields 0 (or -1 for right shifts of negative values).
fn sqlite_shift(value: i64, amount: i64, left: bool) -> i64 {
    let (left, amount) = if amount < 0 {
        (!left, amount.unsigned_abs())
    } else {
        (left, amount as u64)
    };

    if amount >= 64 {
        if left || value >= 0 { 0 } else { -1 }
    } else if left {
        // Like SQLite, treat the value as unsigned so that bits shifted out are discarded.
        ((value as u64) << amount) as i64
    } else {
        // Arithmetic shift, preserving the sign.
        value >> amount
    }
}
