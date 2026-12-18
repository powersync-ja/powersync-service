use std::cmp::Ordering;

use crate::sync_plan::{
    Frame,
    SqliteValue::{self, Null},
    processor_group::Slot,
};

pub mod binary;
mod bool;
pub mod cast;
pub mod functions;
pub mod json;
pub mod table_valued;

pub use bool::*;

pub fn scalar_in<'a>(frame: &Frame<'a>, target: Slot, compare: &[Slot]) -> SqliteValue<'a> {
    let target = frame[target];
    if target.is_null() {
        return Null {
            is_undefined: false,
        };
    }

    let mut has_null_comparison = false;
    for slot in compare {
        let evaluated = frame[*slot];
        if evaluated.is_null() {
            has_null_comparison = true;
            continue;
        }

        if target.compare(&evaluated) == Ordering::Equal {
            return SQLITE_TRUE;
        }
    }

    if has_null_comparison {
        Null {
            is_undefined: false,
        }
    } else {
        SQLITE_FALSE
    }
}

pub fn between<'a>(frame: &Frame<'a>, value: Slot, low: Slot, high: Slot) -> SqliteValue<'a> {
    let (value, low, high) = (frame[value], frame[low], frame[high]);
    if value.is_null() || low.is_null() || high.is_null() {
        return Null {
            is_undefined: false,
        };
    }

    (value.compare(&low).is_ge() && value.compare(&high).is_le()).into()
}
