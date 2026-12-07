//! [`CsvRow`], the untyped record.

use crate::config::{CsvEmptyAs, Dialect};
use crate::de::{DeError, width};
use crate::field::{self, Raw};
use crate::scan::Span;
use std::sync::Arc;

/// One record's fields, untyped: each is null or bytes, escapes undone.
///
/// An unquoted field equal to the `null_marker` text is null. An unquoted empty
/// field is null under `empty_as: null` and empty bytes otherwise. A
/// quoted field is never null. Under `ragged: pad` a missing trailing field
/// is null.
///
/// Names come from `columns`, or from a `Document` payload's header. A row
/// read without either has none, and its fields are read by position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvRow {
    names: Option<Arc<[Box<str>]>>,
    data: Vec<u8>,
    slots: Vec<Option<(usize, usize)>>,
}

/// One field of a [`CsvRow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CsvField<'a> {
    /// A null field.
    Null,
    /// The field's bytes.
    Value(&'a [u8]),
}

impl<'a> CsvField<'a> {
    /// Whether the field is null.
    #[must_use]
    pub fn is_null(self) -> bool {
        self == CsvField::Null
    }

    /// The field's bytes, or `None` when it is null.
    #[must_use]
    pub fn as_bytes(self) -> Option<&'a [u8]> {
        match self {
            CsvField::Null => None,
            CsvField::Value(b) => Some(b),
        }
    }

    /// The field as text, or `None` when it is null or not UTF-8.
    #[must_use]
    pub fn as_str(self) -> Option<&'a str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }
}

impl CsvRow {
    /// Build a row from one record's fields.
    pub(crate) fn read(
        dialect: &Dialect,
        buf: &[u8],
        spans: &[Span],
        names: Option<&Arc<[Box<str>]>>,
        scratch: &mut Vec<u8>,
    ) -> Result<CsvRow, DeError> {
        let width = width(dialect.ragged, spans.len(), names.map(|n| n.len()))?;
        // The fields' raw bytes bound their decoded bytes, since an escape
        // only shrinks, so the buffer is sized once.
        let mut data = Vec::with_capacity(spans.iter().map(|s| s.end - s.start).sum());
        let mut slots = Vec::with_capacity(width);
        for i in 0..width {
            let raw = match spans.get(i) {
                Some(&span) => {
                    field::read(dialect, buf, span, scratch).map_err(|t| DeError::at(i, t))?
                }
                None => Raw::Null,
            };
            let slot = match raw {
                Raw::Null => None,
                Raw::Empty if dialect.empty_as == CsvEmptyAs::Null => None,
                Raw::Empty => Some((data.len(), data.len())),
                Raw::Text(t) => {
                    let start = data.len();
                    data.extend_from_slice(t);
                    Some((start, data.len()))
                }
            };
            slots.push(slot);
        }
        Ok(CsvRow {
            names: names.cloned(),
            data,
            slots,
        })
    }

    /// How many fields the row has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the row has no fields.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Field `i`, or `None` past the last field.
    #[must_use]
    pub fn get(&self, i: usize) -> Option<CsvField<'_>> {
        self.slots.get(i).map(|slot| match *slot {
            None => CsvField::Null,
            Some((start, end)) => CsvField::Value(&self.data[start..end]),
        })
    }

    /// The field in the column named `name`, or `None` when the row has no
    /// such column or no names.
    #[must_use]
    pub fn get_by_name(&self, name: &str) -> Option<CsvField<'_>> {
        let i = self.names.as_deref()?.iter().position(|n| &**n == name)?;
        self.get(i)
    }

    /// The column names, when the row has them.
    #[must_use]
    pub fn names(&self) -> Option<&[Box<str>]> {
        self.names.as_deref()
    }

    /// The fields, in order.
    pub fn iter(&self) -> impl Iterator<Item = CsvField<'_>> {
        (0..self.len()).filter_map(|i| self.get(i))
    }
}
