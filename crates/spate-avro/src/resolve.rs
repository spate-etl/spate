//! A bound on what resolving one decoded value against a reader schema costs.
//!
//! apache-avro picks a union's branch by resolving the value against each
//! candidate branch, and then resolves it again against the branch it found.
//! Every union on a path therefore resolves the subtree below it at least
//! twice, and a union below another does so for each trial of the one above.
//! The cost of one datum is exponential in the number of unions that nest on
//! its path, whether or not the reader schema recurses.
//!
//! [`check_resolution`] walks a decoded value against the reader schema by the
//! rules apache-avro picks a branch with, and weighs every value in it. A
//! value weighs its size times the current multiplier. Below a union that is
//! itself below another union, the multiplier doubles and the union weighs
//! the sum of its candidates. The outermost union on a path weighs its
//! costliest candidate and leaves the multiplier alone, because the reader
//! schema fixes how many branches it tries.
//!
//! A trial against a record branch fails at the first reader field, in the
//! reader's order, that the value lacks and that has no default. Such a
//! candidate weighs one copy of the value at the multiplier above the union,
//! and the fields before that one at the doubled multiplier. Its trial
//! resolves those fields and nothing else, and where every trial of the union
//! fails, apache-avro tries every branch again and resolves them twice. So a
//! union of record types that each start with a required field of their own
//! weighs little more than the branch the value takes.
//!
//! A value the reader schema has no place for is weighed too, at the
//! multiplier of the value that holds it: each trial copies it with the rest.
//!
//! The weight leaves out what grows with the datum's size alone: the
//! outermost union's trials, and the extra copy of a datum that fails to
//! resolve for each branch of a union it fails at. Under a reader of
//! nested nullable records, at the deepest nesting [`weight_limit`] admits, a
//! datum that resolves is copied about 31 times and one that fails at its
//! deepest value about 124 times. An outermost union of k record branches of
//! like shape multiplies the second figure by k.
//!
//! The same walk counts the levels apache-avro's resolution takes, which it
//! refuses past [`VALUE_MAX_DEPTH`]: one for each value, one more for a named
//! reference, and one for the branch below a union. The count stays at or
//! below apache-avro's, so the walk never refuses a datum apache-avro would
//! resolve. At a union with several candidate branches apache-avro takes the
//! first whose trial resolves, which the walk cannot tell, so it counts the
//! shallowest of those whose trial does not fail at a missing field. A leaf
//! under a union counts no level for a named reference it may resolve
//! through, and a reader field the value lacks counts nothing. Past the limit
//! there, apache-avro refuses the datum itself.

use std::fmt;

use apache_avro::Schema;
use apache_avro::schema::{NamesRef, NamespaceRef, RecordSchema, UnionSchema};
use apache_avro::types::Value;

use crate::de::VALUE_MAX_DEPTH;

/// How many times its own size, or its encoded length where that is less,
/// doubling may add to a value's weight.
const DOUBLING_PER_UNIT: u64 = 15;

/// The weight doubling may add to every value, however small it is.
const MIN_DOUBLING: u64 = 1024;

/// The bytes of text or binary content that weigh as much as one value.
const BYTES_PER_UNIT: usize = 64;

/// The reason a datum refused for its weight carries. It quotes nothing from
/// the record.
const REFUSED: &str = "avro datum refused: resolving its nesting against the reader \
                       schema's unions exceeds the resolution limit";

/// Why resolving a value was refused before it ran.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ResolutionRefused {
    /// It would weigh more than its limit.
    Weight,
    /// It would take more levels than apache-avro's resolution allows.
    Depth,
}

/// The reason a refused datum carries. It quotes nothing from the record.
impl fmt::Display for ResolutionRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResolutionRefused::Weight => f.write_str(REFUSED),
            ResolutionRefused::Depth => write!(
                f,
                "avro datum refused: resolving it into the reader schema exceeds \
                 the depth limit of {VALUE_MAX_DEPTH}"
            ),
        }
    }
}

/// Refuse `value`, decoded from `encoded` bytes, when resolving it against
/// `reader` would weigh more than [`weight_limit`] allows, or take more levels
/// than [`VALUE_MAX_DEPTH`]. A value past both is refused for its weight.
pub(crate) fn check_resolution(
    value: &Value,
    encoded: usize,
    reader: &Schema,
    names: &NamesRef<'_>,
) -> Result<(), ResolutionRefused> {
    let walk = Walk {
        names,
        limit: weight_limit(size(value), encoded as u64),
    };
    let cost = walk.weigh(value, reader, None, 1, false)?;
    if cost.levels > usize::from(VALUE_MAX_DEPTH) {
        return Err(ResolutionRefused::Depth);
    }
    Ok(())
}

/// The weight a value of this size may reach: its size, which it weighs with
/// no doubling, and `max(15 × min(size, encoded), 1,024)` more. The encoded
/// length caps the allowance because a value can take no bytes to encode, as
/// a null does, and such values would otherwise buy doubling for nothing.
fn weight_limit(size: u64, encoded: u64) -> u64 {
    let doubling = size
        .min(encoded)
        .saturating_mul(DOUBLING_PER_UNIT)
        .max(MIN_DOUBLING);
    size.saturating_add(doubling)
}

fn content(bytes: usize) -> u64 {
    (bytes / BYTES_PER_UNIT) as u64
}

/// What one copy of this value costs without the values inside it: one, and
/// one more for each 64 bytes of content, field names or map keys it holds.
fn own(value: &Value) -> u64 {
    let content = match value {
        Value::String(text) | Value::Enum(_, text) => content(text.len()),
        Value::Bytes(bytes) | Value::Fixed(_, bytes) => content(bytes.len()),
        // A decimal gives its length only as the bytes it encodes to.
        Value::Decimal(decimal) => Vec::<u8>::try_from(decimal).map_or(0, |b| content(b.len())),
        Value::BigDecimal(decimal) => {
            let bytes = decimal.as_bigint_and_scale().0.bits() / 8;
            content(usize::try_from(bytes).unwrap_or(usize::MAX))
        }
        Value::Record(fields) => content(fields.iter().map(|(name, _)| name.len()).sum()),
        Value::Map(items) => content(items.keys().map(String::len).sum()),
        _ => 0,
    };
    content.saturating_add(1)
}

/// What one copy of the whole value costs: every value in the tree, a
/// union's wrapper included.
fn size(value: &Value) -> u64 {
    let below = match value {
        Value::Union(_, inner) => size(inner),
        Value::Record(fields) => sum(fields.iter().map(|(_, field)| size(field))),
        Value::Array(items) => sum(items.iter().map(size)),
        Value::Map(items) => sum(items.values().map(size)),
        _ => 0,
    };
    below.saturating_add(own(value))
}

fn sum(weights: impl Iterator<Item = u64>) -> u64 {
    weights.fold(0, u64::saturating_add)
}

/// What resolving one value against its schema costs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cost {
    /// Its weight, as the module docs give it.
    weight: u64,
    /// The levels of apache-avro's resolution it takes, its own included.
    levels: usize,
}

impl Cost {
    /// A value that resolves in one step, with nothing below it.
    fn leaf(weight: u64) -> Cost {
        Cost { weight, levels: 0 }
    }

    /// Its items' cost, with the collection's own weight added.
    fn holding(self, own: u64) -> Cost {
        Cost {
            weight: self.weight.saturating_add(own),
            levels: self.levels,
        }
    }
}

struct Walk<'a> {
    names: &'a NamesRef<'a>,
    limit: u64,
}

impl Walk<'_> {
    /// The cost of resolving `value` against `schema`, or the refusal once
    /// any subtree weighs more than the limit. Its weight is never less than
    /// the value's size times `multiplier`.
    fn weigh(
        &self,
        value: &Value,
        schema: &Schema,
        namespace: NamespaceRef<'_>,
        multiplier: u64,
        below_union: bool,
    ) -> Result<Cost, ResolutionRefused> {
        let (wrapper, value) = match value {
            Value::Union(_, inner) => (multiplier, &**inner),
            other => (0, other),
        };
        // apache-avro resolves a reference as a level of its own, and then
        // its definition.
        let reference = usize::from(matches!(schema, Schema::Ref { .. }));
        let below = match (self.named(schema, namespace), value) {
            (Some((Schema::Union(union), namespace)), _) => {
                self.weigh_union(value, union, namespace, multiplier, below_union)?
            }
            (Some((Schema::Record(record), namespace)), Value::Record(_) | Value::Map(_)) => {
                let namespace = record.name.namespace().or(namespace);
                self.weigh_record(value, record, namespace, multiplier, below_union)?
            }
            (Some((Schema::Array(array), namespace)), Value::Array(items)) => self
                .weigh_all(
                    items.iter(),
                    &array.items,
                    namespace,
                    multiplier,
                    below_union,
                )?
                .holding(self.copied(value, multiplier)),
            (Some((Schema::Map(map), namespace)), Value::Map(items)) => self
                .weigh_all(
                    items.values(),
                    &map.types,
                    namespace,
                    multiplier,
                    below_union,
                )?
                .holding(self.copied(value, multiplier)),
            // A leaf, a value the schema does not match, or a name the schema
            // does not define: the resolve settles it in one step, and every
            // trial above has copied all of it.
            _ => Cost::leaf(size(value).saturating_mul(multiplier)),
        };
        Ok(Cost {
            weight: self.within(below.weight.saturating_add(wrapper))?,
            levels: below.levels + 1 + reference,
        })
    }

    /// The value's own weight, without the values inside it.
    fn copied(&self, value: &Value, multiplier: u64) -> u64 {
        own(value).saturating_mul(multiplier)
    }

    /// Follow a `Ref` to its definition, as `Value::resolve_internal` does.
    fn named<'s>(
        &'s self,
        schema: &'s Schema,
        namespace: NamespaceRef<'s>,
    ) -> Option<(&'s Schema, NamespaceRef<'s>)> {
        match schema {
            Schema::Ref { name } => {
                let target = *self.names.get(&*name.fully_qualified_name(namespace))?;
                Some((target, target.namespace()))
            }
            other => Some((other, namespace)),
        }
    }

    fn within(&self, weight: u64) -> Result<u64, ResolutionRefused> {
        if weight > self.limit {
            return Err(ResolutionRefused::Weight);
        }
        Ok(weight)
    }

    /// Every value against `schema`: their weights summed, and the deepest.
    fn weigh_all<'v>(
        &self,
        values: impl Iterator<Item = &'v Value>,
        schema: &Schema,
        namespace: NamespaceRef<'_>,
        multiplier: u64,
        below_union: bool,
    ) -> Result<Cost, ResolutionRefused> {
        let mut total = Cost::leaf(0);
        for value in values {
            let cost = self.weigh(value, schema, namespace, multiplier, below_union)?;
            total = Cost {
                weight: self.within(total.weight.saturating_add(cost.weight))?,
                levels: total.levels.max(cost.levels),
            };
        }
        Ok(total)
    }

    /// A record or map value against a reader record: each of its fields
    /// against the reader field of that name. A field the reader does not
    /// name is dropped by the resolve, and weighs its size and no levels. A
    /// reader field the value lacks weighs nothing, because it adds nothing
    /// to the value's size, and counts no levels.
    fn weigh_record(
        &self,
        value: &Value,
        record: &RecordSchema,
        namespace: NamespaceRef<'_>,
        multiplier: u64,
        below_union: bool,
    ) -> Result<Cost, ResolutionRefused> {
        let mut total = Cost::leaf(self.copied(value, multiplier));
        let mut field = |name: &str, found: &Value| {
            let reader = reader_field(record, name).map(|at| &record.fields[at]);
            let cost = match reader {
                Some(reader) => {
                    self.weigh(found, &reader.schema, namespace, multiplier, below_union)?
                }
                None => Cost::leaf(size(found).saturating_mul(multiplier)),
            };
            total = Cost {
                weight: self.within(total.weight.saturating_add(cost.weight))?,
                levels: total.levels.max(cost.levels),
            };
            Ok(())
        };
        fields_of(value).try_for_each(|(name, found)| field(name, found))?;
        Ok(total)
    }

    /// Whether apache-avro resolves `value` against `branch` to pick a
    /// union's branch: an array against an array branch, a map against a map
    /// branch, and a record or a map against a record branch.
    fn candidate(&self, value: &Value, branch: &Schema, namespace: NamespaceRef<'_>) -> bool {
        matches!(
            (self.named(branch, namespace), value),
            (
                Some((Schema::Record(_), _)),
                Value::Record(_) | Value::Map(_)
            ) | (Some((Schema::Array(_), _)), Value::Array(_))
                | (Some((Schema::Map(_), _)), Value::Map(_))
        )
    }

    /// The first field of a record branch, in the reader's order, that has no
    /// default and that `value` lacks. apache-avro's trial of the branch
    /// fails there. `None` for a branch with no such field, or that is not a
    /// record.
    fn missing_field<'s>(
        &'s self,
        value: &Value,
        branch: &'s Schema,
        namespace: NamespaceRef<'s>,
    ) -> Option<(&'s RecordSchema, NamespaceRef<'s>, usize)> {
        let Some((Schema::Record(record), namespace)) = self.named(branch, namespace) else {
            return None;
        };
        let at = first_missing(record, value)?;
        Some((record, record.name.namespace().or(namespace), at))
    }

    /// The weight of a trial that fails at the field `at`: one copy of the
    /// value at `multiplier`, and the fields before that one at `doubled`.
    /// The trial resolves those fields, and where every trial of the union
    /// fails, apache-avro tries every branch again and resolves them twice.
    fn failed_trial(
        &self,
        value: &Value,
        record: &RecordSchema,
        namespace: NamespaceRef<'_>,
        at: usize,
        multiplier: u64,
        doubled: u64,
    ) -> Result<u64, ResolutionRefused> {
        let mut weight = size(value).saturating_mul(multiplier);
        for (name, found) in fields_of(value) {
            if let Some(reader) =
                reader_field(record, name).filter(|reader| (..at).contains(reader))
            {
                let schema = &record.fields[reader].schema;
                let cost = self.weigh(found, schema, namespace, doubled, true)?;
                weight = self.within(weight.saturating_add(cost.weight))?;
            }
        }
        Ok(weight)
    }

    /// The branches apache-avro resolves `value` against to pick one, as
    /// [`candidate`](Self::candidate) gives them. A candidate whose trial
    /// fails at a missing field weighs that trial, as
    /// [`failed_trial`](Self::failed_trial) gives it, and counts no levels.
    /// Its levels are the shallowest other candidate's, or one where there is
    /// none.
    fn weigh_union(
        &self,
        value: &Value,
        union: &UnionSchema,
        namespace: NamespaceRef<'_>,
        multiplier: u64,
        below_union: bool,
    ) -> Result<Cost, ResolutionRefused> {
        let doubled = if below_union {
            multiplier.saturating_mul(2)
        } else {
            multiplier
        };
        let candidates = || {
            union.variants().iter().filter_map(move |branch| {
                let namespace = branch.namespace().or(namespace);
                self.candidate(value, branch, namespace)
                    .then_some((branch, namespace))
            })
        };
        let (mut costliest, mut total) = (0u64, 0u64);
        let mut shallowest: Option<usize> = None;
        let mut tried = false;
        for (branch, namespace) in candidates() {
            // apache-avro never takes a branch whose trial fails, so its
            // levels do not count.
            let cost = match self.missing_field(value, branch, namespace) {
                Some((record, namespace, at)) => {
                    tried = true;
                    self.failed_trial(value, record, namespace, at, multiplier, doubled)?
                }
                None => {
                    let cost = self.weigh(value, branch, namespace, doubled, true)?;
                    shallowest = Some(shallowest.map_or(cost.levels, |s| s.min(cost.levels)));
                    cost.weight
                }
            };
            costliest = costliest.max(cost);
            total = total.saturating_add(cost);
        }
        let levels = match shallowest {
            Some(levels) => levels,
            // Every trial fails, and the resolve fails a level below the
            // union.
            None if tried => 1,
            // No branch is tried, so the value is resolved once, a level
            // below the union.
            None => {
                return Ok(Cost {
                    weight: size(value).saturating_mul(multiplier),
                    levels: 1,
                });
            }
        };
        if !below_union {
            return Ok(Cost {
                weight: costliest,
                levels,
            });
        }
        // Each branch is tried and the one found is resolved again. The
        // doubled multiplier over the sum of the branches bounds that.
        Ok(Cost {
            weight: self.within(total)?,
            levels,
        })
    }
}

/// The fields of a record value, or the entries of a map value, by name, as
/// apache-avro's resolve reads them against a record branch.
fn fields_of(value: &Value) -> impl Iterator<Item = (&str, &Value)> {
    let (fields, items) = match value {
        Value::Record(fields) => (Some(fields), None),
        Value::Map(items) => (None, Some(items)),
        _ => (None, None),
    };
    let fields = fields
        .into_iter()
        .flatten()
        .map(|(name, found)| (name.as_str(), found));
    let items = items
        .into_iter()
        .flatten()
        .map(|(name, found)| (name.as_str(), found));
    fields.chain(items)
}

/// The index of the reader field apache-avro matches `name` to. The resolve
/// matches by name alone. The lookup also holds aliases, and an alias can
/// take a name's entry.
fn reader_field(record: &RecordSchema, name: &str) -> Option<usize> {
    let at = *record.lookup.get(name)?;
    if record.fields[at].name == name {
        return Some(at);
    }
    record.fields.iter().position(|reader| reader.name == name)
}

/// The index of the first field of `record`, in the reader's order, that has
/// no default and that `value` lacks. One pass over the value marks the
/// fields it holds, on the stack for a record of up to 128 fields.
fn first_missing(record: &RecordSchema, value: &Value) -> Option<usize> {
    let required = |held: &dyn Fn(usize) -> bool| {
        (0..record.fields.len()).find(|&at| record.fields[at].default.is_none() && !held(at))
    };
    let held = || fields_of(value).filter_map(|(name, _)| reader_field(record, name));
    let mask = held().try_fold(0u128, |mask, at| {
        Some(mask | 1u128.checked_shl(u32::try_from(at).ok()?)?)
    });
    match mask {
        Some(mask) => required(&|at| {
            u32::try_from(at)
                .ok()
                .and_then(|at| mask.checked_shr(at))
                .is_some_and(|bit| bit & 1 == 1)
        }),
        None => {
            let mut marks = vec![false; record.fields.len()];
            held().for_each(|at| marks[at] = true);
            required(&|at| marks[at])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::schema::ResolvedSchema;

    const LIST: &str = r#"{"type":"record","name":"Node","fields":[{"name":"value","type":"long"},{"name":"next","type":["null","Node"]}]}"#;
    const TREE: &str = r#"{"type":"record","name":"Node","fields":[{"name":"l","type":["null","Node"]},{"name":"r","type":["null","Node"]}]}"#;

    fn null() -> Value {
        Value::Union(0, Box::new(Value::Null))
    }

    fn list(nodes: usize) -> Value {
        let next = match nodes {
            1 => null(),
            _ => Value::Union(1, Box::new(list(nodes - 1))),
        };
        Value::Record(vec![
            ("value".into(), Value::Long(0)),
            ("next".into(), next),
        ])
    }

    fn tree(depth: usize) -> Value {
        let child = || match depth {
            1 => null(),
            _ => Value::Union(1, Box::new(tree(depth - 1))),
        };
        Value::Record(vec![("l".into(), child()), ("r".into(), child())])
    }

    /// The weight of `value` under `schema` with no limit.
    fn weight(value: &Value, schema: &str) -> u64 {
        let schema = Schema::parse_str(schema).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        let walk = Walk {
            names: names.get_names(),
            limit: u64::MAX,
        };
        walk.weigh(value, &schema, None, 1, false).unwrap().weight
    }

    fn check(value: &Value, schema: &str) -> Result<(), ResolutionRefused> {
        let schema = Schema::parse_str(schema).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        check_resolution(value, usize::MAX, &schema, names.get_names())
    }

    /// [`check`] with the length `value` encodes to under `schema`, as a
    /// decoded datum carries it.
    #[expect(deprecated, reason = "fixtures call the datum free functions directly")]
    fn check_encoded(value: &Value, schema: &str) -> Result<(), ResolutionRefused> {
        let schema = Schema::parse_str(schema).unwrap();
        let encoded = apache_avro::to_avro_datum(&schema, value.clone())
            .unwrap()
            .len();
        let names = ResolvedSchema::new(&schema).unwrap();
        check_resolution(value, encoded, &schema, names.get_names())
    }

    /// The levels of `value`'s resolution under `schema`, with no weight
    /// limit.
    fn levels(value: &Value, schema: &str) -> usize {
        let schema = Schema::parse_str(schema).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        let walk = Walk {
            names: names.get_names(),
            limit: u64::MAX,
        };
        walk.weigh(value, &schema, None, 1, false).unwrap().levels
    }

    /// Whether apache-avro resolves `value` against `schema`.
    fn resolves(value: &Value, schema: &str) -> bool {
        let schema = Schema::parse_str(schema).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        value
            .clone()
            .resolve_with_names(&schema, names.get_names())
            .is_ok()
    }

    /// `records` records, each above the first with a nullable field that
    /// defines the next record down and a nullable field that names it. The
    /// value fills the named one, so each record is reached through a
    /// reference. The top record also holds 1,000 longs outside every union,
    /// which buy the doubling its nested unions take.
    fn by_name(records: usize) -> (String, Value) {
        let mut schema =
            r#"{"type":"record","name":"R0","fields":[{"name":"x","type":"long"}]}"#.to_owned();
        let mut value = Value::Record(vec![("x".into(), Value::Long(0))]);
        for level in 1..records {
            let below = level - 1;
            schema = format!(
                r#"{{"type":"record","name":"R{level}","fields":[{{"name":"d","type":["null",{schema}]}},{{"name":"r","type":["null","R{below}"]}}]}}"#
            );
            value = Value::Record(vec![
                ("d".into(), null()),
                ("r".into(), Value::Union(1, Box::new(value))),
            ]);
        }
        let schema = schema.replacen(
            r#""fields":["#,
            r#""fields":[{"name":"pad","type":{"type":"array","items":"long"}},"#,
            1,
        );
        let Value::Record(mut fields) = value else {
            unreachable!()
        };
        fields.insert(0, ("pad".into(), Value::Array(vec![Value::Long(0); 1000])));
        (schema, Value::Record(fields))
    }

    /// The list as nested maps, the value a writer schema of maps decodes to.
    fn map_list(nodes: usize) -> Value {
        let next = match nodes {
            1 => null(),
            _ => Value::Union(1, Box::new(map_list(nodes - 1))),
        };
        Value::Map(
            [
                ("value".to_owned(), Value::Long(0)),
                ("next".to_owned(), next),
            ]
            .into(),
        )
    }

    #[test]
    fn a_list_weighs_double_for_each_node_past_the_second() {
        let weights: Vec<u64> = (1..=10).map(|nodes| weight(&list(nodes), LIST)).collect();
        assert_eq!(weights, [4, 7, 14, 28, 56, 112, 224, 448, 896, 1792]);
    }

    #[test]
    fn a_list_resolves_up_to_nine_nodes() {
        assert_eq!(check(&list(9), LIST), Ok(()));
        assert_eq!(check(&list(10), LIST), Err(ResolutionRefused::Weight));
    }

    /// Each record below the first takes three levels: the union, the
    /// reference and the record. Eleven reach 32, the limit, and twelve 35.
    #[test]
    fn a_reference_is_a_level_of_its_own() {
        for (records, depth, admitted) in [(11, 32, true), (12, 35, false)] {
            let (schema, value) = by_name(records);
            assert_eq!(levels(&value, &schema), depth);
            assert_eq!(resolves(&value, &schema), admitted, "{records} records");
            let expected = if admitted {
                Ok(())
            } else {
                Err(ResolutionRefused::Depth)
            };
            assert_eq!(check(&value, &schema), expected, "{records} records");
        }
    }

    /// apache-avro resolves an enum under a union through the named branch,
    /// a level more than the walk counts for a leaf. The walk's count stays
    /// at or below apache-avro's.
    #[test]
    fn a_leaf_under_a_union_counts_no_level_for_a_reference() {
        let schema = r#"{"type":"record","name":"T","fields":[{"name":"a","type":{"type":"enum","name":"E","symbols":["X"]}},{"name":"b","type":["null","E"]}]}"#;
        let symbol = || Value::Enum(0, "X".into());
        let value = Value::Record(vec![
            ("a".into(), symbol()),
            ("b".into(), Value::Union(1, Box::new(symbol()))),
        ]);
        assert_eq!(levels(&value, schema), 3);
        assert!(resolves(&value, schema));
    }

    #[test]
    fn a_binary_tree_resolves_up_to_depth_five() {
        let weights: Vec<u64> = (1..=6).map(|depth| weight(&tree(depth), TREE)).collect();
        assert_eq!(weights, [5, 13, 49, 193, 769, 3073]);
        assert_eq!(check_encoded(&tree(5), TREE), Ok(()));
        assert_eq!(
            check_encoded(&tree(6), TREE),
            Err(ResolutionRefused::Weight)
        );
    }

    #[test]
    fn doubling_may_add_fifteen_times_the_size_and_at_least_1024() {
        assert_eq!(weight_limit(0, 0), 1024);
        assert_eq!(weight_limit(68, 68), 1092);
        assert_eq!(weight_limit(69, 69), 1104);
        assert_eq!(weight_limit(69, u64::MAX), 1104);
        assert_eq!(weight_limit(u64::MAX, u64::MAX), u64::MAX);
    }

    /// Nulls take no bytes to encode, so an array of them adds its size to
    /// the limit and nothing to what doubling may add.
    #[test]
    fn values_that_take_no_bytes_buy_no_doubling() {
        assert_eq!(weight_limit(1_000_000, 50), 1_001_024);
        let padded = |nodes| {
            Value::Record(vec![
                ("value".into(), Value::Long(0)),
                ("pad".into(), Value::Array(vec![Value::Null; 100_000])),
                ("next".into(), Value::Union(1, Box::new(list(nodes)))),
            ])
        };
        let schema = Schema::parse_str(LIST).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        let check = |nodes| check_resolution(&padded(nodes), 50, &schema, names.get_names());
        assert_eq!(check(8), Ok(()));
        assert_eq!(check(9), Err(ResolutionRefused::Weight));
        // The same pad with a byte for each item buys the doubling it could
        // before. Its weight admits 18 nodes, which are past the depth limit.
        let wide = |nodes| check_resolution(&padded(nodes), 100_050, &schema, names.get_names());
        assert_eq!(wide(18), Err(ResolutionRefused::Depth));
        assert_eq!(wide(19), Err(ResolutionRefused::Weight));
        assert_eq!(size(&list(9)), 28);
    }

    #[test]
    fn a_map_counts_each_of_its_values() {
        assert_eq!(size(&map_list(2)), 7);
    }

    #[test]
    fn a_field_is_found_by_name_where_the_reader_reorders_it() {
        let reordered = r#"{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]},{"name":"value","type":"long"}]}"#;
        let weights: Vec<u64> = (1..=4).map(|n| weight(&list(n), reordered)).collect();
        assert_eq!(weights, [4, 7, 14, 28]);
    }

    #[test]
    fn a_weight_equal_to_the_limit_is_admitted() {
        let schema = Schema::parse_str(LIST).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        let weigh = |limit| {
            let walk = Walk {
                names: names.get_names(),
                limit,
            };
            walk.weigh(&list(9), &schema, None, 1, false)
                .map(|cost| cost.weight)
        };
        assert_eq!(weigh(896), Ok(896));
        assert_eq!(weigh(895), Err(ResolutionRefused::Weight));
    }

    #[test]
    fn a_wide_value_is_held_to_sixteen_times_its_size() {
        let lists = format!(r#"{{"type":"array","items":{LIST}}}"#);
        let of = |nodes| Value::Array(vec![list(nodes); 100]);
        assert_eq!(size(&of(7)), 2201);
        assert_eq!(weight(&of(7), &lists), 22401);
        assert_eq!(check(&of(7), &lists), Ok(()));
        assert_eq!(size(&of(8)), 2501);
        assert_eq!(weight(&of(8), &lists), 44801);
        assert_eq!(check(&of(8), &lists), Err(ResolutionRefused::Weight));
    }

    #[test]
    fn a_map_weighs_as_the_record_it_resolves_into() {
        assert_eq!(weight(&map_list(9), LIST), 896);
        assert_eq!(check(&map_list(10), LIST), Err(ResolutionRefused::Weight));
    }

    #[test]
    fn a_reference_under_a_namespace_is_followed() {
        let list_ns = LIST.replace(r#""name":"Node","#, r#""name":"Node","namespace":"a.b","#);
        assert_eq!(weight(&list(9), &list_ns), 896);
        let outer = format!(
            r#"{{"type":"record","name":"Outer","namespace":"a.b","fields":[{{"name":"head","type":{LIST}}}]}}"#
        );
        let value = Value::Record(vec![("head".into(), list(9))]);
        assert_eq!(weight(&value, &outer), 897);
    }

    #[test]
    fn recursion_through_an_array_or_a_map_branch_doubles() {
        let through = |container: &str| {
            format!(
                r#"{{"type":"record","name":"Node","fields":[{{"name":"kids","type":["null",{{"type":"{container}","{}":"Node"}}]}}]}}"#,
                if container == "array" {
                    "items"
                } else {
                    "values"
                }
            )
        };
        fn nest(depth: usize, wrap: fn(Value) -> Value) -> Value {
            let kids = match depth {
                1 => Value::Union(0, Box::new(Value::Null)),
                _ => Value::Union(1, Box::new(wrap(nest(depth - 1, wrap)))),
            };
            Value::Record(vec![("kids".into(), kids)])
        }
        let array = |inner| Value::Array(vec![inner]);
        let map = |inner| Value::Map([("k".to_owned(), inner)].into());
        let arrays: Vec<u64> = (1..=5)
            .map(|d| weight(&nest(d, array), &through("array")))
            .collect();
        let maps: Vec<u64> = (1..=5)
            .map(|d| weight(&nest(d, map), &through("map")))
            .collect();
        assert_eq!(arrays, [3, 6, 13, 27, 55]);
        assert_eq!(maps, arrays);
    }

    #[test]
    fn a_reader_field_the_value_lacks_weighs_nothing() {
        let wider = LIST.replace(
            r#"{"name":"value","type":"long"},"#,
            r#"{"name":"value","type":"long"},{"name":"added","type":"long","default":0},"#,
        );
        assert_eq!(weight(&list(1), LIST), 4);
        assert_eq!(weight(&list(1), &wider), 4);
    }

    /// A reader that adds defaulted fields to each item of an array has no
    /// union, so no datum under it weighs more than its node count.
    #[test]
    fn added_default_fields_under_an_array_are_never_refused() {
        let added: String = (1..=7)
            .map(|i| format!(r#",{{"name":"a{i}","type":"long","default":0}}"#))
            .collect();
        let reader = format!(
            r#"{{"type":"array","items":{{"type":"record","name":"E","fields":[{{"name":"id","type":"long"}}{added}]}}}}"#
        );
        let item = Value::Record(vec![("id".into(), Value::Long(1))]);
        let items = Value::Array(vec![item; 200]);
        assert_eq!(size(&items), 401);
        assert_eq!(weight(&items, &reader), 401);
        assert_eq!(check(&items, &reader), Ok(()));
    }

    /// The floor admits a list of narrow nodes to nine. Past the floor the
    /// limit is sixteen times the datum's size, which admits seven nodes of
    /// forty fields.
    #[test]
    fn a_list_of_wide_nodes_resolves_up_to_seven_nodes() {
        let fields: String = (0..40)
            .map(|i| format!(r#"{{"name":"f{i}","type":"long"}},"#))
            .collect();
        let schema = format!(
            r#"{{"type":"record","name":"Node","fields":[{fields}{{"name":"next","type":["null","Node"]}}]}}"#
        );
        fn wide(nodes: usize) -> Value {
            let mut fields: Vec<(String, Value)> =
                (0..40).map(|i| (format!("f{i}"), Value::Long(0))).collect();
            let next = match nodes {
                1 => Value::Union(0, Box::new(Value::Null)),
                _ => Value::Union(1, Box::new(wide(nodes - 1))),
            };
            fields.push(("next".into(), next));
            Value::Record(fields)
        }
        assert_eq!(check_encoded(&wide(7), &schema), Ok(()));
        assert_eq!(
            check_encoded(&wide(8), &schema),
            Err(ResolutionRefused::Weight)
        );
    }

    #[test]
    fn a_value_with_no_union_wrapper_is_weighed_under_a_reader_union() {
        let bare = Value::Record(vec![
            ("value".into(), Value::Long(0)),
            (
                "next".into(),
                Value::Record(vec![
                    ("value".into(), Value::Long(0)),
                    ("next".into(), Value::Null),
                ]),
            ),
        ]);
        assert_eq!(size(&bare), 5);
        assert_eq!(weight(&bare, LIST), 5);
    }

    /// `depth` records nested through nullable fields, each a type of its own.
    fn nullable_chain(depth: usize) -> (String, Value) {
        let mut schema =
            r#"{"type":"record","name":"R0","fields":[{"name":"n","type":"long"}]}"#.to_owned();
        let mut value = Value::Record(vec![("n".into(), Value::Long(0))]);
        for level in 1..depth {
            schema = format!(
                r#"{{"type":"record","name":"R{level}","fields":[{{"name":"n","type":"long"}},{{"name":"inner","type":["null",{schema}]}}]}}"#
            );
            value = Value::Record(vec![
                ("n".into(), Value::Long(0)),
                ("inner".into(), Value::Union(1, Box::new(value))),
            ]);
        }
        (schema, value)
    }

    /// [`nullable_chain`] with `items` longs of value 64 in the innermost
    /// record.
    fn chain_over(depth: usize, items: usize) -> (String, Value) {
        let mut schema = r#"{"type":"record","name":"R0","fields":[{"name":"n","type":"long"},{"name":"items","type":{"type":"array","items":"long"}}]}"#.to_owned();
        let mut value = Value::Record(vec![
            ("n".into(), Value::Long(0)),
            ("items".into(), Value::Array(vec![Value::Long(64); items])),
        ]);
        for level in 1..depth {
            schema = format!(
                r#"{{"type":"record","name":"R{level}","fields":[{{"name":"n","type":"long"}},{{"name":"inner","type":["null",{schema}]}}]}}"#
            );
            value = Value::Record(vec![
                ("n".into(), Value::Long(0)),
                ("inner".into(), Value::Union(1, Box::new(value))),
            ]);
        }
        (schema, value)
    }

    /// `depth` levels, each `["null", A, B]` with `A` and `B` alike but for a
    /// required `tag` in `A` that the value lacks. Each trial of `A` resolves
    /// everything below it before it fails, and the value takes `B`.
    fn twin(depth: usize) -> (String, Value) {
        let mut union = r#""null""#.to_owned();
        let mut value = null();
        for level in 1..depth {
            let refs = match level {
                1 => r#""null""#.to_owned(),
                _ => format!(r#"["null","A{0}","B{0}"]"#, level - 1),
            };
            union = format!(
                r#"["null",{{"type":"record","name":"A{level}","fields":[{{"name":"n","type":"long"}},{{"name":"inner","type":{union}}},{{"name":"tag","type":"string"}}]}},{{"type":"record","name":"B{level}","fields":[{{"name":"n","type":"long"}},{{"name":"inner","type":{refs}}}]}}]"#
            );
            value = Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("n".into(), Value::Long(0)),
                    ("inner".into(), value),
                ])),
            );
        }
        let schema = format!(
            r#"{{"type":"record","name":"Root","fields":[{{"name":"n","type":"long"}},{{"name":"inner","type":{union}}}]}}"#
        );
        (
            schema,
            Value::Record(vec![("n".into(), Value::Long(0)), ("inner".into(), value)]),
        )
    }

    #[test]
    fn unions_that_nest_without_recursion_are_refused_once_they_compound() {
        let (schema, value) = nullable_chain(16);
        assert_eq!(check(&value, &schema), Err(ResolutionRefused::Weight));
        let (schema, value) = twin(8);
        assert_eq!(check(&value, &schema), Err(ResolutionRefused::Weight));

        let mut arrays = r#""long""#.to_owned();
        let mut wide = Value::Long(0);
        for _ in 0..12 {
            arrays = format!(r#"{{"type":"array","items":["null",{arrays}]}}"#);
            wide = Value::Array(vec![Value::Union(1, Box::new(wide)); 2]);
        }
        assert_eq!(size(&wide), 16381);
        assert_eq!(weight(&wide, &arrays), 12_582_913);
        assert_eq!(check(&wide, &arrays), Err(ResolutionRefused::Weight));
    }

    /// The outermost union weighs its branch once, and each one below it
    /// doubles.
    #[test]
    fn a_nullable_chain_resolves_up_to_nine_records() {
        let weights: Vec<u64> = (7..=10)
            .map(|depth| {
                let (schema, value) = nullable_chain(depth);
                weight(&value, &schema)
            })
            .collect();
        assert_eq!(weights, [160, 320, 640, 1280]);
        let (schema, value) = nullable_chain(9);
        assert_eq!(check_encoded(&value, &schema), Ok(()));
        let (schema, value) = nullable_chain(10);
        assert_eq!(
            check_encoded(&value, &schema),
            Err(ResolutionRefused::Weight)
        );
        // 200 longs buy the doubling of six records, and not of seven.
        let (schema, value) = chain_over(6, 200);
        assert_eq!(check_encoded(&value, &schema), Ok(()));
        let (schema, value) = chain_over(7, 200);
        assert_eq!(
            check_encoded(&value, &schema),
            Err(ResolutionRefused::Weight)
        );
    }

    /// A walk that weighed every candidate in full would visit about 2^30
    /// values here. The limit stops it within the first few.
    #[test]
    fn a_walk_below_nested_unions_stops_at_the_limit() {
        let (schema, value) = twin(30);
        assert_eq!(check(&value, &schema), Err(ResolutionRefused::Weight));
    }

    #[test]
    fn like_shaped_record_branches_weigh_as_one_at_the_outermost_union() {
        let branch = |name: &str, inner: &str| {
            format!(
                r#"{{"type":"record","name":"{name}","fields":[{{"name":"items","type":{{"type":"array","items":"long"}}}},{{"name":"inner","type":{inner}}}]}}"#
            )
        };
        let six = |prefix: &str, inner: &dyn Fn(usize) -> String| {
            let branches: Vec<String> = (0..6)
                .map(|i| branch(&format!("{prefix}{i}"), &inner(i)))
                .collect();
            format!(r#"["null",{}]"#, branches.join(","))
        };
        let null = |_| r#""null""#.to_owned();
        let record = |inner| {
            Value::Record(vec![
                ("items".into(), Value::Array(vec![Value::Long(0); 300])),
                ("inner".into(), inner),
            ])
        };
        let alone = six("A", &null);
        let one = Value::Union(1, Box::new(record(Value::Null)));
        assert_eq!(weight(&one, &alone), 304);
        assert_eq!(check(&one, &alone), Ok(()));

        let nested = branch("Root", &six("B", &|i| six(&format!("C{i}x"), &null)));
        let two = record(Value::Union(
            1,
            Box::new(record(Value::Union(1, Box::new(record(Value::Null))))),
        ));
        assert_eq!(weight(&two, &nested), 4242);
        assert_eq!(check(&two, &nested), Ok(()));
    }

    #[test]
    fn several_record_branches_under_recursion_are_refused_without_walking_every_trial() {
        let twins = r#"{"type":"record","name":"A","fields":[{"name":"x","type":"long"},{"name":"next","type":["null","A",{"type":"record","name":"B","fields":[{"name":"x","type":"long"},{"name":"next","type":["null","A","B"]}]}]}]}"#;
        fn chain(depth: usize) -> Value {
            let next = match depth {
                1 => Value::Union(0, Box::new(Value::Null)),
                _ => Value::Union(2, Box::new(chain(depth - 1))),
            };
            Value::Record(vec![("x".into(), Value::Long(0)), ("next".into(), next)])
        }
        assert_eq!(weight(&chain(3), twins), 22);
        assert_eq!(check(&chain(64), twins), Err(ResolutionRefused::Weight));
    }

    /// A union of `kinds` record types below an optional record. Type `M{i}`
    /// holds a string `f{i}`, with a default when `default` is set, and an
    /// array of longs, in that order or the other.
    fn methods(kinds: usize, string_first: bool, default: bool) -> String {
        let branches: Vec<String> = (1..=kinds)
            .map(|i| {
                let string = match default {
                    true => format!(r#"{{"name":"f{i}","type":"string","default":""}}"#),
                    false => format!(r#"{{"name":"f{i}","type":"string"}}"#),
                };
                let lines = r#"{"name":"lines","type":{"type":"array","items":"long"}}"#;
                let fields = match string_first {
                    true => format!("{string},{lines}"),
                    false => format!("{lines},{string}"),
                };
                format!(r#"{{"type":"record","name":"M{i}","fields":[{fields}]}}"#)
            })
            .collect();
        format!(
            r#"{{"type":"record","name":"Root","fields":[{{"name":"n","type":"long"}},{{"name":"payment","type":["null",{{"type":"record","name":"Payment","fields":[{{"name":"method","type":["null",{}]}}]}}]}}]}}"#,
            branches.join(",")
        )
    }

    /// A root whose payment holds `method`, a record of these fields.
    fn paying(method: Vec<(String, Value)>) -> Value {
        let payment = Value::Record(vec![(
            "method".into(),
            Value::Union(1, Box::new(Value::Record(method))),
        )]);
        Value::Record(vec![
            ("n".into(), Value::Long(0)),
            ("payment".into(), Value::Union(1, Box::new(payment))),
        ])
    }

    fn lines(items: usize) -> (String, Value) {
        ("lines".into(), Value::Array(vec![Value::Long(0); items]))
    }

    #[test]
    fn a_record_type_the_value_lacks_a_field_of_weighs_one_copy() {
        let first = paying(vec![("f1".into(), Value::String("x".into())), lines(300)]);
        // The two other types fail at their string field, on one copy each.
        assert_eq!(weight(&first, &methods(3, true, false)), 1217);
        // With the array first, each failing trial also resolves the array,
        // which weighs double.
        assert_eq!(weight(&first, &methods(3, false, false)), 2421);
        // A field with a default does not fail the trial, so each type is
        // resolved in full.
        assert_eq!(weight(&first, &methods(3, true, true)), 1823);

        let schema = methods(12, true, false);
        assert_eq!(check(&first, &schema), Ok(()));
        assert!(resolves(&first, &schema));
    }

    /// apache-avro looks a map's keys up as a record's field names, so a map
    /// fails a record type's trial at the same missing field.
    #[test]
    fn a_map_fails_a_record_type_at_the_field_its_keys_lack() {
        let branches: Vec<String> = (1..=3)
            .map(|i| {
                format!(
                    r#"{{"type":"record","name":"M{i}","fields":[{{"name":"f{i}","type":"string"}}]}}"#
                )
            })
            .collect();
        let schema = format!(
            r#"{{"type":"record","name":"Root","fields":[{{"name":"payment","type":["null",{{"type":"record","name":"Payment","fields":[{{"name":"method","type":["null",{}]}}]}}]}}]}}"#,
            branches.join(",")
        );
        let root = |method: Value| {
            let payment = Value::Record(vec![("method".into(), Value::Union(1, Box::new(method)))]);
            Value::Record(vec![("payment".into(), Value::Union(1, Box::new(payment)))])
        };
        let field = || ("f1".to_owned(), Value::String("x".into()));
        let record = root(Value::Record(vec![field()]));
        let map = root(Value::Map([field()].into_iter().collect()));
        assert_eq!(weight(&map, &schema), weight(&record, &schema));
        assert!(resolves(&map, &schema));
    }

    /// Each trial resolves the array before it fails at the string, so every
    /// type weighs one copy of the value and the array at double.
    #[test]
    fn a_value_every_record_type_fails_on_weighs_each_trial() {
        let none = paying(vec![lines(300)]);
        let schema = methods(3, false, false);
        assert_eq!(weight(&none, &schema), 2717);
        assert!(!resolves(&none, &schema));
    }

    /// Each type after the one the value takes fails at its string, after
    /// resolving the array, which weighs double below the `method` union.
    /// apache-avro takes the first type and resolves every datum.
    #[test]
    fn record_types_that_share_a_large_leading_field_are_refused_from_six() {
        for longs in [300, 3_000] {
            let first = paying(vec![lines(longs), ("f1".into(), Value::String("x".into()))]);
            assert_eq!(check(&first, &methods(5, false, false)), Ok(()));
            let six = methods(6, false, false);
            assert_eq!(check(&first, &six), Err(ResolutionRefused::Weight));
            assert!(resolves(&first, &six));
        }
    }

    #[test]
    fn a_record_type_fails_at_its_first_required_field_the_value_lacks() {
        for count in [3, 200] {
            let fields: Vec<String> = (0..count)
                .map(|i| format!(r#"{{"name":"f{i}","type":"long"}}"#))
                .collect();
            let schema = Schema::parse_str(&format!(
                r#"{{"type":"record","name":"R","fields":[{}]}}"#,
                fields.join(",")
            ))
            .unwrap();
            let Schema::Record(record) = &schema else {
                panic!("{schema:?}")
            };
            // The value holds its fields in the reverse of the reader's order.
            let lacking = |skip: Option<usize>| {
                Value::Record(
                    (0..count)
                        .rev()
                        .filter(|&i| Some(i) != skip)
                        .map(|i| (format!("f{i}"), Value::Long(0)))
                        .collect(),
                )
            };
            assert_eq!(first_missing(record, &lacking(None)), None);
            assert_eq!(first_missing(record, &lacking(Some(1))), Some(1));
            assert_eq!(
                first_missing(record, &lacking(Some(count - 1))),
                Some(count - 1)
            );
        }
    }

    #[test]
    fn a_field_the_value_holds_twice_is_held() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"long"}]}"#,
        )
        .unwrap();
        let Schema::Record(record) = &schema else {
            panic!("{schema:?}")
        };
        let value = Value::Record(vec![
            ("a".into(), Value::Long(0)),
            ("a".into(), Value::Long(1)),
            ("b".into(), Value::Long(0)),
        ]);
        assert_eq!(first_missing(record, &value), None);
    }

    /// Optional records `depth` deep, each requiring a `need` after its
    /// optional field, over a value that has no `need` and 1,000 longs in
    /// the innermost record. Every trial fails, at every level.
    fn needing(depth: usize) -> (String, Value) {
        let mut schema = r#"{"type":"record","name":"R0","fields":[{"name":"p","type":{"type":"array","items":"long"}},{"name":"need","type":"string"}]}"#.to_owned();
        let mut value = Value::Record(vec![(
            "p".into(),
            Value::Array(vec![Value::Long(0); 1_000]),
        )]);
        for level in 1..depth {
            schema = format!(
                r#"{{"type":"record","name":"R{level}","fields":[{{"name":"a","type":["null",{schema}],"default":null}},{{"name":"need","type":"string"}}]}}"#
            );
            value = Value::Record(vec![("a".into(), Value::Union(1, Box::new(value)))]);
        }
        (schema, value)
    }

    #[test]
    fn trials_that_all_fail_still_double_below_a_union() {
        let (schema, value) = needing(8);
        assert_eq!(check(&value, &schema), Err(ResolutionRefused::Weight));
        assert!(!resolves(&value, &schema));
    }

    /// The trial of `A` resolves `inner` before it fails at `need`. Every
    /// trial's fields before its missing one weigh double, and `inner` is a
    /// union below the `method` union, so it doubles again.
    #[test]
    fn a_failed_trial_weighs_the_unions_before_its_missing_field() {
        let x = r#"{"type":"record","name":"X","fields":[{"name":"v","type":{"type":"array","items":"long"}}]}"#;
        let schema = format!(
            r#"{{"type":"record","name":"Root","fields":[{{"name":"payment","type":["null",{{"type":"record","name":"Payment","fields":[{{"name":"method","type":["null",{{"type":"record","name":"A","fields":[{{"name":"inner","type":["null",{x}]}},{{"name":"need","type":"string"}}]}},{{"type":"record","name":"B","fields":[{{"name":"inner","type":["null","X"]}}]}}]}}]}}]}}]}}"#
        );
        let inner = Value::Record(vec![("v".into(), Value::Array(vec![Value::Long(0); 100]))]);
        let method = Value::Record(vec![("inner".into(), Value::Union(1, Box::new(inner)))]);
        let payment = Value::Record(vec![("method".into(), Value::Union(1, Box::new(method)))]);
        let value = Value::Record(vec![("payment".into(), Value::Union(1, Box::new(payment)))]);
        assert_eq!(weight(&value, &schema), 930);
        assert!(resolves(&value, &schema));
    }

    #[test]
    fn a_record_type_whose_trial_fails_counts_no_levels() {
        let deep = r#"{"type":"record","name":"Deep","fields":[{"name":"x","type":"long"},{"name":"inner","type":["null",{"type":"record","name":"Leaf","fields":[{"name":"y","type":"long"}]}]}]}"#;
        let short = r#"{"type":"record","name":"Short","fields":[{"name":"f","type":"string"},{"name":"x","type":"long"}]}"#;
        let value = Value::Record(vec![
            ("x".into(), Value::Long(0)),
            (
                "inner".into(),
                Value::Union(
                    1,
                    Box::new(Value::Record(vec![("y".into(), Value::Long(0))])),
                ),
            ),
        ]);
        let alone = format!(r#"["null",{deep}]"#);
        let both = format!(r#"["null",{short},{deep}]"#);
        assert_eq!(levels(&value, &both), levels(&value, &alone));
        assert!(resolves(&value, &both));
    }

    /// A field the reader drops is copied by every trial of the union above
    /// it, so it weighs at that union's multiplier.
    #[test]
    fn a_field_the_reader_drops_weighs_its_size_at_the_multiplier_above_it() {
        fn padded(nodes: usize, pad: usize) -> Value {
            let next = match nodes {
                1 => Value::Union(0, Box::new(Value::Null)),
                _ => Value::Union(1, Box::new(padded(nodes - 1, pad))),
            };
            Value::Record(vec![
                ("value".into(), Value::Long(0)),
                ("pad".into(), Value::Array(vec![Value::Long(0); pad])),
                ("next".into(), next),
            ])
        }
        // One node: the record, `value`, `next` and its null, and the pad.
        assert_eq!(weight(&padded(1, 10), LIST), 15);
        assert_eq!(weight(&padded(3, 10), LIST), 58);
        assert_eq!(check(&padded(7, 100), LIST), Ok(()));
        assert_eq!(check(&padded(8, 100), LIST), Err(ResolutionRefused::Weight));
        assert_eq!(
            check(&padded(15, 800), LIST),
            Err(ResolutionRefused::Weight)
        );
    }

    /// apache-avro does not apply a reader field's alias: the writer's field
    /// is dropped and the reader's takes its default.
    #[test]
    fn a_field_matched_only_by_an_alias_is_weighed_as_dropped() {
        let renamed = r#"{"type":"record","name":"Node","fields":[{"name":"value","type":"long"},{"name":"next2","aliases":["next"],"type":["null","Node"],"default":null}]}"#;
        assert_eq!(size(&list(12)), 37);
        assert_eq!(weight(&list(12), renamed), 37);
        assert_eq!(check(&list(12), renamed), Ok(()));
    }

    /// apache-avro lets a later field's alias take `next`'s lookup entry, and
    /// still resolves the writer's `next` into the field of that name.
    #[test]
    fn an_alias_that_shadows_a_field_name_does_not_hide_the_field() {
        let shadowed = LIST.replace(
            "]}",
            r#",{"name":"x","aliases":["next"],"type":"long","default":0}]}"#,
        );
        assert_eq!(weight(&list(9), &shadowed), 896);
        assert_eq!(check(&list(9), &shadowed), Ok(()));
        assert_eq!(check(&list(10), &shadowed), Err(ResolutionRefused::Weight));
    }

    #[test]
    fn a_map_key_the_reader_record_lacks_weighs_its_value() {
        let Value::Map(mut items) = map_list(1) else {
            unreachable!()
        };
        items.insert("extra".to_owned(), Value::Array(vec![Value::Long(0); 5]));
        assert_eq!(weight(&Value::Map(items), LIST), 10);
    }

    #[test]
    fn content_weighs_one_more_for_each_64_bytes() {
        assert_eq!(own(&Value::String("x".repeat(63))), 1);
        assert_eq!(own(&Value::String("x".repeat(64))), 2);
        assert_eq!(own(&Value::Bytes(vec![0; 640])), 11);
        assert_eq!(own(&Value::Fixed(128, vec![0; 128])), 3);
        assert_eq!(own(&Value::Enum(0, "x".repeat(128))), 3);
        assert_eq!(
            own(&Value::Decimal(
                apache_avro::Decimal::new([1u8; 640]).unwrap()
            )),
            11
        );
        let big: apache_avro::BigDecimal = "1".repeat(1600).parse().unwrap();
        assert_eq!(own(&Value::BigDecimal(big)), 11);
        let named = Value::Record(vec![
            ("n".repeat(64), Value::Null),
            ("m".repeat(64), Value::Null),
        ]);
        assert_eq!(own(&named), 3);
        assert_eq!(size(&named), 5);
        let keyed = Value::Map([("k".repeat(128), Value::Null)].into());
        assert_eq!(own(&keyed), 3);
        assert_eq!(weight(&Value::Bytes(vec![0; 640]), r#""bytes""#), 11);
        assert_eq!(weight(&keyed, r#"{"type":"map","values":"null"}"#), 4);
        assert_eq!(
            weight(&named, r#"{"type":"record","name":"R","fields":[]}"#),
            5
        );
    }

    #[test]
    fn a_weight_past_u64_saturates() {
        let schema = Schema::parse_str(LIST).unwrap();
        let names = ResolvedSchema::new(&schema).unwrap();
        let walk = Walk {
            names: names.get_names(),
            limit: u64::MAX,
        };
        assert_eq!(
            walk.weigh(&list(3), &schema, None, u64::MAX, false)
                .map(|cost| cost.weight),
            Ok(u64::MAX)
        );
        assert_eq!(size(&list(3)), 10);
    }
}
