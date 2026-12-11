//! The extended protocol's messages (doc/src/sgml/protocol.sgml, "Message Formats") as 19's backend reads them
//! (REL_19_0 src/backend/tcop/postgres.c:4839-5040): a message that came whole and is malformed inside
//! refuses its statement, not the connection (`src/backend/libpq/pqformat.c`).

use std::cell::Cell;

use amphora_pg_analysis::{Error, binary};

use super::wire::{PgError, Reader, SqlState};

/// What a Describe or a Close names; the unnamed one's name is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Object<'a> {
    Statement(&'a str),
    Portal(&'a str),
}

/// A message of the extended protocol but Sync and Flush.
pub enum Message<'a> {
    /// `types` are the parameters' the client gives, 0 for one left to analysis.
    Parse {
        statement: &'a str,
        sql: &'a str,
        types: Vec<u32>,
    },
    /// `values`: the parameters and the result's formats, read once the statement is found
    /// ([`Values`]), as `exec_bind_message` reads them.
    Bind {
        portal: &'a str,
        statement: &'a str,
        values: Values<'a>,
    },
    Describe(Object<'a>),
    /// At most `max_rows` rows, all of them where it isn't positive.
    Execute {
        portal: &'a str,
        max_rows: i32,
    },
    Close(Object<'a>),
}

/// The text of a message's part (`pq_getmsgstring` and `pg_client_to_server`).
pub fn text(bytes: &[u8]) -> Result<&str, PgError> {
    binary::text(bytes).map_err(refused)
}

fn refused(error: Error) -> PgError {
    PgError::error(SqlState::new(error.sqlstate), error.message)
}

impl<'a> Message<'a> {
    /// The message of type `tag`: `P`, `B`, `D`, `E` or `C`.
    pub fn read(tag: u8, body: &'a [u8]) -> Result<Self, PgError> {
        let mut body = Values(Reader::new(body));
        Ok(match tag {
            b'P' => {
                let statement = body.string()?;
                let sql = body.string()?;
                let count = body.count()?;
                let mut types = Vec::new();
                for _ in 0..count {
                    types.push(body.0.u32().map_err(PgError::of_statement)?);
                }
                body.end()?;
                Self::Parse {
                    statement,
                    sql,
                    types,
                }
            }
            b'B' => Self::Bind {
                portal: body.string()?,
                statement: body.string()?,
                values: body,
            },
            b'E' => {
                let portal = body.string()?;
                let max_rows = body.0.i32().map_err(PgError::of_statement)?;
                body.end()?;
                Self::Execute { portal, max_rows }
            }
            b'D' | b'C' => {
                let kind = body.0.byte().map_err(PgError::of_statement)?;
                let name = body.string()?;
                body.end()?;
                let object = match kind {
                    b'S' => Object::Statement(name),
                    b'P' => Object::Portal(name),
                    _ => {
                        let word = if tag == b'D' { "DESCRIBE" } else { "CLOSE" };
                        return Err(PgError::error(
                            SqlState::PROTOCOL_VIOLATION,
                            format!("invalid {word} message subtype {kind}"),
                        ));
                    }
                };
                if tag == b'D' {
                    Self::Describe(object)
                } else {
                    Self::Close(object)
                }
            }
            _ => {
                return Err(PgError::error(
                    SqlState::PROTOCOL_VIOLATION,
                    format!("invalid frontend message type {tag}"),
                ));
            }
        })
    }
}

/// Already-buffered unread wire bytes immediately following a [`Paired`] unit's `Execute` frame,
/// paired with an out-parameter reporting how many additional buffered bytes were executed in one
/// step (AMAC point-`SELECT` batching or complete-buffered `TxnPlan` fusion).
pub(super) struct PipelineTail<'a> {
    pub(super) rest: &'a [u8],
    pub(super) extra_consumed: &'a Cell<usize>,
}

/// Canonical wire framing of `Describe` for the unnamed portal (`'D'`, len 6, `'P'`, `""\0`).
const DESCRIBE_UNNAMED_PORTAL: [u8; 7] = [b'D', 0, 0, 0, 6, b'P', 0];
/// Canonical wire framing of `Execute` for the unnamed portal with `max_rows = 0`.
const EXECUTE_UNNAMED_ALL: [u8; 10] = [b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0];
/// Canonical wire framing of `Sync` (`'S'`, len 4).
const SYNC_FRAME: [u8; 5] = [b'S', 0, 0, 0, 4];

/// A Bind of the unnamed portal followed at once, in the same input, by an Execute of all its rows,
/// with a Describe of that portal between them where the client sends one (libpq's
/// `PQsendQueryGuts` always does): the unit a prepared statement's run is
/// (`docs/design/postgres.md` §13).
pub struct Paired<'a> {
    pub statement: &'a str,
    pub values: Values<'a>,
    pub describe: bool,
    /// The message after the Execute is a Sync or another Bind of the unnamed portal: outside a
    /// transaction block, nothing can name this run's portal before it is gone.
    pub portal_ends: bool,
    /// Byte length of an immediately trailing canonical `Sync` frame (`5`), or `0` otherwise.
    pub(super) sync_len: usize,
    /// The input bytes the Describe and Execute take, after the Bind's.
    pub then: usize,
    /// Remaining already-buffered wire bytes attached by [`super::session::Session`], `None` for
    /// single-unit callers.
    pub(super) pipeline: Option<PipelineTail<'a>>,
}

impl<'a> Paired<'a> {
    #[cold]
    #[inline(never)]
    fn read_after_bind_slow(
        statement: &'a str,
        values: Values<'a>,
        rest: &'a [u8],
        frame: &impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> Option<Self> {
        let (mut tag, mut body, mut len) = frame(rest)?;
        let mut then = 0usize;
        let describe = tag == b'D';
        if describe {
            let Ok(Message::Describe(Object::Portal(""))) = Message::read(tag, body) else {
                return None;
            };
            then = len;
            (tag, body, len) = frame(rest.get(then..)?)?;
        }
        let Ok(Message::Execute {
            portal: "",
            max_rows: ..=0,
        }) = Message::read(tag, body)
        else {
            return None;
        };
        then = then.checked_add(len)?;
        let after_exec = rest.get(then..).unwrap_or_default();
        let (sync_len, portal_ends) = Self::classify_tail(after_exec, frame);
        Some(Self {
            statement,
            values,
            describe,
            portal_ends,
            sync_len,
            then,
            pipeline: None,
        })
    }

    #[inline(always)]
    fn classify_tail(
        after_exec: &'a [u8],
        frame: &impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> (usize, bool) {
        if matches!(after_exec, [b'S', 0, 0, 0, 4, ..]) {
            (SYNC_FRAME.len(), true)
        } else if after_exec.first() == Some(&b'B') {
            Self::classify_trailing_bind(after_exec, frame)
        } else {
            (0, false)
        }
    }

    #[inline]
    fn classify_trailing_bind(
        after_exec: &'a [u8],
        frame: &impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> (usize, bool) {
        let Some((b'B', body, _)) = frame(after_exec) else {
            return (0, false);
        };
        if body.first() != Some(&0) {
            return (0, false);
        }
        let Some(after_portal) = body.get(1..) else {
            return (0, false);
        };
        let Some(stmt_end) = after_portal.iter().position(|&b| b == 0) else {
            return (0, false);
        };
        let Some(stmt_bytes) = after_portal.get(..stmt_end) else {
            return (0, false);
        };
        let ends = stmt_bytes.is_empty() || std::str::from_utf8(stmt_bytes).is_ok();
        (0, ends)
    }

    /// Parses `Describe` (optional), `Execute` (unnamed portal, `max_rows <= 0`), and trailing
    /// `Sync` / unnamed `Bind` lookahead from `rest`, matching canonical PG v3 wire bytes inline
    /// without `memcmp` or `Message::read` calls on the hot path.
    #[inline(always)]
    fn read_after_bind(
        statement: &'a str,
        values: Values<'a>,
        rest: &'a [u8],
        frame: &impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> Option<Self> {
        let (describe, then) = match rest {
            [
                b'D',
                0,
                0,
                0,
                6,
                b'P',
                0,
                b'E',
                0,
                0,
                0,
                9,
                0,
                0,
                0,
                0,
                0,
                ..,
            ] => (
                true,
                DESCRIBE_UNNAMED_PORTAL
                    .len()
                    .saturating_add(EXECUTE_UNNAMED_ALL.len()),
            ),
            [b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0, ..] => (false, EXECUTE_UNNAMED_ALL.len()),
            _ => return Self::read_after_bind_slow(statement, values, rest, frame),
        };
        let after_exec = rest.get(then..).unwrap_or_default();
        let (sync_len, portal_ends) = Self::classify_tail(after_exec, frame);
        Some(Self {
            statement,
            values,
            describe,
            portal_ends,
            sync_len,
            then,
            pipeline: None,
        })
    }

    /// The unit `bind`, a Bind's body, begins in `rest`, the whole messages after it; `None` where
    /// they are anything else, or are malformed (each is then read alone, refused as it is).
    #[inline]
    pub fn read(
        bind: &'a [u8],
        rest: &'a [u8],
        frame: impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> Option<Self> {
        // Unnamed portal is a single NUL byte at index 0.
        if bind.first() != Some(&0) {
            return None;
        }
        let after_portal = bind.get(1..)?;
        let stmt_end = after_portal.iter().position(|&b| b == 0)?;
        let stmt_bytes = after_portal.get(..stmt_end)?;
        // `stmt_bytes` contains no NUL bytes (delimited above), so direct UTF-8 validation is
        // exact with `binary::text` while skipping its redundant NUL scan.
        let statement = if stmt_bytes.is_empty() {
            ""
        } else {
            std::str::from_utf8(stmt_bytes).ok()?
        };
        let values = Values::from_bytes(after_portal.get(stmt_end.checked_add(1)?..)?);
        Self::read_after_bind(statement, values, rest, &frame)
    }

    /// Fast variant of [`Self::read`] for homogeneous batches where `statement` is already known
    /// valid UTF-8: compares the statement bytes directly without re-scanning UTF-8.
    #[inline]
    pub(super) fn read_matching_statement(
        bind: &'a [u8],
        rest: &'a [u8],
        statement: &'a str,
        frame: impl Fn(&'a [u8]) -> Option<(u8, &'a [u8], usize)>,
    ) -> Option<Self> {
        if bind.first() != Some(&0) {
            return None;
        }
        let after_portal = bind.get(1..)?;
        let expected = statement.as_bytes();
        let after_stmt = after_portal.strip_prefix(expected)?;
        if after_stmt.first() != Some(&0) {
            return None;
        }
        let values = Values::from_bytes(after_stmt.get(1..)?);
        Self::read_after_bind(statement, values, rest, &frame)
    }

    /// Attaches the already-buffered bytes following this unit's `Execute` frame so
    /// [`super::session::Statements::bind_execute`] can fuse consecutive buffered operations
    /// without waiting for any future network round trip.
    pub(super) fn attach_pipeline(&mut self, rest: &'a [u8], extra_consumed: &'a Cell<usize>) {
        self.pipeline = Some(PipelineTail {
            rest,
            extra_consumed,
        });
    }
}

/// What of a message isn't read yet.
#[derive(Clone, Copy)]
pub struct Values<'a>(Reader<'a>);

impl<'a> Values<'a> {
    /// Creates a `Values` reader over raw Bind parameter and result-format bytes.
    #[must_use]
    pub fn from_bytes(bytes: &'a [u8]) -> Self {
        Self(Reader::new(bytes))
    }

    /// Consumes and returns the remaining unread bytes of this Bind message.
    #[must_use]
    pub fn into_bytes(mut self) -> &'a [u8] {
        self.0.rest()
    }

    fn string(&mut self) -> Result<&'a str, PgError> {
        text(self.0.cstr().map_err(PgError::of_statement)?)
    }

    pub fn count(&mut self) -> Result<usize, PgError> {
        Ok(usize::from(self.0.u16().map_err(PgError::of_statement)?))
    }

    /// A list of format codes behind its count, decoded directly into [`FormatSpec`] with zero
    /// heap allocation for homogeneous text/binary, single-code, and `<= 64`-column mixed lists.
    pub fn formats(&mut self) -> Result<FormatSpec, PgError> {
        let count_u16 = self.0.u16().map_err(PgError::of_statement)?;
        match count_u16 {
            0 => Ok(FormatSpec::AllText { given: 0 }),
            1 => {
                let code = self.0.u16().map_err(PgError::of_statement)?.cast_signed();
                Ok(match code {
                    0 => FormatSpec::AllText { given: 1 },
                    1 => FormatSpec::AllBinary { given: 1 },
                    other => FormatSpec::Single(other),
                })
            }
            _ => {
                let count = usize::from(count_u16);
                let needed = count.saturating_mul(2);
                if self.0.remaining() < needed {
                    return Err(PgError::of_statement(PgError::violation(
                        "insufficient data left in message",
                    )));
                }
                let mut all_text = true;
                let mut all_binary = true;
                let mut bits = 0u64;
                let mut overflow: Option<Vec<i16>> = None;
                for i in 0..count {
                    let code = self.0.u16().map_err(PgError::of_statement)?.cast_signed();
                    if let Some(vec) = overflow.as_mut() {
                        vec.push(code);
                        continue;
                    }
                    if matches!(code, 0 | 1) {
                        if let Some(bit) = u32::try_from(i)
                            .ok()
                            .filter(|shift| *shift < u64::BITS)
                            .and_then(|shift| 1u64.checked_shl(shift))
                        {
                            if code == 1 {
                                bits |= bit;
                            }
                            all_text &= code == 0;
                            all_binary &= code == 1;
                            continue;
                        }
                        if (all_text && code == 0) || (all_binary && code == 1) {
                            continue;
                        }
                    }
                    let mut vec = Vec::with_capacity(count);
                    if all_text {
                        vec.resize(i, 0);
                    } else if all_binary {
                        vec.resize(i, 1);
                    } else {
                        for j in 0..i {
                            let is_bin = u32::try_from(j)
                                .ok()
                                .and_then(|shift| bits.checked_shr(shift))
                                .is_some_and(|shifted| shifted & 1 != 0);
                            vec.push(i16::from(is_bin));
                        }
                    }
                    vec.push(code);
                    overflow = Some(vec);
                }
                if let Some(vec) = overflow {
                    Ok(FormatSpec::PerCol(vec.into_boxed_slice()))
                } else if all_text {
                    Ok(FormatSpec::AllText { given: count_u16 })
                } else if all_binary {
                    Ok(FormatSpec::AllBinary { given: count_u16 })
                } else {
                    Ok(FormatSpec::MixedBits {
                        given: u8::try_from(count_u16).unwrap_or(u8::MAX),
                        bits,
                    })
                }
            }
        }
    }

    /// A parameter's bytes behind their length, `None` for NULL's -1.
    pub fn value(&mut self) -> Result<Option<&'a [u8]>, PgError> {
        let length = self.0.i32().map_err(PgError::of_statement)?;
        if length == -1 {
            return Ok(None);
        }
        // A length past the message's end, as a negative one is, is the same refusal.
        let length = usize::try_from(length).unwrap_or(usize::MAX);
        Ok(Some(self.0.bytes(length).map_err(PgError::of_statement)?))
    }

    pub fn end(&self) -> Result<(), PgError> {
        self.0.end().map_err(PgError::of_statement)
    }
}

/// Format codes: none is text for each, one is for each, else one each.
///
/// Homogeneous text/binary lists of any length, single custom codes, and mixed text/binary lists
/// up to [`u64::BITS`] (64) columns carry zero heap allocation; wider mixed or multi-code custom
/// lists fall back to [`FormatSpec::PerCol`] with no artificial column cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormatSpec {
    /// Every slot uses text (`0`); `given` preserves the wire count for length validation.
    AllText { given: u16 },
    /// Every slot uses binary (`1`); `given` preserves the wire count for length validation.
    AllBinary { given: u16 },
    /// Mixed text (`0`) and binary (`1`) codes for up to `u64::BITS` columns (`bit i == 1` => binary).
    MixedBits { given: u8, bits: u64 },
    /// Single format code outside `{0, 1}` (`given == 1`).
    Single(i16),
    /// Per-slot codes when `given > u64::BITS` with mixed formats or any code outside `{0, 1}`.
    PerCol(Box<[i16]>),
}

impl Default for FormatSpec {
    fn default() -> Self {
        Self::AllText { given: 0 }
    }
}

impl FormatSpec {
    /// How many codes were given on the wire.
    #[must_use]
    pub fn given(&self) -> usize {
        match self {
            Self::AllText { given } | Self::AllBinary { given } => usize::from(*given),
            Self::MixedBits { given, .. } => usize::from(*given),
            Self::Single(_) => 1,
            Self::PerCol(codes) => codes.len(),
        }
    }

    /// The code of the parameter or column at `at`, from 0.
    #[must_use]
    pub fn of(&self, at: usize) -> i16 {
        match self {
            Self::AllText { .. } => 0,
            Self::AllBinary { .. } => 1,
            Self::Single(code) => *code,
            Self::MixedBits { given, bits } => {
                if at < usize::from(*given)
                    && u32::try_from(at)
                        .ok()
                        .and_then(|shift| bits.checked_shr(shift))
                        .is_some_and(|shifted| shifted & 1 != 0)
                {
                    1
                } else {
                    0
                }
            }
            Self::PerCol(codes) => codes.get(at).copied().unwrap_or(0),
        }
    }

    /// Whether every slot uses text (`0`).
    #[must_use]
    pub const fn is_all_text(&self) -> bool {
        matches!(self, Self::AllText { .. })
    }

    /// Whether every slot uses binary (`1`).
    #[must_use]
    pub const fn is_all_binary(&self) -> bool {
        matches!(self, Self::AllBinary { .. })
    }

    /// Whether every format code is valid (`0` or `1`) for `columns` columns.
    #[must_use]
    pub fn is_all_valid(&self, columns: usize) -> bool {
        match self {
            Self::AllText { .. } | Self::AllBinary { .. } | Self::MixedBits { .. } => true,
            Self::Single(_) => columns == 0,
            Self::PerCol(codes) => {
                (0..columns).all(|at| matches!(codes.get(at), Some(0 | 1) | None))
            }
        }
    }

    /// Heap bytes owned by this specification (0 for every inline variant).
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::AllText { .. }
            | Self::AllBinary { .. }
            | Self::MixedBits { .. }
            | Self::Single(_) => 0,
            Self::PerCol(codes) => std::mem::size_of_val(&**codes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FormatSpec, Values};

    fn encode_formats(codes: &[i16]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&u16::try_from(codes.len()).unwrap().to_be_bytes());
        for &code in codes {
            buf.extend_from_slice(&code.to_be_bytes());
        }
        buf
    }

    #[test]
    fn format_spec_parses_inline_without_heap_and_preserves_wire_counts() {
        let empty = Values::from_bytes(&encode_formats(&[])).formats().unwrap();
        assert_eq!(empty, FormatSpec::AllText { given: 0 });
        assert_eq!(empty.given(), 0);
        assert_eq!(empty.of(0), 0);
        assert_eq!(empty.heap_bytes(), 0);

        let one_text = Values::from_bytes(&encode_formats(&[0])).formats().unwrap();
        assert_eq!(one_text, FormatSpec::AllText { given: 1 });
        assert_eq!(one_text.of(7), 0);
        assert_eq!(one_text.heap_bytes(), 0);

        let one_bin = Values::from_bytes(&encode_formats(&[1])).formats().unwrap();
        assert_eq!(one_bin, FormatSpec::AllBinary { given: 1 });
        assert_eq!(one_bin.of(7), 1);
        assert_eq!(one_bin.heap_bytes(), 0);

        let three_text = Values::from_bytes(&encode_formats(&[0, 0, 0]))
            .formats()
            .unwrap();
        assert_eq!(three_text, FormatSpec::AllText { given: 3 });
        assert_eq!(three_text.given(), 3);
        assert_eq!(three_text.heap_bytes(), 0);

        let seventy_bin_raw = vec![1i16; 70];
        let seventy_bin = Values::from_bytes(&encode_formats(&seventy_bin_raw))
            .formats()
            .unwrap();
        assert_eq!(seventy_bin, FormatSpec::AllBinary { given: 70 });
        assert_eq!(seventy_bin.given(), 70);
        assert_eq!(seventy_bin.of(69), 1);
        assert_eq!(seventy_bin.heap_bytes(), 0);

        let mixed = Values::from_bytes(&encode_formats(&[0, 1, 0, 1]))
            .formats()
            .unwrap();
        assert!(matches!(mixed, FormatSpec::MixedBits { given: 4, .. }));
        assert_eq!(mixed.given(), 4);
        assert_eq!(
            (
                mixed.of(0),
                mixed.of(1),
                mixed.of(2),
                mixed.of(3),
                mixed.of(4)
            ),
            (0, 1, 0, 1, 0)
        );
        assert_eq!(mixed.heap_bytes(), 0);

        let single_bad = Values::from_bytes(&encode_formats(&[7])).formats().unwrap();
        assert_eq!(single_bad, FormatSpec::Single(7));
        assert_eq!(single_bad.given(), 1);
        assert_eq!(single_bad.of(0), 7);
        assert_eq!(single_bad.of(3), 7);
        assert!(!single_bad.is_all_valid(1));
        assert!(single_bad.is_all_valid(0));
        assert_eq!(single_bad.heap_bytes(), 0);

        let mut wide_mixed_raw = vec![0i16; 70];
        wide_mixed_raw[65] = 1;
        let wide_mixed = Values::from_bytes(&encode_formats(&wide_mixed_raw))
            .formats()
            .unwrap();
        assert!(matches!(wide_mixed, FormatSpec::PerCol(_)));
        assert_eq!(wide_mixed.given(), 70);
        assert_eq!(wide_mixed.of(64), 0);
        assert_eq!(wide_mixed.of(65), 1);
        assert_eq!(wide_mixed.of(66), 0);
        assert!(wide_mixed.is_all_valid(70));

        let multi_bad = Values::from_bytes(&encode_formats(&[0, 1, 9]))
            .formats()
            .unwrap();
        assert!(matches!(multi_bad, FormatSpec::PerCol(_)));
        assert_eq!(multi_bad.of(0), 0);
        assert_eq!(multi_bad.of(1), 1);
        assert_eq!(multi_bad.of(2), 9);
        assert!(!multi_bad.is_all_valid(3));

        // Hostile truncated format list declaring 65535 codes in a 4-byte payload must reject
        // 08P01 before any Vec::with_capacity allocation.
        let truncated_hostile = [0xffu8, 0xff, 0x00, 0x09];
        let err = Values::from_bytes(&truncated_hostile)
            .formats()
            .unwrap_err();
        assert_eq!(err.code.code(), "08P01");
    }
}
