//! COPY FROM STDIN in text, CSV, and binary formats (REL_19_0 src/backend/commands/copy.c,
//! copyfrom.c, and copyfromparse.c): statement option validation and pure streaming row decoding
//! over chunks of any size, with zero recursion and bounded buffering.

use std::num::NonZeroU32;

use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{Node, NodeId, Tree};

use crate::binary;
use crate::func::{self, Value};
use crate::utility::{table_name, undefined_relation, user_table};
use crate::{Column, Error, Session, sqlstate};

/// How much of a value or a line a CONTEXT shows (`MAX_COPY_DATA_DISPLAY`, copyfrom.c).
const SHOWN: usize = 100;

/// PostgreSQL binary COPY file signature (`BinarySignature`, copyfromparse.c).
pub const BINARY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Fixed binary header length: 11-byte signature + 4-byte flags + 4-byte extension length.
const BINARY_HEADER_LEN: usize = 19;

/// Maximum binary field byte length (`MaxAllocSize`, src/include/utils/memutils.h:40).
const MAX_BINARY_FIELD_LEN: usize = 0x3fff_ffff;

/// Critical flags mask in the binary COPY header: bits 16..=31 (`copyfromparse.c`).
const BINARY_CRITICAL_FLAGS_MASK: u32 = 0xffff_0000;

/// How COPY header lines are handled (`CopyHeaderChoice` / `header_line`, copy.h & copy.c).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HeaderMode {
    #[default]
    None,
    /// Skip the first `n` lines (`HEADER true` / `on` / `1` -> 1, `HEADER N` -> N).
    Skip(NonZeroU32),
    /// First line must match the copied column names in order (`HEADER match`).
    Match,
}

/// Validated COPY format and its legal options (`ProcessCopyOptions`, copy.c).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyFormat {
    Text {
        delimiter: u8,
        null: String,
        header: HeaderMode,
    },
    Csv {
        delimiter: u8,
        null: String,
        quote: u8,
        escape: u8,
        header: HeaderMode,
    },
    Binary,
}

impl CopyFormat {
    /// Wire format code sent in `CopyInResponse` (`0` for text/csv, `1` for binary).
    #[must_use]
    pub const fn wire_format(&self) -> u8 {
        match self {
            Self::Text { .. } | Self::Csv { .. } => 0,
            Self::Binary => 1,
        }
    }
}

/// A COPY of rows from the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyIn {
    pub relation: u32,
    pub relname: String,
    /// Every column of the table, in order.
    pub columns: Vec<Column>,
    /// The columns a line's or tuple's fields are of, in `columns`.
    pub fields: Vec<usize>,
    pub format: CopyFormat,
    pub freeze: bool,
}

/// What COPY FROM STDIN says: `None` for a statement that is no COPY.
pub fn copy_in(
    tree: &Tree,
    statement: NodeId,
    session: &Session<'_>,
) -> Result<Option<CopyIn>, Error> {
    let Node::RawStmt {
        stmt: Some(stmt), ..
    } = tree.get(statement)?
    else {
        return Ok(None);
    };
    let Node::CopyStmt {
        relation,
        query,
        attlist,
        is_from,
        is_program,
        filename,
        options,
        where_clause,
    } = tree.get(*stmt)?
    else {
        return Ok(None);
    };
    if !is_from || query.is_some() {
        return Err(Error::unsupported("COPY TO"));
    }
    if *is_program || filename.is_some() {
        return Err(Error::unsupported("COPY from a file or a program"));
    }
    if where_clause.is_some() {
        return Err(Error::unsupported("COPY FROM with a WHERE"));
    }
    let table = table_name(tree, *relation)?;
    let oid = user_table(session, None, table)?.ok_or_else(|| undefined_relation(table))?;
    let columns = session.relations.columns(oid);
    let fields = fields(tree, attlist, table, &columns)?;
    let (format, freeze) = process_options(tree, options)?;
    if matches!(format, CopyFormat::Binary) {
        // BeginCopyFrom resolves each copied column's typreceive before CopyInResponse.
        for &at in &fields {
            let column = columns
                .get(at)
                .ok_or_else(|| Error::internal("a column of the copied table is missing"))?;
            binary::receivable(column.type_oid)?;
        }
    }
    Ok(Some(CopyIn {
        relation: oid,
        relname: table.to_owned(),
        columns,
        fields,
        format,
        freeze,
    }))
}

/// `CopyGetAttnums` (copy.c): the columns a COPY names, or the table's.
fn fields(
    tree: &Tree,
    attlist: &[NodeId],
    table: &str,
    columns: &[Column],
) -> Result<Vec<usize>, Error> {
    if attlist.is_empty() {
        return Ok((0..columns.len()).collect());
    }
    let mut fields = Vec::with_capacity(attlist.len());
    for name in attlist {
        let Node::String(name) = tree.get(*name)? else {
            return Err(Error::unsupported("this column"));
        };
        let at = columns
            .iter()
            .position(|c| c.name == *name)
            .ok_or_else(|| {
                Error::new(
                    sqlstate::UNDEFINED_COLUMN,
                    format!("column \"{name}\" of relation \"{table}\" does not exist"),
                )
            })?;
        if fields.contains(&at) {
            return Err(Error::new(
                sqlstate::DUPLICATE_COLUMN,
                format!("column \"{name}\" specified more than once"),
            ));
        }
        fields.push(at);
    }
    Ok(fields)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RawFormat {
    Text,
    Csv,
    Binary,
}

/// `ProcessCopyOptions` (copy.c): validates option syntax, duplicates, and cross-option rules.
fn process_options(tree: &Tree, options: &[NodeId]) -> Result<(CopyFormat, bool), Error> {
    let mut format: Option<RawFormat> = None;
    let mut freeze: Option<bool> = None;
    let mut delimiter: Option<(String, i32)> = None;
    let mut null: Option<(String, i32)> = None;
    let mut header: Option<(HeaderMode, i32)> = None;
    let mut quote: Option<(String, i32)> = None;
    let mut escape: Option<(String, i32)> = None;
    let mut default: Option<i32> = None;
    let mut force_null: Option<i32> = None;
    let mut force_not_null: Option<i32> = None;
    let mut force_quote: Option<i32> = None;

    for option in options {
        let Node::DefElem {
            defnamespace: None,
            defname,
            arg,
            defaction: 0,
            location,
        } = tree.get(*option)?
        else {
            return Err(Error::unsupported("this COPY option"));
        };
        let twice = || {
            Error::new(
                sqlstate::SYNTAX_ERROR,
                "conflicting or redundant options".to_owned(),
            )
            .at(*location)
        };
        match defname.as_str() {
            "format" => {
                if format.is_some() {
                    return Err(twice());
                }
                let name = string_param(tree, *arg, "format", *location)?;
                format = Some(match name {
                    "text" => RawFormat::Text,
                    "csv" => RawFormat::Csv,
                    "binary" => RawFormat::Binary,
                    "json" => return Err(Error::unsupported("COPY in json format")),
                    other => {
                        return Err(Error::new(
                            sqlstate::INVALID_PARAMETER_VALUE,
                            format!("COPY format \"{other}\" not recognized"),
                        )
                        .at(*location));
                    }
                });
            }
            "freeze" => {
                if freeze.is_some() {
                    return Err(twice());
                }
                freeze = Some(boolean(tree, *arg, "freeze")?);
            }
            "delimiter" => {
                if delimiter.is_some() {
                    return Err(twice());
                }
                let s = string_param(tree, *arg, "delimiter", *location)?;
                delimiter = Some((s.to_owned(), *location));
            }
            "null" => {
                if null.is_some() {
                    return Err(twice());
                }
                let s = string_param(tree, *arg, "null", *location)?;
                null = Some((s.to_owned(), *location));
            }
            "header" => {
                if header.is_some() {
                    return Err(twice());
                }
                header = Some((header_option(tree, *arg, *location)?, *location));
            }
            "quote" => {
                if quote.is_some() {
                    return Err(twice());
                }
                let s = string_param(tree, *arg, "quote", *location)?;
                quote = Some((s.to_owned(), *location));
            }
            "escape" => {
                if escape.is_some() {
                    return Err(twice());
                }
                let s = string_param(tree, *arg, "escape", *location)?;
                escape = Some((s.to_owned(), *location));
            }
            "force_null" => {
                if force_null.is_some() {
                    return Err(twice());
                }
                force_null = Some(*location);
            }
            "force_not_null" => {
                if force_not_null.is_some() {
                    return Err(twice());
                }
                force_not_null = Some(*location);
            }
            "force_quote" => {
                if force_quote.is_some() {
                    return Err(twice());
                }
                force_quote = Some(*location);
            }
            "default" => {
                if default.is_some() {
                    return Err(twice());
                }
                if arg.is_none() {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        "default requires a parameter".to_owned(),
                    )
                    .at(*location));
                }
                default = Some(*location);
            }
            "convert_selectively" | "encoding" | "on_error" | "log_verbosity" | "reject_limit" => {
                return Err(Error::unsupported(&format!("COPY's {defname}")));
            }
            other => {
                return Err(Error::new(
                    sqlstate::SYNTAX_ERROR,
                    format!("option \"{other}\" not recognized"),
                )
                .at(*location));
            }
        }
    }

    let raw_format = format.unwrap_or(RawFormat::Text);
    let is_csv = raw_format == RawFormat::Csv;
    let is_binary = raw_format == RawFormat::Binary;

    if is_binary {
        if let Some((_, loc)) = delimiter {
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "cannot specify DELIMITER in BINARY mode".to_owned(),
            )
            .at(loc));
        }
        if let Some((_, loc)) = null {
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "cannot specify NULL in BINARY mode".to_owned(),
            )
            .at(loc));
        }
        if let Some(loc) = default {
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "cannot specify DEFAULT in BINARY mode".to_owned(),
            )
            .at(loc));
        }
        if let Some((mode, loc)) = header
            && mode != HeaderMode::None
        {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "cannot specify HEADER in BINARY mode".to_owned(),
            )
            .at(loc));
        }
    }

    if !is_csv {
        if let Some((_, loc)) = quote {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY quote available only in CSV mode".to_owned(),
            )
            .at(loc));
        }
        if let Some((_, loc)) = escape {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY escape available only in CSV mode".to_owned(),
            )
            .at(loc));
        }
        if let Some(loc) = force_quote {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY force quote available only in CSV mode".to_owned(),
            )
            .at(loc));
        }
        if let Some(loc) = force_not_null {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY force not null available only in CSV mode".to_owned(),
            )
            .at(loc));
        }
        if let Some(loc) = force_null {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY force null available only in CSV mode".to_owned(),
            )
            .at(loc));
        }
    } else {
        if let Some(loc) = force_quote {
            return Err(Error::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                "COPY force quote only available using COPY TO".to_owned(),
            )
            .at(loc));
        }
        if let Some(loc) = force_not_null {
            return Err(Error::unsupported("COPY's force_not_null").at(loc));
        }
        if let Some(loc) = force_null {
            return Err(Error::unsupported("COPY's force_null").at(loc));
        }
    }

    let freeze = freeze.unwrap_or(false);
    if is_binary {
        return Ok((CopyFormat::Binary, freeze));
    }
    if let Some(loc) = default {
        return Err(Error::unsupported("COPY's default").at(loc));
    }

    let delim_byte = match delimiter {
        Some((s, loc)) => {
            let byte = validate_single_ascii_byte(&s, "delimiter", loc)?;
            if byte == b'\r' || byte == b'\n' {
                return Err(Error::new(
                    sqlstate::INVALID_PARAMETER_VALUE,
                    "COPY delimiter cannot be newline or carriage return".to_owned(),
                )
                .at(loc));
            }
            if !is_csv && matches!(byte, b'\\' | b'.' | b'a'..=b'z' | b'0'..=b'9') {
                return Err(Error::new(
                    sqlstate::INVALID_PARAMETER_VALUE,
                    format!("COPY delimiter cannot be \"{s}\""),
                )
                .at(loc));
            }
            byte
        }
        None => {
            if is_csv {
                b','
            } else {
                b'\t'
            }
        }
    };

    let (null_str, null_loc) = match null {
        Some((s, loc)) => (s, loc),
        None => (
            if is_csv {
                String::new()
            } else {
                "\\N".to_owned()
            },
            -1,
        ),
    };
    if null_str.bytes().any(|b| b == b'\r' || b == b'\n') {
        return Err(Error::new(
            sqlstate::INVALID_PARAMETER_VALUE,
            "COPY null representation cannot use newline or carriage return".to_owned(),
        )
        .at(null_loc));
    }
    if null_str.as_bytes().contains(&delim_byte) {
        return Err(Error::new(
            sqlstate::INVALID_PARAMETER_VALUE,
            "COPY delimiter must not appear in the NULL specification".to_owned(),
        )
        .at(null_loc));
    }

    let header_mode = header.map_or(HeaderMode::None, |(mode, _)| mode);

    if !is_csv {
        return Ok((
            CopyFormat::Text {
                delimiter: delim_byte,
                null: null_str,
                header: header_mode,
            },
            freeze,
        ));
    }

    let quote_byte = match quote {
        Some((s, loc)) => validate_single_ascii_byte(&s, "quote", loc)?,
        None => b'"',
    };
    if delim_byte == quote_byte {
        return Err(Error::new(
            sqlstate::INVALID_PARAMETER_VALUE,
            "COPY delimiter and quote must be different".to_owned(),
        ));
    }
    if null_str.as_bytes().contains(&quote_byte) {
        return Err(Error::new(
            sqlstate::INVALID_PARAMETER_VALUE,
            "CSV quote character must not appear in the NULL specification".to_owned(),
        )
        .at(null_loc));
    }
    let escape_byte = match escape {
        Some((s, loc)) => validate_single_ascii_byte(&s, "escape", loc)?,
        None => quote_byte,
    };

    Ok((
        CopyFormat::Csv {
            delimiter: delim_byte,
            null: null_str,
            quote: quote_byte,
            escape: escape_byte,
            header: header_mode,
        },
        freeze,
    ))
}

fn string_param<'a>(
    tree: &'a Tree,
    arg: Option<NodeId>,
    name: &str,
    location: i32,
) -> Result<&'a str, Error> {
    let Some(id) = arg else {
        return Err(Error::new(
            sqlstate::SYNTAX_ERROR,
            format!("{name} requires a parameter"),
        )
        .at(location));
    };
    match tree.get(id)? {
        Node::String(s) => Ok(s.as_str()),
        _ => Err(Error::new(
            sqlstate::SYNTAX_ERROR,
            format!("{name} requires a parameter"),
        )
        .at(location)),
    }
}

fn validate_single_ascii_byte(value: &str, kind: &str, location: i32) -> Result<u8, Error> {
    let [byte] = *value.as_bytes() else {
        return Err(Error::new(
            sqlstate::FEATURE_NOT_SUPPORTED,
            format!("COPY {kind} must be a single one-byte character"),
        )
        .at(location));
    };
    if !byte.is_ascii() {
        return Err(Error::new(
            sqlstate::FEATURE_NOT_SUPPORTED,
            format!("COPY {kind} must be a single one-byte character"),
        )
        .at(location));
    }
    Ok(byte)
}

/// `defGetBoolean` (src/backend/commands/define.c): true where there is none.
fn boolean(tree: &Tree, arg: Option<NodeId>, name: &str) -> Result<bool, Error> {
    let not_boolean = || {
        Error::new(
            sqlstate::SYNTAX_ERROR,
            format!("{name} requires a Boolean value"),
        )
    };
    let Some(arg) = arg else {
        return Ok(true);
    };
    match tree.get(arg)? {
        Node::Integer(0) => Ok(false),
        Node::Integer(1) => Ok(true),
        Node::String(word) => match word.to_ascii_lowercase().as_str() {
            "true" | "on" => Ok(true),
            "false" | "off" => Ok(false),
            _ => Err(not_boolean()),
        },
        _ => Err(not_boolean()),
    }
}

/// `pg_strtoint32_safe` (src/backend/utils/adt/numutils.c): ASCII spaces around optional sign,
/// radix prefix (`0x`/`0o`/`0b`), and digit underscores, within `i32` range.
fn parse_pg_i32(s: &str) -> Option<i32> {
    let trimmed = s.trim_matches(|c| matches!(c, ' ' | '\t'..='\r'));
    let (negative, unsigned) = match trimmed.as_bytes() {
        [b'-', ..] => (true, trimmed.get(1..)?),
        [b'+', ..] => (false, trimmed.get(1..)?),
        _ => (false, trimmed),
    };
    let (radix, digits) = match unsigned.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, unsigned.get(2..)?),
        [b'0', b'o' | b'O', ..] => (8, unsigned.get(2..)?),
        [b'0', b'b' | b'B', ..] => (2, unsigned.get(2..)?),
        _ => (10, unsigned),
    };
    let bare = digits.replace('_', "");
    if bare.is_empty()
        || digits.ends_with('_')
        || digits.contains("__")
        || (radix == 10 && digits.starts_with('_'))
        || !bare.chars().all(|c| c.is_digit(radix))
    {
        return None;
    }
    let magnitude = i64::from_str_radix(&bare, radix).ok()?;
    let signed = if negative {
        magnitude.checked_neg()?
    } else {
        magnitude
    };
    i32::try_from(signed).ok()
}

fn header_from_int(n: i32, location: i32) -> Result<HeaderMode, Error> {
    if n < 0 {
        return Err(Error::new(
            sqlstate::INVALID_PARAMETER_VALUE,
            "a negative integer value cannot be specified for HEADER".to_owned(),
        )
        .at(location));
    }
    let count = u32::try_from(n).unwrap_or(0);
    Ok(NonZeroU32::new(count).map_or(HeaderMode::None, HeaderMode::Skip))
}

/// `defGetCopyHeaderOption` (copy.c:405-465): boolean, non-negative integer, or `"match"`.
fn header_option(tree: &Tree, arg: Option<NodeId>, location: i32) -> Result<HeaderMode, Error> {
    let invalid = || {
        Error::new(
            sqlstate::SYNTAX_ERROR,
            "header requires a Boolean value, an integer value greater than or equal to zero, or the string \"match\"".to_owned(),
        )
        .at(location)
    };
    let Some(arg) = arg else {
        return Ok(HeaderMode::Skip(NonZeroU32::MIN));
    };
    match tree.get(arg)? {
        Node::Integer(n) => header_from_int(*n, location),
        Node::String(word) => match word.to_ascii_lowercase().as_str() {
            "true" | "on" => Ok(HeaderMode::Skip(NonZeroU32::MIN)),
            "false" | "off" => Ok(HeaderMode::None),
            "match" => Ok(HeaderMode::Match),
            _ => match parse_pg_i32(word) {
                Some(n) => header_from_int(n, location),
                None => Err(invalid()),
            },
        },
        _ => Err(invalid()),
    }
}

/// How a text-format line ends (`EolType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Eol {
    Unknown,
    Nl,
    Cr,
    CrNl,
}

/// A COPY's refusal of its data: what is wrong, and what its CONTEXT says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub error: Error,
    pub context: String,
}

/// What a line read gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read {
    /// A line, without its end.
    Line(Vec<u8>),
    /// Nothing until there is more data.
    More,
    /// There are no more lines.
    End,
}

/// What a streaming COPY reader step produced.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// One decoded row in table `columns` order, its 1-based line/tuple number, and input bytes consumed.
    Row {
        number: u64,
        values: Vec<Option<Value>>,
        bytes: usize,
    },
    /// More `CopyData` bytes (or `eof = true` on `CopyDone`) are needed.
    More,
    /// End of the COPY stream.
    End,
}

/// Text-format line framing (`CopyReadLineText` with `csv_mode = false`).
pub struct Lines {
    held: Vec<u8>,
    at: usize,
    scan: usize,
    eol: Eol,
    ended: bool,
    /// The line read last, from 1 (`cur_lineno`).
    number: u64,
}

impl Default for Lines {
    fn default() -> Self {
        Self {
            held: Vec::new(),
            at: 0,
            scan: 0,
            eol: Eol::Unknown,
            ended: false,
            number: 0,
        }
    }
}

impl Lines {
    pub fn push(&mut self, data: &[u8]) {
        if self.ended {
            return;
        }
        if self.at > 0 {
            self.held.drain(..self.at);
            self.scan = self.scan.saturating_sub(self.at);
            self.at = 0;
        }
        self.held.extend_from_slice(data);
    }

    /// Unconsumed bytes currently held.
    #[must_use]
    pub fn held(&self) -> usize {
        self.held.len().saturating_sub(self.at)
    }

    /// Releases buffer storage once all pushed bytes have been consumed.
    pub fn compact_if_empty(&mut self) {
        if self.at >= self.held.len() {
            self.held = Vec::new();
            self.at = 0;
            self.scan = 0;
        }
    }

    /// The line being read, from 1.
    #[must_use]
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The next line: whole, or the rest of the data when `eof`. After `\.` or the end there are none.
    pub fn next_line(&mut self, eof: bool) -> Result<Read, Error> {
        if self.ended {
            return Ok(Read::End);
        }
        let found = self.find(eof);
        match found {
            Ok(Found::Line { end, next }) => {
                self.number = self.number.saturating_add(1);
                let line = cut_line(&mut self.held, self.at, end, next);
                self.at = next;
                self.scan = next;
                if self.at >= self.held.len() {
                    self.held.clear();
                    self.at = 0;
                    self.scan = 0;
                }
                Ok(Read::Line(line))
            }
            Ok(Found::More) => Ok(Read::More),
            Ok(Found::End) => {
                self.ended = true;
                self.number = self.number.saturating_add(1);
                self.held.clear();
                self.at = 0;
                self.scan = 0;
                Ok(Read::End)
            }
            Err(message) => {
                self.number = self.number.saturating_add(1);
                Err(Error::new(sqlstate::BAD_COPY_FILE_FORMAT, message))
            }
        }
    }

    /// Where the line from `at` ends, and where the next begins, resuming incrementally at `scan`.
    fn find(&mut self, eof: bool) -> Result<Found, String> {
        let start = self.at;
        let mut i = self.scan.max(start);
        loop {
            let Some(&c) = self.held.get(i) else {
                self.scan = i;
                return Ok(if !eof {
                    Found::More
                } else if i == start {
                    Found::End
                } else {
                    Found::Line { end: i, next: i }
                });
            };
            match c {
                b'\r' => {
                    let next = self.held.get(i.saturating_add(1)).copied();
                    if matches!(self.eol, Eol::Unknown | Eol::CrNl) && next.is_none() && !eof {
                        self.scan = i;
                        return Ok(Found::More);
                    }
                    return match (self.eol, next) {
                        (Eol::Unknown | Eol::CrNl, Some(b'\n')) => {
                            self.eol = Eol::CrNl;
                            Ok(Found::Line {
                                end: i,
                                next: i.saturating_add(2),
                            })
                        }
                        (Eol::CrNl | Eol::Nl, _) => {
                            Err("literal carriage return found in data".to_owned())
                        }
                        (Eol::Unknown | Eol::Cr, _) => {
                            self.eol = Eol::Cr;
                            Ok(Found::Line {
                                end: i,
                                next: i.saturating_add(1),
                            })
                        }
                    };
                }
                b'\n' => {
                    if matches!(self.eol, Eol::Cr | Eol::CrNl) {
                        return Err("literal newline found in data".to_owned());
                    }
                    self.eol = Eol::Nl;
                    return Ok(Found::Line {
                        end: i,
                        next: i.saturating_add(1),
                    });
                }
                b'\\' => {
                    let Some(&escaped) = self.held.get(i.saturating_add(1)) else {
                        if eof {
                            let end = i.saturating_add(1);
                            return Ok(Found::Line { end, next: end });
                        }
                        self.scan = i;
                        return Ok(Found::More);
                    };
                    if escaped != b'.' {
                        i = i.saturating_add(2);
                        continue;
                    }
                    self.scan = i;
                    return self.end_marker(start, i.saturating_add(2), eof);
                }
                _ => i = i.saturating_add(1),
            }
        }
    }

    /// `\.` (copyfromparse.c): the end of the data, where it stands alone on a line, `after` it.
    fn end_marker(&self, start: usize, after: usize, eof: bool) -> Result<Found, String> {
        let byte = |i: usize| self.held.get(i).copied();
        let mut i = after;
        let mismatch =
            || Err("end-of-copy marker does not match previous newline style".to_owned());
        let not_alone = || Err("end-of-copy marker is not alone on its line".to_owned());
        let next = |i: &mut usize| match byte(*i) {
            Some(c) => {
                *i = i.saturating_add(1);
                Some(c)
            }
            None if eof => {
                *i = i.saturating_add(1);
                Some(0)
            }
            None => None,
        };
        if self.eol == Eol::CrNl {
            match next(&mut i) {
                None => return Ok(Found::More),
                Some(b'\n') => return mismatch(),
                Some(b'\r') => {}
                Some(_) => return not_alone(),
            }
        }
        match next(&mut i) {
            None => return Ok(Found::More),
            Some(c @ (b'\r' | b'\n')) => {
                if matches!(
                    (self.eol, c),
                    (Eol::Nl, b'\r') | (Eol::CrNl, b'\r') | (Eol::Cr, b'\n')
                ) {
                    return mismatch();
                }
            }
            Some(_) => return not_alone(),
        }
        if after.saturating_sub(2) > start {
            return not_alone();
        }
        Ok(Found::End)
    }
}

/// Explicit quote/escape scanner state for streaming CSV record framing (`CopyReadLineText`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CsvScanState {
    OutsideQuote,
    InsideQuote,
    /// Immediately after `escape` (when `escape != quote`) inside a quoted segment.
    InsideQuoteEscaped,
}

/// Pure single-byte CSV quote/escape transition (`CopyReadLineText`, REL_19_0 copyfromparse.c:1643-1648).
const fn next_csv_scan_state(state: CsvScanState, c: u8, quote: u8, escape: u8) -> CsvScanState {
    match state {
        CsvScanState::OutsideQuote => {
            if c == quote {
                CsvScanState::InsideQuote
            } else {
                CsvScanState::OutsideQuote
            }
        }
        CsvScanState::InsideQuote => {
            if escape != quote && c == escape {
                CsvScanState::InsideQuoteEscaped
            } else if c == quote {
                CsvScanState::OutsideQuote
            } else {
                CsvScanState::InsideQuote
            }
        }
        CsvScanState::InsideQuoteEscaped => CsvScanState::InsideQuote,
    }
}

/// What a CSV line read produced (`CopyReadLine` with `is_csv = true`).
enum CsvRead {
    /// A line ended by EOL, or reached EOF outside quotes.
    Line(Vec<u8>),
    /// Reached EOF while still inside a quoted field: skipped by `HEADER true`/`HEADER N`,
    /// rejected with `22P04` by `HEADER MATCH` and data rows.
    UnterminatedAtEof(Vec<u8>),
    More,
    End,
}

/// CSV-format streaming line framing (`CopyReadLineText` with `csv_mode = true`, REL_19_0
/// copyfromparse.c:1661-1728).
struct CsvLines {
    held: Vec<u8>,
    at: usize,
    scan: usize,
    quote: u8,
    escape: u8,
    eol: Eol,
    scan_state: CsvScanState,
    embedded_lines: u64,
    ended: bool,
    number: u64,
}

impl CsvLines {
    fn new(quote: u8, escape: u8) -> Self {
        Self {
            held: Vec::new(),
            at: 0,
            scan: 0,
            quote,
            escape,
            eol: Eol::Unknown,
            scan_state: CsvScanState::OutsideQuote,
            embedded_lines: 0,
            ended: false,
            number: 0,
        }
    }

    fn push(&mut self, data: &[u8]) {
        if self.ended {
            return;
        }
        if self.at > 0 {
            self.held.drain(..self.at);
            self.scan = self.scan.saturating_sub(self.at);
            self.at = 0;
        }
        self.held.extend_from_slice(data);
    }

    fn held(&self) -> usize {
        self.held.len().saturating_sub(self.at)
    }

    fn compact_if_empty(&mut self) {
        if self.at >= self.held.len() {
            self.held = Vec::new();
            self.at = 0;
            self.scan = 0;
        }
    }

    fn number(&self) -> u64 {
        self.number.saturating_add(self.embedded_lines)
    }

    /// Embedded EOL byte counted toward physical `cur_lineno` inside quoted CSV fields
    /// (`copyfromparse.c:1661-1668`: `eol_type == EOL_NL ? '\n' : '\r'`).
    const fn embedded_eol(&self) -> u8 {
        if matches!(self.eol, Eol::Nl) {
            b'\n'
        } else {
            b'\r'
        }
    }

    fn finish_line_number(&mut self) {
        self.number = self
            .number
            .saturating_add(1)
            .saturating_add(self.embedded_lines);
        self.embedded_lines = 0;
    }

    fn reset_line_state(&mut self, next: usize) {
        self.at = next;
        self.scan = next;
        self.scan_state = CsvScanState::OutsideQuote;
        self.embedded_lines = 0;
        if self.at >= self.held.len() {
            self.held.clear();
            self.at = 0;
            self.scan = 0;
        }
    }

    fn next_line(&mut self, eof: bool) -> Result<CsvRead, Error> {
        if self.ended {
            return Ok(CsvRead::End);
        }
        let start = self.at;
        let mut i = self.scan.max(start);
        loop {
            let Some(&c) = self.held.get(i) else {
                self.scan = i;
                if !eof {
                    return Ok(CsvRead::More);
                }
                if self.scan_state != CsvScanState::OutsideQuote {
                    self.ended = true;
                    self.finish_line_number();
                    let line = cut_line(&mut self.held, start, i, i);
                    self.reset_line_state(i);
                    return Ok(CsvRead::UnterminatedAtEof(line));
                }
                if i == start {
                    self.ended = true;
                    self.finish_line_number();
                    return Ok(CsvRead::End);
                }
                self.finish_line_number();
                let line = cut_line(&mut self.held, start, i, i);
                self.reset_line_state(i);
                return Ok(CsvRead::Line(line));
            };
            // PG19 CopyReadLineText (copyfromparse.c:1643-1731): advance quote/escape state before
            // EOL matching so QUOTE E'\r'/E'\n' toggle quoting; defer committing `scan_state` if a
            // closing `\r` needs 1-byte CRLF lookahead so chunk boundaries stay re-entrant.
            let next_state = next_csv_scan_state(self.scan_state, c, self.quote, self.escape);
            if next_state != CsvScanState::OutsideQuote {
                if c == self.embedded_eol() {
                    self.embedded_lines = self.embedded_lines.saturating_add(1);
                }
                self.scan_state = next_state;
                i = i.saturating_add(1);
                continue;
            }
            match c {
                b'\n' => {
                    if matches!(self.eol, Eol::Cr | Eol::CrNl) {
                        self.finish_line_number();
                        return Err(bad_format("unquoted newline found in data".to_owned()));
                    }
                    self.eol = Eol::Nl;
                    self.finish_line_number();
                    let next = i.saturating_add(1);
                    let line = cut_line(&mut self.held, start, i, next);
                    self.reset_line_state(next);
                    return Ok(CsvRead::Line(line));
                }
                b'\r' => {
                    let next = self.held.get(i.saturating_add(1)).copied();
                    if matches!(self.eol, Eol::Unknown | Eol::CrNl) && next.is_none() && !eof {
                        self.scan = i;
                        return Ok(CsvRead::More);
                    }
                    match (self.eol, next) {
                        (Eol::Unknown | Eol::CrNl, Some(b'\n')) => {
                            self.eol = Eol::CrNl;
                            self.finish_line_number();
                            let next = i.saturating_add(2);
                            let line = cut_line(&mut self.held, start, i, next);
                            self.reset_line_state(next);
                            return Ok(CsvRead::Line(line));
                        }
                        (Eol::CrNl | Eol::Nl, _) => {
                            self.finish_line_number();
                            return Err(bad_format(
                                "unquoted carriage return found in data".to_owned(),
                            ));
                        }
                        (Eol::Unknown | Eol::Cr, _) => {
                            self.eol = Eol::Cr;
                            self.finish_line_number();
                            let next = i.saturating_add(1);
                            let line = cut_line(&mut self.held, start, i, next);
                            self.reset_line_state(next);
                            return Ok(CsvRead::Line(line));
                        }
                    }
                }
                _ => {
                    self.scan_state = CsvScanState::OutsideQuote;
                    i = i.saturating_add(1);
                }
            }
        }
    }
}

/// The line `start..end` of `held`, whose next line begins at `next`. A line that ends what is
/// held takes the buffer itself, moved and never copied, so a wide row is not held twice while it
/// is parsed; a line with more held after it is copied out, so the rest stays where it is.
fn cut_line(held: &mut Vec<u8>, start: usize, end: usize, next: usize) -> Vec<u8> {
    if next < held.len() {
        return held.get(start..end).unwrap_or_default().to_vec();
    }
    let mut line = std::mem::take(held);
    line.truncate(end);
    line.drain(..start.min(line.len()));
    line
}

enum Found {
    Line { end: usize, next: usize },
    More,
    End,
}

/// Explicit state machine for streaming PostgreSQL binary COPY (`copyfromparse.c`).
enum BinaryState {
    Header,
    Extension {
        remaining: u64,
    },
    TupleCount,
    FieldLen {
        col_pos: usize,
        values: Vec<Option<Value>>,
        tuple_bytes: usize,
    },
    FieldData {
        col_pos: usize,
        len: usize,
        values: Vec<Option<Value>>,
        tuple_bytes: usize,
    },
    Trailer,
    Done,
}

struct BinaryReader {
    held: Vec<u8>,
    at: usize,
    state: BinaryState,
    number: u64,
}

impl Default for BinaryReader {
    fn default() -> Self {
        Self {
            held: Vec::new(),
            at: 0,
            state: BinaryState::Header,
            number: 0,
        }
    }
}

impl BinaryReader {
    fn push(&mut self, data: &[u8]) {
        if matches!(self.state, BinaryState::Done) {
            return;
        }
        if self.at > 0 {
            self.held.drain(..self.at);
            self.at = 0;
        }
        // Discard skipped header extension bytes directly without buffering them.
        if let BinaryState::Extension { remaining } = &mut self.state
            && self.held.is_empty()
            && *remaining > 0
        {
            let skip = usize::try_from(*remaining).map_or(data.len(), |r| r.min(data.len()));
            *remaining = remaining.saturating_sub(u64::try_from(skip).unwrap_or(0));
            if *remaining == 0 {
                self.state = BinaryState::TupleCount;
            }
            if let Some(rest) = data.get(skip..) {
                self.held.extend_from_slice(rest);
            }
            return;
        }
        self.held.extend_from_slice(data);
    }

    fn held(&self) -> usize {
        self.held.len().saturating_sub(self.at)
    }

    fn compact_if_empty(&mut self) {
        if self.at >= self.held.len() {
            self.held = Vec::new();
            self.at = 0;
        }
    }

    fn available(&self) -> usize {
        self.held.len().saturating_sub(self.at)
    }

    fn consume(&mut self, n: usize) {
        self.at = self.at.saturating_add(n);
        if self.at >= self.held.len() {
            self.held.clear();
            self.at = 0;
        }
    }

    fn next_row(&mut self, spec: &CopyIn, eof: bool) -> Result<Event, Refused> {
        loop {
            let state = std::mem::replace(&mut self.state, BinaryState::Done);
            match state {
                BinaryState::Done => {
                    self.state = BinaryState::Done;
                    return Ok(Event::End);
                }
                BinaryState::Header => {
                    let avail = self.available();
                    // Reject a wrong signature as soon as enough bytes exist or on EOF.
                    let check_len = avail.min(BINARY_SIGNATURE.len());
                    if self.held.get(self.at..self.at.saturating_add(check_len))
                        != BINARY_SIGNATURE.get(..check_len)
                    {
                        return Err(Refused {
                            error: bad_format("COPY file signature not recognized".to_owned()),
                            context: spec.at_line(1),
                        });
                    }
                    if avail < BINARY_HEADER_LEN {
                        if eof {
                            let msg = if avail < BINARY_SIGNATURE.len() {
                                "COPY file signature not recognized"
                            } else {
                                "unexpected EOF in COPY data"
                            };
                            return Err(Refused {
                                error: bad_format(msg.to_owned()),
                                context: spec.at_line(1),
                            });
                        }
                        self.state = BinaryState::Header;
                        return Ok(Event::More);
                    }
                    let header_end =
                        self.at
                            .checked_add(BINARY_HEADER_LEN)
                            .ok_or_else(|| Refused {
                                error: Error::internal("binary COPY header offset overflow"),
                                context: spec.at_line(1),
                            })?;
                    let header = self.held.get(self.at..header_end).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY header slice missing"),
                        context: spec.at_line(1),
                    })?;
                    let flags_bytes: [u8; 4] = header
                        .get(11..15)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| Refused {
                        error: Error::internal("binary COPY flags missing"),
                        context: spec.at_line(1),
                    })?;
                    let flags = u32::from_be_bytes(flags_bytes);
                    if flags & BINARY_CRITICAL_FLAGS_MASK != 0 {
                        return Err(Refused {
                            error: bad_format(
                                "unrecognized critical flags in COPY file header".to_owned(),
                            ),
                            context: spec.at_line(1),
                        });
                    }
                    let ext_bytes: [u8; 4] = header
                        .get(15..19)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| Refused {
                            error: Error::internal("binary COPY extension length missing"),
                            context: spec.at_line(1),
                        })?;
                    let ext_len = u32::from_be_bytes(ext_bytes);
                    self.consume(BINARY_HEADER_LEN);
                    self.state = if ext_len > 0 {
                        BinaryState::Extension {
                            remaining: u64::from(ext_len),
                        }
                    } else {
                        BinaryState::TupleCount
                    };
                }
                BinaryState::Extension { mut remaining } => {
                    let avail = self.available();
                    if avail > 0 {
                        let skip = usize::try_from(remaining).map_or(avail, |r| r.min(avail));
                        self.consume(skip);
                        remaining = remaining.saturating_sub(u64::try_from(skip).unwrap_or(0));
                    }
                    if remaining == 0 {
                        self.state = BinaryState::TupleCount;
                    } else if eof {
                        return Err(Refused {
                            error: bad_format("unexpected EOF in COPY data".to_owned()),
                            context: spec.at_line(1),
                        });
                    } else {
                        self.state = BinaryState::Extension { remaining };
                        return Ok(Event::More);
                    }
                }
                BinaryState::TupleCount => {
                    let avail = self.available();
                    if avail < 2 {
                        if eof {
                            // PG19 CopyFromBinaryOneRow / CopyGetInt16 treats any short read
                            // (< 2 bytes) at a tuple-count boundary as clean EOF.
                            self.consume(avail);
                            self.state = BinaryState::Done;
                            return Ok(Event::End);
                        }
                        self.state = BinaryState::TupleCount;
                        return Ok(Event::More);
                    }
                    let end = self.at.checked_add(2).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY tuple count offset overflow"),
                        context: spec.at_line(self.number.saturating_add(1)),
                    })?;
                    let count_bytes: [u8; 2] = self
                        .held
                        .get(self.at..end)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| Refused {
                            error: Error::internal("binary COPY tuple count missing"),
                            context: spec.at_line(self.number.saturating_add(1)),
                        })?;
                    let count = i16::from_be_bytes(count_bytes);
                    self.consume(2);
                    if count == -1 {
                        self.state = BinaryState::Trailer;
                        continue;
                    }
                    self.number = self.number.saturating_add(1);
                    if usize::try_from(count).ok() != Some(spec.fields.len()) {
                        return Err(Refused {
                            error: bad_format(format!(
                                "row field count is {count}, expected {}",
                                spec.fields.len()
                            )),
                            context: spec.at_line(self.number),
                        });
                    }
                    let values = vec![None; spec.columns.len()];
                    if spec.fields.is_empty() {
                        check_not_null(spec, &values, || spec.at_line(self.number))?;
                        self.state = BinaryState::TupleCount;
                        return Ok(Event::Row {
                            number: self.number,
                            values,
                            bytes: 2,
                        });
                    }
                    self.state = BinaryState::FieldLen {
                        col_pos: 0,
                        values,
                        tuple_bytes: 2,
                    };
                }
                BinaryState::FieldLen {
                    col_pos,
                    values,
                    tuple_bytes,
                } => {
                    if self.available() < 4 {
                        if eof {
                            return Err(Refused {
                                error: bad_format("unexpected EOF in COPY data".to_owned()),
                                context: spec.at_line(self.number),
                            });
                        }
                        self.state = BinaryState::FieldLen {
                            col_pos,
                            values,
                            tuple_bytes,
                        };
                        return Ok(Event::More);
                    }
                    let end = self.at.checked_add(4).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY field length offset overflow"),
                        context: spec.at_line(self.number),
                    })?;
                    let len_bytes: [u8; 4] = self
                        .held
                        .get(self.at..end)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| Refused {
                            error: Error::internal("binary COPY field length missing"),
                            context: spec.at_line(self.number),
                        })?;
                    let field_len = i32::from_be_bytes(len_bytes);
                    self.consume(4);
                    let tuple_bytes = tuple_bytes.saturating_add(4);

                    let col_idx = *spec.fields.get(col_pos).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY field index out of bounds"),
                        context: spec.at_line(self.number),
                    })?;
                    let column = spec.columns.get(col_idx).ok_or_else(|| Refused {
                        error: Error::internal("a column of the copied table is missing"),
                        context: spec.at_line(self.number),
                    })?;

                    if field_len == -1 {
                        let next_pos = col_pos.saturating_add(1);
                        if next_pos == spec.fields.len() {
                            check_not_null(spec, &values, || spec.at_line(self.number))?;
                            self.state = BinaryState::TupleCount;
                            return Ok(Event::Row {
                                number: self.number,
                                values,
                                bytes: tuple_bytes,
                            });
                        }
                        self.state = BinaryState::FieldLen {
                            col_pos: next_pos,
                            values,
                            tuple_bytes,
                        };
                        continue;
                    }
                    let Ok(len) = usize::try_from(field_len) else {
                        return Err(Refused {
                            error: bad_format("invalid field size".to_owned()),
                            context: format!(
                                "COPY {}, line {}, column {}",
                                spec.relname, self.number, column.name
                            ),
                        });
                    };
                    if len > MAX_BINARY_FIELD_LEN {
                        return Err(Refused {
                            error: bad_format("invalid field size".to_owned()),
                            context: format!(
                                "COPY {}, line {}, column {}",
                                spec.relname, self.number, column.name
                            ),
                        });
                    }
                    self.state = BinaryState::FieldData {
                        col_pos,
                        len,
                        values,
                        tuple_bytes,
                    };
                }
                BinaryState::FieldData {
                    col_pos,
                    len,
                    mut values,
                    tuple_bytes,
                } => {
                    if self.available() < len {
                        if eof {
                            return Err(Refused {
                                error: bad_format("unexpected EOF in COPY data".to_owned()),
                                context: spec.at_line(self.number),
                            });
                        }
                        self.state = BinaryState::FieldData {
                            col_pos,
                            len,
                            values,
                            tuple_bytes,
                        };
                        return Ok(Event::More);
                    }
                    let col_idx = *spec.fields.get(col_pos).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY field index out of bounds"),
                        context: spec.at_line(self.number),
                    })?;
                    let column = spec.columns.get(col_idx).ok_or_else(|| Refused {
                        error: Error::internal("a column of the copied table is missing"),
                        context: spec.at_line(self.number),
                    })?;
                    let col_context = || {
                        format!(
                            "COPY {}, line {}, column {}",
                            spec.relname, self.number, column.name
                        )
                    };
                    let end = self.at.checked_add(len).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY field slice offset overflow"),
                        context: col_context(),
                    })?;
                    let field_bytes = self.held.get(self.at..end).ok_or_else(|| Refused {
                        error: Error::internal("binary COPY field slice missing"),
                        context: col_context(),
                    })?;
                    let (value, read) =
                        binary::receive(column.type_oid, field_bytes).map_err(|error| Refused {
                            error,
                            context: col_context(),
                        })?;
                    if read != field_bytes.len() {
                        return Err(Refused {
                            error: Error::new(
                                sqlstate::INVALID_BINARY_REPRESENTATION,
                                "incorrect binary data format".to_owned(),
                            ),
                            context: col_context(),
                        });
                    }
                    let value =
                        func::fitted(column.type_oid, column.typmod, value).map_err(|error| {
                            Refused {
                                error,
                                context: col_context(),
                            }
                        })?;
                    if let Some(slot) = values.get_mut(col_idx) {
                        *slot = Some(value);
                    }
                    self.consume(len);
                    let tuple_bytes = tuple_bytes.saturating_add(len);
                    let next_pos = col_pos.saturating_add(1);
                    if next_pos == spec.fields.len() {
                        check_not_null(spec, &values, || spec.at_line(self.number))?;
                        self.state = BinaryState::TupleCount;
                        return Ok(Event::Row {
                            number: self.number,
                            values,
                            bytes: tuple_bytes,
                        });
                    }
                    self.state = BinaryState::FieldLen {
                        col_pos: next_pos,
                        values,
                        tuple_bytes,
                    };
                }
                BinaryState::Trailer => {
                    if self.available() > 0 {
                        return Err(Refused {
                            error: bad_format("received copy data after EOF marker".to_owned()),
                            context: spec.at_line(self.number.saturating_add(1)),
                        });
                    }
                    if eof {
                        self.state = BinaryState::Done;
                        return Ok(Event::End);
                    }
                    self.state = BinaryState::Trailer;
                    return Ok(Event::More);
                }
            }
        }
    }
}

/// Format-dispatched streaming COPY reader.
pub struct Reader {
    inner: ReaderKind,
}

enum ReaderKind {
    Text {
        lines: Lines,
        header_pending: HeaderMode,
    },
    Csv {
        lines: CsvLines,
        header_pending: HeaderMode,
    },
    Binary(BinaryReader),
}

impl Reader {
    /// Appends incoming `CopyData` bytes to the streaming reader.
    pub fn push(&mut self, data: &[u8]) {
        match &mut self.inner {
            ReaderKind::Text { lines, .. } => lines.push(data),
            ReaderKind::Csv { lines, .. } => lines.push(data),
            ReaderKind::Binary(bin) => bin.push(data),
        }
    }

    /// Bytes currently buffered inside the reader awaiting completion of the active record.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        match &self.inner {
            ReaderKind::Text { lines, .. } => lines.held(),
            ReaderKind::Csv { lines, .. } => lines.held(),
            ReaderKind::Binary(bin) => bin.held(),
        }
    }

    /// Releases underlying heap capacity when no unconsumed bytes remain.
    pub fn compact_if_empty(&mut self) {
        match &mut self.inner {
            ReaderKind::Text { lines, .. } => lines.compact_if_empty(),
            ReaderKind::Csv { lines, .. } => lines.compact_if_empty(),
            ReaderKind::Binary(bin) => bin.compact_if_empty(),
        }
    }

    /// The last line or tuple number read (1-based; 0 before the first record).
    #[must_use]
    pub fn number(&self) -> u64 {
        match &self.inner {
            ReaderKind::Text { lines, .. } => lines.number(),
            ReaderKind::Csv { lines, .. } => lines.number(),
            ReaderKind::Binary(bin) => bin.number,
        }
    }

    /// Decodes the next row from buffered data, or reports `More` / `End` / `Refused`.
    pub fn next_row(
        &mut self,
        spec: &CopyIn,
        session: &Session<'_>,
        eof: bool,
    ) -> Result<Event, Refused> {
        match &mut self.inner {
            ReaderKind::Text {
                lines,
                header_pending,
            } => loop {
                let read = lines.next_line(eof);
                let number = lines.number();
                match read {
                    Ok(Read::More) => return Ok(Event::More),
                    Ok(Read::End) => {
                        handle_header_eof(spec, header_pending, number)?;
                        return Ok(Event::End);
                    }
                    Ok(Read::Line(line)) => {
                        if consume_pending_header(spec, header_pending, number, &line)? {
                            continue;
                        }
                        let bytes = line.len();
                        let values = spec.row(number, &line, session)?;
                        return Ok(Event::Row {
                            number,
                            values,
                            bytes,
                        });
                    }
                    Err(error) => {
                        return Err(Refused {
                            error,
                            context: spec.at_line(number),
                        });
                    }
                }
            },
            ReaderKind::Csv {
                lines,
                header_pending,
            } => loop {
                let read = lines.next_line(eof);
                let number = lines.number();
                match read {
                    Ok(CsvRead::More) => return Ok(Event::More),
                    Ok(CsvRead::End) => {
                        handle_header_eof(spec, header_pending, number)?;
                        return Ok(Event::End);
                    }
                    Ok(CsvRead::UnterminatedAtEof(line)) => match *header_pending {
                        HeaderMode::Skip(remaining) => {
                            *header_pending = NonZeroU32::new(remaining.get().saturating_sub(1))
                                .map_or(HeaderMode::None, HeaderMode::Skip);
                            spec.validate_header(number, &line, HeaderMode::Skip(remaining))?;
                        }
                        HeaderMode::None | HeaderMode::Match => {
                            if let Some(error) = invalid_encoding(&line) {
                                return Err(Refused {
                                    error,
                                    context: spec.at_line(number),
                                });
                            }
                            return Err(Refused {
                                error: bad_format("unterminated CSV quoted field".to_owned()),
                                context: spec.at_line(number),
                            });
                        }
                    },
                    Ok(CsvRead::Line(line)) => {
                        if consume_pending_header(spec, header_pending, number, &line)? {
                            continue;
                        }
                        let bytes = line.len();
                        let values = spec.row(number, &line, session)?;
                        return Ok(Event::Row {
                            number,
                            values,
                            bytes,
                        });
                    }
                    Err(error) => {
                        return Err(Refused {
                            error,
                            context: spec.at_line(number),
                        });
                    }
                }
            },
            ReaderKind::Binary(bin) => bin.next_row(spec, eof),
        }
    }
}

/// PG19 `CopyFromTextLikeStart` (copyfromparse.c:831-869): `HEADER MATCH` still verifies field
/// count on EOF before the header line instead of succeeding with `COPY 0`.
fn handle_header_eof(
    spec: &CopyIn,
    header_pending: &mut HeaderMode,
    number: u64,
) -> Result<(), Refused> {
    if *header_pending == HeaderMode::Match {
        *header_pending = HeaderMode::None;
        if !spec.fields.is_empty() {
            return Err(Refused {
                error: bad_format(format!(
                    "wrong number of fields in header line: got 0, expected {}",
                    spec.fields.len()
                )),
                context: spec.at_line(number),
            });
        }
    }
    Ok(())
}

fn consume_pending_header(
    spec: &CopyIn,
    header_pending: &mut HeaderMode,
    number: u64,
    line: &[u8],
) -> Result<bool, Refused> {
    match *header_pending {
        HeaderMode::None => Ok(false),
        HeaderMode::Skip(remaining) => {
            *header_pending = NonZeroU32::new(remaining.get().saturating_sub(1))
                .map_or(HeaderMode::None, HeaderMode::Skip);
            spec.validate_header(number, line, HeaderMode::Skip(remaining))?;
            Ok(true)
        }
        HeaderMode::Match => {
            *header_pending = HeaderMode::None;
            spec.validate_header(number, line, HeaderMode::Match)?;
            Ok(true)
        }
    }
}

/// Split raw fields of one text or CSV record (`None` for SQL `NULL`).
type RawFields = Vec<Option<Vec<u8>>>;

impl CopyIn {
    /// Constructs a streaming reader matching this COPY's validated format.
    #[must_use]
    pub fn reader(&self) -> Reader {
        let inner = match &self.format {
            CopyFormat::Text { header, .. } => ReaderKind::Text {
                lines: Lines::default(),
                header_pending: *header,
            },
            CopyFormat::Csv {
                quote,
                escape,
                header,
                ..
            } => ReaderKind::Csv {
                lines: CsvLines::new(*quote, *escape),
                header_pending: *header,
            },
            CopyFormat::Binary => ReaderKind::Binary(BinaryReader::default()),
        };
        Reader { inner }
    }

    /// Nothing about a row: `COPY t, line n`.
    #[must_use]
    pub fn at_line(&self, number: u64) -> String {
        format!("COPY {}, line {number}", self.relname)
    }

    /// `CopyFromErrorCallback` for a line that was read whole.
    #[must_use]
    pub fn at_text(&self, number: u64, line: &[u8]) -> String {
        format!("COPY {}, line {number}: \"{}\"", self.relname, shown(line))
    }

    /// Validates a text or CSV header line (`HEADER true` checks encoding; `HEADER match` checks column names).
    fn validate_header(&self, number: u64, line: &[u8], mode: HeaderMode) -> Result<(), Refused> {
        if let Some(error) = invalid_encoding(line) {
            return Err(Refused {
                error,
                context: self.at_line(number),
            });
        }
        if mode != HeaderMode::Match {
            return Ok(());
        }
        let whole = |error: Error| Refused {
            error,
            context: self.at_text(number, line),
        };
        let (raw_fields, null_str) = self.split_fields(line).map_err(whole)?;
        for text in raw_fields.iter().flatten() {
            if let Some(error) = invalid_encoding(text) {
                return Err(whole(error));
            }
        }
        if raw_fields.len() != self.fields.len() {
            return Err(whole(bad_format(format!(
                "wrong number of fields in header line: got {}, expected {}",
                raw_fields.len(),
                self.fields.len()
            ))));
        }
        for (position, at) in self.fields.iter().enumerate() {
            let column = self
                .columns
                .get(*at)
                .ok_or_else(|| whole(Error::internal("a column of the copied table is missing")))?;
            let Some(field) = raw_fields.get(position) else {
                return Err(whole(bad_format(format!(
                    "wrong number of fields in header line: got {}, expected {}",
                    raw_fields.len(),
                    self.fields.len()
                ))));
            };
            let field_num = position.saturating_add(1);
            let Some(text) = field else {
                return Err(whole(bad_format(format!(
                    "column name mismatch in header line field {field_num}: got null value (\"{null_str}\"), expected \"{}\"",
                    column.name
                ))));
            };
            let Ok(got) = std::str::from_utf8(text) else {
                return Err(whole(Error::internal("a header field isn't UTF-8")));
            };
            if got != column.name {
                return Err(whole(bad_format(format!(
                    "column name mismatch in header line field {field_num}: got \"{got}\", expected \"{}\"",
                    column.name
                ))));
            }
        }
        Ok(())
    }

    fn split_fields(&self, line: &[u8]) -> Result<(RawFields, &str), Error> {
        match &self.format {
            CopyFormat::Text {
                delimiter, null, ..
            } => Ok((split_text(line, *delimiter, null.as_bytes()), null.as_str())),
            CopyFormat::Csv {
                delimiter,
                null,
                quote,
                escape,
                ..
            } => Ok((
                split_csv(line, *delimiter, *quote, *escape, null.as_bytes())?,
                null.as_str(),
            )),
            CopyFormat::Binary => Err(Error::internal("line split called on binary COPY")),
        }
    }

    /// The row of a text or CSV line: every column's value, in `columns` order, of the line's fields.
    pub fn row(
        &self,
        number: u64,
        line: &[u8],
        session: &Session<'_>,
    ) -> Result<Vec<Option<Value>>, Refused> {
        let whole = |error: Error| Refused {
            error,
            context: self.at_text(number, line),
        };
        if let Some(error) = invalid_encoding(line) {
            return Err(Refused {
                error,
                context: self.at_line(number),
            });
        }
        let mut row: Vec<Option<Value>> = vec![None; self.columns.len()];
        let (mut fields, _) = self.split_fields(line).map_err(whole)?;
        // pg_verify_mbstr of what an escape made, as the line is taken apart.
        for text in fields.iter().flatten() {
            if let Some(error) = invalid_encoding(text) {
                return Err(whole(error));
            }
        }
        if fields.len() > self.fields.len() {
            return Err(whole(bad_format(
                "extra data after last expected column".to_owned(),
            )));
        }
        for (position, at) in self.fields.iter().enumerate() {
            let Some(column) = self.columns.get(*at) else {
                return Err(whole(Error::internal(
                    "a column of the copied table is missing",
                )));
            };
            let Some(field) = fields.get_mut(position) else {
                return Err(whole(bad_format(format!(
                    "missing data for column \"{}\"",
                    column.name
                ))));
            };
            let Some(text) = field.take() else { continue };
            let of_column = |text: &[u8], error: Error| Refused {
                error,
                context: format!(
                    "COPY {}, line {number}, column {}: \"{}\"",
                    self.relname,
                    column.name,
                    shown(text)
                ),
            };
            // `textin` is the identity and `func::fitted` keeps text as it is, so a text field
            // becomes its value without a copy: a wide row is never held twice.
            let value = if column.type_oid == type_oid::TEXT {
                String::from_utf8(text).map(Value::Text).map_err(|error| {
                    of_column(error.as_bytes(), Error::internal("a field isn't UTF-8"))
                })?
            } else {
                let Ok(word) = std::str::from_utf8(&text) else {
                    return Err(of_column(&text, Error::internal("a field isn't UTF-8")));
                };
                func::input(column.type_oid, word, session)
                    .and_then(|value| func::fitted(column.type_oid, column.typmod, value))
                    .map_err(|error| of_column(&text, error))?
            };
            if let Some(slot) = row.get_mut(*at) {
                *slot = Some(value);
            }
        }
        check_not_null(self, &row, || self.at_text(number, line))?;
        Ok(row)
    }
}

/// `ExecConstraints`: first column in table order that is NOT NULL and has no value.
fn check_not_null(
    spec: &CopyIn,
    row: &[Option<Value>],
    context: impl FnOnce() -> String,
) -> Result<(), Refused> {
    for (column, value) in spec.columns.iter().zip(row) {
        if column.not_null && value.is_none() {
            return Err(Refused {
                error: Error::new(
                    sqlstate::NOT_NULL_VIOLATION,
                    format!(
                        "null value in column \"{}\" of relation \"{}\" violates not-null constraint",
                        column.name, spec.relname
                    ),
                ),
                context: context(),
            });
        }
    }
    Ok(())
}

fn bad_format(message: String) -> Error {
    Error::new(sqlstate::BAD_COPY_FILE_FORMAT, message)
}

/// What a CONTEXT shows of text (`CopyLimitPrintoutLength`): its first 100 bytes, cut at a character, and `...`.
fn shown(text: &[u8]) -> String {
    if text.len() <= SHOWN {
        return String::from_utf8_lossy(text).into_owned();
    }
    let mut end = SHOWN;
    while end > 0 && text.get(end).is_some_and(|b| b & 0xc0 == 0x80) {
        end = end.saturating_sub(1);
    }
    let cut = String::from_utf8_lossy(text.get(..end).unwrap_or_default()).into_owned();
    format!("{cut}...")
}

/// `pg_verify_mbstr` in UTF-8 (src/backend/utils/mb/mbutils.c): the refusal of text that isn't, or holds a NUL.
fn invalid_encoding(text: &[u8]) -> Option<Error> {
    let at = match std::str::from_utf8(text) {
        Ok(valid) => valid.as_bytes().iter().position(|b| *b == 0)?,
        Err(error) => {
            let nul = text
                .get(..error.valid_up_to())
                .and_then(|valid| valid.iter().position(|b| *b == 0));
            nul.unwrap_or(error.valid_up_to())
        }
    };
    let rest = text.get(at..).unwrap_or_default();
    let width = match rest.first().copied().unwrap_or(0) {
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf7 => 4,
        _ => 1,
    };
    let bytes: Vec<String> = rest
        .iter()
        .take(width)
        .map(|b| format!("0x{b:02x}"))
        .collect();
    Some(Error::new(
        sqlstate::CHARACTER_NOT_IN_REPERTOIRE,
        format!(
            "invalid byte sequence for encoding \"UTF8\": {}",
            bytes.join(" ")
        ),
    ))
}

/// Text-format field splitter (`CopyReadAttributesText`): `None` when raw bytes match `null`,
/// otherwise the unescaped field bytes.
fn split_text(line: &[u8], delimiter: u8, null: &[u8]) -> RawFields {
    let mut fields = Vec::new();
    let mut rest = line;
    loop {
        let mut field = Vec::with_capacity(text_field_len(rest, delimiter));
        let mut at = 0usize;
        let mut ended = false;
        let start = rest;
        while let Some(&c) = rest.get(at) {
            at = at.saturating_add(1);
            if c == delimiter {
                ended = true;
                break;
            }
            if c != b'\\' {
                field.push(c);
                continue;
            }
            let Some(&escaped) = rest.get(at) else {
                break;
            };
            at = at.saturating_add(1);
            let digit = |b: Option<&u8>, radix: u32| b.and_then(|b| char::from(*b).to_digit(radix));
            match escaped {
                b'0'..=b'7' => {
                    let mut value = u32::from(escaped).saturating_sub(u32::from(b'0'));
                    for _ in 0..2 {
                        let Some(d) = digit(rest.get(at), 8) else {
                            break;
                        };
                        value = value.wrapping_mul(8).wrapping_add(d);
                        at = at.saturating_add(1);
                    }
                    field.push(u8::try_from(value & 0xff).unwrap_or(0));
                }
                b'x' if digit(rest.get(at), 16).is_some() => {
                    let mut value = 0u32;
                    for _ in 0..2 {
                        let Some(d) = digit(rest.get(at), 16) else {
                            break;
                        };
                        value = value.wrapping_mul(16).wrapping_add(d);
                        at = at.saturating_add(1);
                    }
                    field.push(u8::try_from(value & 0xff).unwrap_or(0));
                }
                b'b' => field.push(0x08),
                b'f' => field.push(0x0c),
                b'n' => field.push(b'\n'),
                b'r' => field.push(b'\r'),
                b't' => field.push(b'\t'),
                b'v' => field.push(0x0b),
                other => field.push(other),
            }
        }
        let end = if ended { at.saturating_sub(1) } else { at };
        let raw = start.get(..end).unwrap_or_default();
        fields.push(if raw == null { None } else { Some(field) });
        if !ended {
            return fields;
        }
        rest = start.get(at..).unwrap_or_default();
    }
}

/// The raw length of the text-format field `rest` begins with: its bytes up to the first
/// delimiter no backslash escapes. Its decoded bytes are never more, as each escape sequence
/// decodes to one byte, and a delimiter is never a digit or `x` (`22023`), so an escape's octal or
/// hex digits never end the field.
fn text_field_len(rest: &[u8], delimiter: u8) -> usize {
    let mut at = 0usize;
    while let Some(&c) = rest.get(at) {
        if c == delimiter {
            return at;
        }
        at = at.saturating_add(if c == b'\\' { 2 } else { 1 });
    }
    rest.len()
}

/// Mode of PostgreSQL's 2-state CSV field parser (`CopyReadAttributesCSV`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CsvFieldMode {
    NotInQuote,
    InQuote,
}

/// CSV-format field splitter (`CopyReadAttributesCSV`, REL_19_0 copyfromparse.c:2185-2255):
/// toggles between unquoted and quoted modes on `quote`; unquoted fields equal to `null` become
/// `None`; any quote seen in the field suppresses NULL matching (`""` -> empty string).
fn split_csv(
    line: &[u8],
    delimiter: u8,
    quote: u8,
    escape: u8,
    null: &[u8],
) -> Result<RawFields, Error> {
    let mut fields = Vec::new();
    let mut at = 0usize;
    loop {
        let mut field = Vec::with_capacity(csv_field_len(
            line.get(at..).unwrap_or_default(),
            delimiter,
            quote,
            escape,
        ));
        let mut saw_quote = false;
        let mut ended = false;
        let mut mode = CsvFieldMode::NotInQuote;
        while let Some(&c) = line.get(at) {
            at = at.saturating_add(1);
            match mode {
                CsvFieldMode::NotInQuote => {
                    if c == delimiter {
                        ended = true;
                        break;
                    }
                    if c == quote {
                        saw_quote = true;
                        mode = CsvFieldMode::InQuote;
                    } else {
                        field.push(c);
                    }
                }
                CsvFieldMode::InQuote => {
                    if c == escape
                        && let Some(&next) = line.get(at)
                        && (next == quote || next == escape)
                    {
                        field.push(next);
                        at = at.saturating_add(1);
                    } else if c == quote {
                        mode = CsvFieldMode::NotInQuote;
                    } else {
                        field.push(c);
                    }
                }
            }
        }
        if mode == CsvFieldMode::InQuote {
            return Err(bad_format("unterminated CSV quoted field".to_owned()));
        }
        if !saw_quote && field.as_slice() == null {
            fields.push(None);
        } else {
            fields.push(Some(field));
        }
        if !ended {
            return Ok(fields);
        }
    }
}

/// The raw length of the CSV field `rest` begins with: its bytes up to the first delimiter outside
/// quotes, scanned as [`split_csv`] does. Its decoded bytes are never more, as quotes are dropped
/// and an escape pair decodes to one byte.
fn csv_field_len(rest: &[u8], delimiter: u8, quote: u8, escape: u8) -> usize {
    let mut at = 0usize;
    let mut mode = CsvFieldMode::NotInQuote;
    while let Some(&c) = rest.get(at) {
        match mode {
            CsvFieldMode::NotInQuote if c == delimiter => return at,
            CsvFieldMode::NotInQuote if c == quote => mode = CsvFieldMode::InQuote,
            CsvFieldMode::InQuote
                if c == escape
                    && rest
                        .get(at.saturating_add(1))
                        .is_some_and(|&next| next == quote || next == escape) =>
            {
                at = at.saturating_add(1);
            }
            CsvFieldMode::InQuote if c == quote => mode = CsvFieldMode::NotInQuote,
            CsvFieldMode::NotInQuote | CsvFieldMode::InQuote => {}
        }
        at = at.saturating_add(1);
    }
    rest.len()
}

#[cfg(test)]
mod tests {
    use amphora_pg_catalog::SearchPath;
    use amphora_pg_catalog::data::type_oid;
    use amphora_pg_parser::gram;

    use super::*;
    use crate::array::{Array, Dimension};
    use crate::datetime::TimeZone;
    use crate::{Relations, binary};

    struct StubRelations {
        columns: Vec<Column>,
    }

    impl Relations for StubRelations {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(2200) } else { None }
        }
        fn relation(&self, ns: u32, name: &str) -> Option<u32> {
            if ns == 2200 && name == "t" {
                Some(16384)
            } else {
                None
            }
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (2200, "t".to_owned()))
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == 2200).then(|| "public".to_owned())
        }
        fn columns(&self, oid: u32) -> Vec<Column> {
            if oid == 16384 {
                self.columns.clone()
            } else {
                Vec::new()
            }
        }
    }

    fn test_session<'a>(
        rel: &'a StubRelations,
        path: &'a SearchPath,
        tz: &'a TimeZone,
    ) -> Session<'a> {
        Session {
            path,
            relations: rel,
            time_zone: tz,
            now: Some(0),
        }
    }

    fn parse_copy(sql: &str, columns: Vec<Column>) -> Result<CopyIn, Error> {
        let (tree, stmts) = gram::parse(sql.as_bytes()).expect("valid SQL");
        let rel = StubRelations { columns };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        copy_in(&tree, stmts[0], &session).map(|opt| opt.expect("is COPY"))
    }

    type DecodedRows = Vec<(u64, Vec<Option<Value>>)>;

    fn feed_all(
        spec: &CopyIn,
        data: &[u8],
        chunk_size: usize,
        session: &Session<'_>,
    ) -> Result<DecodedRows, Refused> {
        let mut reader = spec.reader();
        let mut rows = Vec::new();
        let chunks: Vec<&[u8]> = if data.is_empty() {
            vec![&[]]
        } else {
            let mut c: Vec<&[u8]> = data.chunks(chunk_size.max(1)).collect();
            c.push(&[]);
            c
        };
        let last = chunks.len() - 1;
        for (i, chunk) in chunks.into_iter().enumerate() {
            reader.push(chunk);
            let eof = i == last;
            loop {
                match reader.next_row(spec, session, eof)? {
                    Event::Row { number, values, .. } => rows.push((number, values)),
                    Event::More => break,
                    Event::End => return Ok(rows),
                }
            }
        }
        Ok(rows)
    }

    /// Every line of `data`, fed in pieces of `piece` bytes, and what refused the next one.
    fn lines(data: &[u8], piece: usize) -> (Vec<Vec<u8>>, Option<String>, u64) {
        let mut reader = Lines::default();
        let mut found = Vec::new();
        let mut pieces = data.chunks(piece).collect::<Vec<_>>();
        pieces.push(&[]);
        let last = pieces.len() - 1;
        for (at, piece) in pieces.into_iter().enumerate() {
            reader.push(piece);
            loop {
                match reader.next_line(at == last) {
                    Ok(Read::Line(line)) => found.push(line),
                    Ok(Read::More) => break,
                    Ok(Read::End) if at == last => return (found, None, reader.number()),
                    Ok(Read::End) => break,
                    Err(error) => return (found, Some(error.message), reader.number()),
                }
            }
        }
        (found, None, reader.number())
    }

    /// T-PG.11.2: data of every kind of byte the reader tells apart gives the same lines, the same refusal at the
    /// same line, whole or a byte, or seven, at a time.
    #[test]
    fn t_pg_11_2_copy_data_reads_the_same_in_pieces_of_any_size() {
        let alphabet = b"\\.\n\r\tNxa7\xff\0";
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut refused = 0;
        let mut ended = 0;
        for length in 0..4_000usize {
            let data: Vec<u8> = (0..length % 40)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    alphabet[usize::try_from(state % 11).unwrap()]
                })
                .collect();
            let whole = lines(&data, usize::MAX >> 1);
            assert_eq!(lines(&data, 1), whole, "{data:02x?}");
            assert_eq!(lines(&data, 7), whole, "{data:02x?}");
            refused += usize::from(whole.1.is_some());
            ended += usize::from(whole.1.is_none());
            for line in &whole.0 {
                assert!(!split_text(line, b'\t', b"\\N").is_empty(), "{data:02x?}");
            }
        }
        assert!(
            refused > 500 && ended > 500,
            "{refused} refused, {ended} read"
        );
    }

    #[test]
    fn copy_options_validation_matches_pg19_rules() {
        let cols = vec![
            Column {
                name: "a".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "b".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
        ];

        // Valid CSV defaults and overrides.
        let csv = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols.clone()).unwrap();
        assert_eq!(
            csv.format,
            CopyFormat::Csv {
                delimiter: b',',
                null: String::new(),
                quote: b'"',
                escape: b'"',
                header: HeaderMode::None,
            }
        );
        assert_eq!(csv.format.wire_format(), 0);

        let csv_custom = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ';', QUOTE '''', NULL 'NA', HEADER match)",
            cols.clone(),
        )
        .unwrap();
        assert_eq!(
            csv_custom.format,
            CopyFormat::Csv {
                delimiter: b';',
                null: "NA".into(),
                quote: b'\'',
                escape: b'\'',
                header: HeaderMode::Match,
            }
        );

        let bin = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT binary, HEADER false)",
            cols.clone(),
        )
        .unwrap();
        assert_eq!(bin.format, CopyFormat::Binary);
        assert_eq!(bin.format.wire_format(), 1);

        // Reject invalid option combinations with exact PG19 SQLSTATEs.
        let cases = [
            (
                "COPY t FROM STDIN WITH (FORMAT binary, DELIMITER ',')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, NULL 'x')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, HEADER true)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, HEADER match)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, QUOTE '\"')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, ESCAPE '\\')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, QUOTE '\"')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, ESCAPE '\\')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, DELIMITER 'ab')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, DELIMITER '\\')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, DELIMITER '.')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', QUOTE ',')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', NULL 'a,b')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, QUOTE '\"', NULL 'a\"b')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, QUOTE 'ab')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, ESCAPE 'ab')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER bogus)",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', DELIMITER ';')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT text, FORCE_NULL 'a')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, FORCE_NULL 'a')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, FORCE_NOT_NULL 'a')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, FORCE_QUOTE 'a')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT json)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT xml)",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
        ];
        for (sql, expected) in cases {
            let err = parse_copy(sql, cols.clone()).expect_err(sql);
            assert_eq!(err.sqlstate, expected, "{sql}: {err:?}");
        }
    }

    /// T-PG.11.2: a text column's field becomes its value, moved rather than copied, as `textin`
    /// makes it. Do: read text and CSV lines of a text column holding escapes, quotes, an empty
    /// string and a NULL, whole and a byte at a time. Expect: the hand-worked values, each what
    /// `func::input` and `func::fitted` of type text make of the decoded field.
    #[test]
    fn text_fields_become_the_values_textin_makes() {
        let cols = vec![Column {
            name: "b".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        for (sql, payload, decoded) in [
            (
                "COPY t FROM STDIN",
                "a\\tb\\\\c\n\n\\N\n",
                [Some("a\tb\\c"), Some(""), None],
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv)",
                "\"a,\"\"b\"\"\"\n\"\"\n\n",
                [Some("a,\"b\""), Some(""), None],
            ),
        ] {
            let spec = parse_copy(sql, cols.clone()).unwrap();
            let expected: Vec<Vec<Option<Value>>> = decoded
                .iter()
                .map(|text| vec![text.map(|text| Value::Text(text.to_owned()))])
                .collect();
            for text in decoded.iter().flatten() {
                let made = func::input(type_oid::TEXT, text, &session)
                    .and_then(|value| func::fitted(type_oid::TEXT, -1, value))
                    .unwrap();
                assert_eq!(made, Value::Text((*text).to_owned()), "{sql}");
            }
            for piece in [1, payload.len()] {
                let rows = feed_all(&spec, payload.as_bytes(), piece, &session).unwrap();
                let values: Vec<_> = rows.into_iter().map(|(_, values)| values).collect();
                assert_eq!(values, expected, "{sql} in pieces of {piece}");
            }
        }
    }

    #[test]
    fn csv_streaming_handles_quotes_escapes_newlines_header_nulls_and_one_byte_chunks() {
        let cols = vec![
            Column {
                name: "a".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "b".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let spec = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER match)",
            cols.clone(),
        )
        .unwrap();
        let payload = concat!(
            "a,b\r\n",
            "1,\"hello, \"\"world\"\"\"\r\n",
            "2,\"line1\n\nline2\r\nline3\"\r\n",
            "3,\r\n",
            "4,\"\"\r\n",
            "5,\"\"\"\"\r\n",
        )
        .as_bytes();

        let whole = feed_all(&spec, payload, payload.len(), &session).unwrap();
        let by_one = feed_all(&spec, payload, 1, &session).unwrap();
        let by_five = feed_all(&spec, payload, 5, &session).unwrap();
        assert_eq!(by_one, whole);
        assert_eq!(by_five, whole);
        assert_eq!(
            whole,
            vec![
                (
                    2,
                    vec![
                        Some(Value::Int4(1)),
                        Some(Value::Text("hello, \"world\"".into()))
                    ]
                ),
                (
                    4,
                    vec![
                        Some(Value::Int4(2)),
                        Some(Value::Text("line1\n\nline2\r\nline3".into()))
                    ]
                ),
                (5, vec![Some(Value::Int4(3)), None]),
                (
                    6,
                    vec![Some(Value::Int4(4)), Some(Value::Text(String::new()))]
                ),
                (
                    7,
                    vec![Some(Value::Int4(5)), Some(Value::Text("\"".into()))]
                ),
            ]
        );

        // Custom DELIMITER, QUOTE, ESCAPE, NULL.
        let custom = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER '|', QUOTE '''', ESCAPE '\\', NULL 'NIL')",
            cols.clone(),
        )
        .unwrap();
        let custom_data = b"1|NIL\n2|'NIL'\n3|'a\\'b\\\\c\\d'\n";
        let rows_one = feed_all(&custom, custom_data, 1, &session).unwrap();
        assert_eq!(
            rows_one,
            vec![
                (1, vec![Some(Value::Int4(1)), None]),
                (
                    2,
                    vec![Some(Value::Int4(2)), Some(Value::Text("NIL".into()))]
                ),
                (
                    3,
                    vec![Some(Value::Int4(3)), Some(Value::Text("a'b\\c\\d".into()))]
                ),
            ]
        );

        // Error SQLSTATEs and exact line numbers in CONTEXT.
        let plain_csv = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols).unwrap();
        let err_extra = feed_all(&plain_csv, b"1,ok\n2,ok,extra\n", 1, &session).unwrap_err();
        assert_eq!(err_extra.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
        assert!(err_extra.context.contains("COPY t, line 2"));

        let err_missing = feed_all(&plain_csv, b"1,ok\n2\n", 1, &session).unwrap_err();
        assert_eq!(err_missing.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
        assert!(err_missing.context.contains("COPY t, line 2"));

        let err_int = feed_all(&plain_csv, b"1,ok\nnope,ok\n", 1, &session).unwrap_err();
        assert_eq!(
            err_int.error.sqlstate,
            sqlstate::INVALID_TEXT_REPRESENTATION
        );
        assert!(err_int.context.contains("COPY t, line 2, column a"));

        let err_unterm =
            feed_all(&plain_csv, b"1,\"unterminated\nstill open", 1, &session).unwrap_err();
        assert_eq!(err_unterm.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
        assert!(err_unterm.context.contains("COPY t, line 1"));

        let trailing_after_quote = feed_all(&plain_csv, b"1,\"abc\"def\n", 1, &session).unwrap();
        assert_eq!(
            trailing_after_quote,
            vec![(
                1,
                vec![Some(Value::Int4(1)), Some(Value::Text("abcdef".into()))]
            )]
        );

        let err_unterm_mid =
            feed_all(&plain_csv, b"1,\"abc\"def\"unterm\n", 1, &session).unwrap_err();
        assert_eq!(
            err_unterm_mid.error.sqlstate,
            sqlstate::BAD_COPY_FILE_FORMAT
        );
        assert!(err_unterm_mid.context.contains("COPY t, line 1"));

        let err_header_mismatch = feed_all(&spec, b"a,wrong\n1,x\n", 1, &session).unwrap_err();
        assert_eq!(
            err_header_mismatch.error.sqlstate,
            sqlstate::BAD_COPY_FILE_FORMAT
        );
        assert!(err_header_mismatch.context.contains("COPY t, line 1"));
    }

    fn build_binary_payload(flags: u32, ext: &[u8], tuples: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(BINARY_SIGNATURE);
        out.extend_from_slice(&flags.to_be_bytes());
        out.extend_from_slice(&u32::try_from(ext.len()).unwrap().to_be_bytes());
        out.extend_from_slice(ext);
        for tuple in tuples {
            out.extend_from_slice(&i16::try_from(tuple.len()).unwrap().to_be_bytes());
            for field in tuple {
                match field {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        out.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                        out.extend_from_slice(bytes);
                    }
                }
            }
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    #[test]
    fn binary_round_trip_across_all_binary_rs_types_and_one_byte_chunks() {
        let cols = vec![
            Column {
                name: "b".into(),
                type_oid: type_oid::BOOL,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "ch".into(),
                type_oid: type_oid::CHAR,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "i4".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "i8".into(),
                type_oid: type_oid::INT8,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "o".into(),
                type_oid: type_oid::OID,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "t".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "bp".into(),
                type_oid: type_oid::BPCHAR,
                typmod: 8,
                not_null: false,
            },
            Column {
                name: "nm".into(),
                type_oid: type_oid::NAME,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "ts".into(),
                type_oid: type_oid::TIMESTAMP,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "tstz".into(),
                type_oid: type_oid::TIMESTAMPTZ,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "arr".into(),
                type_oid: amphora_pg_catalog::type_by_oid(type_oid::INT4)
                    .unwrap()
                    .array,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let spec = parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", cols.clone()).unwrap();

        let arr_val = Value::Array(Array {
            element: type_oid::INT4,
            dimensions: vec![Dimension {
                lower: 1,
                length: 3,
            }],
            elements: vec![Some(Value::Int4(10)), None, Some(Value::Int4(-20))],
        });
        let row1_vals = vec![
            Some(Value::Bool(true)),
            Some(Value::Char(b'Z')),
            Some(Value::Int4(-123456)),
            Some(Value::Int8(9_876_543_210)),
            Some(Value::Oid(16384)),
            Some(Value::Text("utf8 \u{1f980}".into())),
            Some(Value::Text("ab  ".into())),
            Some(Value::Text("pg_class".into())),
            Some(Value::Timestamp(1_000_000)),
            Some(Value::Timestamp(-2_000_000)),
            Some(arr_val),
        ];
        let encoded_row1: Vec<Option<Vec<u8>>> = cols
            .iter()
            .zip(&row1_vals)
            .map(|(c, v)| v.as_ref().map(|v| binary::send(c.type_oid, v).unwrap()))
            .collect();
        let encoded_nulls: Vec<Option<Vec<u8>>> = vec![None; cols.len()];

        // Non-critical flags bit 0 set (must be ignored) + 13-byte header extension area.
        let payload = build_binary_payload(
            0x0000_0001,
            b"extensiondata",
            &[encoded_row1, encoded_nulls],
        );

        let whole = feed_all(&spec, &payload, payload.len(), &session).unwrap();
        let by_one = feed_all(&spec, &payload, 1, &session).unwrap();
        let by_seven = feed_all(&spec, &payload, 7, &session).unwrap();
        assert_eq!(by_one, whole);
        assert_eq!(by_seven, whole);
        assert_eq!(whole.len(), 2);
        assert_eq!(whole[0], (1, row1_vals));
        assert_eq!(whole[1], (2, vec![None; cols.len()]));
    }

    #[test]
    fn binary_hostile_and_malformed_fuzz_matrix_never_panics_or_ooms() {
        let cols = vec![
            Column {
                name: "a".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: true,
            },
            Column {
                name: "b".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        let spec = parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", cols).unwrap();

        let header = |flags: u32, ext_len: u32| {
            let mut v = BINARY_SIGNATURE.to_vec();
            v.extend_from_slice(&flags.to_be_bytes());
            v.extend_from_slice(&ext_len.to_be_bytes());
            v
        };

        let mut bad_sig = header(0, 0);
        bad_sig[6] = b'X';

        let crit_bit16 = header(0x0001_0000, 0);
        let crit_bit31 = header(0x8000_0000, 0);

        let mut ext_u32_max = header(0, u32::MAX);
        ext_u32_max.extend_from_slice(b"only a few bytes");

        let mut ext_trunc = header(0, 100);
        ext_trunc.extend_from_slice(&[0u8; 50]);

        let mut wrong_count_hi = header(0, 0);
        wrong_count_hi.extend_from_slice(&3i16.to_be_bytes());

        let mut wrong_count_neg = header(0, 0);
        wrong_count_neg.extend_from_slice(&(-2i16).to_be_bytes());

        let mut neg_field_len = header(0, 0);
        neg_field_len.extend_from_slice(&2i16.to_be_bytes());
        neg_field_len.extend_from_slice(&(-2i32).to_be_bytes());

        let mut i32_min_field_len = header(0, 0);
        i32_min_field_len.extend_from_slice(&2i16.to_be_bytes());
        i32_min_field_len.extend_from_slice(&i32::MIN.to_be_bytes());

        let mut i32_max_field_len = header(0, 0);
        i32_max_field_len.extend_from_slice(&2i16.to_be_bytes());
        i32_max_field_len.extend_from_slice(&i32::MAX.to_be_bytes());

        let mut trunc_tuple_count = header(0, 0);
        trunc_tuple_count.push(0x00);

        let mut trunc_field_len = header(0, 0);
        trunc_field_len.extend_from_slice(&2i16.to_be_bytes());
        trunc_field_len.extend_from_slice(&[0x00, 0x00]);

        let mut trunc_field_data = header(0, 0);
        trunc_field_data.extend_from_slice(&2i16.to_be_bytes());
        trunc_field_data.extend_from_slice(&4i32.to_be_bytes());
        trunc_field_data.extend_from_slice(&[0x00, 0x01]);

        let mut trunc_after_row = header(0, 0);
        trunc_after_row.extend_from_slice(&2i16.to_be_bytes());
        trunc_after_row.extend_from_slice(&4i32.to_be_bytes());
        trunc_after_row.extend_from_slice(&7i32.to_be_bytes());
        trunc_after_row.extend_from_slice(&(-1i32).to_be_bytes());
        trunc_after_row.push(0xff);

        let mut trailing_garbage = build_binary_payload(0, b"", &[]);
        trailing_garbage.extend_from_slice(b"junk");

        let mut short_int4 = header(0, 0);
        short_int4.extend_from_slice(&2i16.to_be_bytes());
        short_int4.extend_from_slice(&2i32.to_be_bytes());
        short_int4.extend_from_slice(&[0x00, 0x01]);
        short_int4.extend_from_slice(&(-1i32).to_be_bytes());
        short_int4.extend_from_slice(&(-1i16).to_be_bytes());

        let mut long_int4 = header(0, 0);
        long_int4.extend_from_slice(&2i16.to_be_bytes());
        long_int4.extend_from_slice(&5i32.to_be_bytes());
        long_int4.extend_from_slice(&[0, 0, 0, 1, 2]);
        long_int4.extend_from_slice(&(-1i32).to_be_bytes());
        long_int4.extend_from_slice(&(-1i16).to_be_bytes());

        let mut bad_utf8_text = header(0, 0);
        bad_utf8_text.extend_from_slice(&2i16.to_be_bytes());
        bad_utf8_text.extend_from_slice(&4i32.to_be_bytes());
        bad_utf8_text.extend_from_slice(&1i32.to_be_bytes());
        bad_utf8_text.extend_from_slice(&2i32.to_be_bytes());
        bad_utf8_text.extend_from_slice(&[0xff, 0xfe]);
        bad_utf8_text.extend_from_slice(&(-1i16).to_be_bytes());

        let mut nul_text = header(0, 0);
        nul_text.extend_from_slice(&2i16.to_be_bytes());
        nul_text.extend_from_slice(&4i32.to_be_bytes());
        nul_text.extend_from_slice(&1i32.to_be_bytes());
        nul_text.extend_from_slice(&2i32.to_be_bytes());
        nul_text.extend_from_slice(&[b'a', 0]);
        nul_text.extend_from_slice(&(-1i16).to_be_bytes());

        let mut not_null_violation =
            build_binary_payload(0, b"", &[vec![None, Some(b"ok".to_vec())]]);

        let cases: &[(&str, Vec<u8>, &str)] = &[
            ("empty input", Vec::new(), sqlstate::BAD_COPY_FILE_FORMAT),
            (
                "truncated sig",
                BINARY_SIGNATURE[..5].to_vec(),
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "truncated header",
                header(0, 0)[..15].to_vec(),
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            ("bad signature", bad_sig, sqlstate::BAD_COPY_FILE_FORMAT),
            (
                "critical bit 16",
                crit_bit16,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "critical bit 31",
                crit_bit31,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            ("ext u32::MAX", ext_u32_max, sqlstate::BAD_COPY_FILE_FORMAT),
            ("ext truncated", ext_trunc, sqlstate::BAD_COPY_FILE_FORMAT),
            (
                "field_count > expected",
                wrong_count_hi,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "field_count == -2",
                wrong_count_neg,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "field_len == -2",
                neg_field_len,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "field_len == i32::MIN",
                i32_min_field_len,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "field_len == i32::MAX",
                i32_max_field_len,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "truncated field len",
                trunc_field_len,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "truncated field data",
                trunc_field_data,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            (
                "trailing after -1",
                trailing_garbage,
                sqlstate::BAD_COPY_FILE_FORMAT,
            ),
            ("2-byte int4", short_int4, sqlstate::PROTOCOL_VIOLATION),
            (
                "5-byte int4",
                long_int4,
                sqlstate::INVALID_BINARY_REPRESENTATION,
            ),
            (
                "invalid utf8 text",
                bad_utf8_text,
                sqlstate::CHARACTER_NOT_IN_REPERTOIRE,
            ),
            (
                "NUL byte in text",
                nul_text,
                sqlstate::CHARACTER_NOT_IN_REPERTOIRE,
            ),
            (
                "NOT NULL violation",
                std::mem::take(&mut not_null_violation),
                sqlstate::NOT_NULL_VIOLATION,
            ),
        ];

        for (label, payload, expected_state) in cases {
            let whole = feed_all(&spec, payload, payload.len().max(1), &session).unwrap_err();
            let by_one = feed_all(&spec, payload, 1, &session).unwrap_err();
            assert_eq!(whole.error.sqlstate, *expected_state, "{label}: {whole:?}");
            assert_eq!(by_one, whole, "{label}: 1-byte chunk mismatch");
        }

        // PG19 CopyFromBinaryOneRow / CopyGetInt16 treats 1-byte EOF at TupleCount as clean EOF.
        for (label, payload, expected_rows) in [
            ("short tuple count after header", trunc_tuple_count, vec![]),
            (
                "short tuple count after row",
                trunc_after_row,
                vec![(1, vec![Some(Value::Int4(7)), None])],
            ),
        ] {
            let whole = feed_all(&spec, &payload, payload.len(), &session).unwrap();
            let by_one = feed_all(&spec, &payload, 1, &session).unwrap();
            assert_eq!(whole, expected_rows, "{label}");
            assert_eq!(by_one, whole, "{label}: 1-byte chunk mismatch");
        }
    }

    #[test]
    fn csv_randomized_inputs_read_identically_in_one_byte_and_seven_byte_chunks() {
        let cols = vec![
            Column {
                name: "a".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "b".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let default_csv = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols.clone()).unwrap();
        let custom_csv = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, QUOTE '\"', ESCAPE '\\')",
            cols,
        )
        .unwrap();

        let alphabet = b"\"\\,\r\n.a1\xff\0";
        let mut state = 0x517c_c1b7_2722_0a95u64;
        let mut ok_count = 0usize;
        let mut err_count = 0usize;
        for spec in [&default_csv, &custom_csv] {
            for len in 0..1_500usize {
                let data: Vec<u8> = (0..len % 36)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        alphabet[usize::try_from(state % alphabet.len() as u64).unwrap()]
                    })
                    .collect();
                let whole = feed_all(spec, &data, data.len().max(1), &session);
                assert_eq!(feed_all(spec, &data, 1, &session), whole, "{data:02x?}");
                assert_eq!(feed_all(spec, &data, 7, &session), whole, "{data:02x?}");
                if whole.is_ok() {
                    ok_count += 1;
                } else {
                    err_count += 1;
                }
            }
        }
        assert!(
            ok_count > 100 && err_count > 100,
            "{ok_count} ok, {err_count} err"
        );
    }

    #[test]
    fn binary_randomized_hostile_payloads_never_panic_and_match_one_byte_chunks() {
        let cols = vec![
            Column {
                name: "a".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "b".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        let spec = parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", cols).unwrap();

        let mut state = 0xd1b5_4a32_d192_ed03u64;
        let mut err_count = 0usize;
        for i in 0..1_500usize {
            let mut data = Vec::new();
            if i % 4 != 0 {
                data.extend_from_slice(BINARY_SIGNATURE);
                data.extend_from_slice(&0u32.to_be_bytes());
                data.extend_from_slice(&0u32.to_be_bytes());
            }
            for _ in 0..(i % 48) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                data.push((state & 0xff) as u8);
            }
            let whole = feed_all(&spec, &data, data.len().max(1), &session);
            let by_one = feed_all(&spec, &data, 1, &session);
            assert_eq!(by_one, whole, "seed {i}: {data:02x?}");
            if whole.is_err() {
                err_count += 1;
            }
        }
        assert!(err_count > 1_000, "{err_count} hostile payloads refused");
    }

    #[test]
    fn binary_header_extension_streams_with_zero_buffering_and_unbuilt_types_refuse_0a000() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::INT2,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        let spec = parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", cols).unwrap();

        // Stream a 64 KiB header extension across 1 KiB chunks: reader must discard extension
        // bytes on the fly without accumulating them in RAM.
        let mut reader = spec.reader();
        let mut hdr = BINARY_SIGNATURE.to_vec();
        hdr.extend_from_slice(&0u32.to_be_bytes());
        hdr.extend_from_slice(&(65_536u32).to_be_bytes());
        reader.push(&hdr);
        assert_eq!(
            reader.next_row(&spec, &session, false).unwrap(),
            Event::More
        );
        let zeros = [0u8; 1024];
        for _ in 0..64 {
            reader.push(&zeros);
            assert_eq!(reader.buffered_bytes(), 0);
        }
        // NULL tuple for INT2 succeeds, non-NULL INT2 refuses cleanly with 0A000.
        let mut null_tuple = Vec::new();
        null_tuple.extend_from_slice(&1i16.to_be_bytes());
        null_tuple.extend_from_slice(&(-1i32).to_be_bytes());
        null_tuple.extend_from_slice(&(-1i16).to_be_bytes());
        reader.push(&null_tuple);
        assert_eq!(
            reader.next_row(&spec, &session, false).unwrap(),
            Event::Row {
                number: 1,
                values: vec![None],
                bytes: 6,
            }
        );
        assert_eq!(reader.next_row(&spec, &session, true).unwrap(), Event::End);

        // Non-NULL INT2 value refuses 0A000 with column context.
        let non_null = build_binary_payload(0, b"", &[vec![Some(vec![0, 7])]]);
        let refused = feed_all(&spec, &non_null, 1, &session).unwrap_err();
        assert_eq!(refused.error.sqlstate, sqlstate::FEATURE_NOT_SUPPORTED);
        assert_eq!(refused.context, "COPY t, line 1, column v");
    }

    #[test]
    fn pg19_csv_backslash_dot_marker_is_literal_data_not_eof() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let csv_spec = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols.clone()).unwrap();
        let payload = b"before\n\\.\nafter\n";
        let expected = vec![
            (1, vec![Some(Value::Text("before".into()))]),
            (2, vec![Some(Value::Text("\\.".into()))]),
            (3, vec![Some(Value::Text("after".into()))]),
        ];
        for chunk in [1, 5, payload.len()] {
            assert_eq!(
                feed_all(&csv_spec, payload, chunk, &session).unwrap(),
                expected,
                "chunk={chunk}"
            );
        }
        // Standalone `\.` without trailing newline is also literal CSV data.
        for chunk in [1, 2] {
            assert_eq!(
                feed_all(&csv_spec, b"\\.", chunk, &session).unwrap(),
                vec![(1, vec![Some(Value::Text("\\.".into()))])],
                "eof marker chunk={chunk}"
            );
        }

        // FORMAT text keeps `\.` as the end-of-copy marker.
        let text_spec = parse_copy("COPY t FROM STDIN WITH (FORMAT text)", cols).unwrap();
        for chunk in [1, 5, payload.len()] {
            assert_eq!(
                feed_all(&text_spec, payload, chunk, &session).unwrap(),
                vec![(1, vec![Some(Value::Text("before".into()))])],
                "text chunk={chunk}"
            );
        }
    }

    #[test]
    fn pg19_csv_quoted_segments_match_copy_read_attributes_csv() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let csv_spec = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols.clone()).unwrap();
        let payload = b"pre\"mid,part\"post\n \"north\" \n\"a\"\"b\"c\"d\"\n";
        let expected = vec![
            (1, vec![Some(Value::Text("premid,partpost".into()))]),
            (2, vec![Some(Value::Text(" north ".into()))]),
            (3, vec![Some(Value::Text("a\"bcd".into()))]),
        ];
        for chunk in [1, 5, payload.len()] {
            assert_eq!(
                feed_all(&csv_spec, payload, chunk, &session).unwrap(),
                expected,
                "chunk={chunk}"
            );
        }

        // Any quote inside a field sets saw_quote and suppresses NULL matching.
        let null_spec = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, NULL 'NA')",
            cols.clone(),
        )
        .unwrap();
        let null_payload = b"NA\n\"NA\"\nN\"A\"\n\"\"\n";
        let expected_nulls = vec![
            (1, vec![None]),
            (2, vec![Some(Value::Text("NA".into()))]),
            (3, vec![Some(Value::Text("NA".into()))]),
            (4, vec![Some(Value::Text(String::new()))]),
        ];
        for chunk in [1, null_payload.len()] {
            assert_eq!(
                feed_all(&null_spec, null_payload, chunk, &session).unwrap(),
                expected_nulls,
                "null chunk={chunk}"
            );
        }

        // Custom ESCAPE != QUOTE inside mid-field quotes.
        let esc_spec = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, QUOTE '\"', ESCAPE '\\')",
            cols,
        )
        .unwrap();
        let esc_payload = b"pre\"a\\\"b\\\\c\\d\"post\n";
        for chunk in [1, esc_payload.len()] {
            assert_eq!(
                feed_all(&esc_spec, esc_payload, chunk, &session).unwrap(),
                vec![(1, vec![Some(Value::Text("prea\"b\\c\\dpost".into()))])],
                "escape chunk={chunk}"
            );
        }

        // Unterminated mid-field quote still fails 22P04.
        for bad in [&b"pre\"unterm\n"[..], &b"\"abc\"def\"open\n"[..]] {
            for chunk in [1, bad.len()] {
                let err = feed_all(&csv_spec, bad, chunk, &session).unwrap_err();
                assert_eq!(err.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
                assert_eq!(err.error.message, "unterminated CSV quoted field");
            }
        }
    }

    #[test]
    fn pg19_csv_rejects_mixed_unquoted_eols_and_allows_embedded_quoted_eols() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let csv_spec = parse_copy("COPY t FROM STDIN WITH (FORMAT csv)", cols).unwrap();
        let bad_cases: &[(&[u8], &str, &str)] = &[
            (
                b"first\r\nsecond\n",
                "unquoted newline found in data",
                "COPY t, line 2",
            ),
            (
                b"first\nsecond\r\n",
                "unquoted carriage return found in data",
                "COPY t, line 2",
            ),
            (
                b"first\r\nsecond\r",
                "unquoted carriage return found in data",
                "COPY t, line 2",
            ),
            (
                b"first\rsecond\n",
                "unquoted newline found in data",
                "COPY t, line 2",
            ),
            (
                b"first\nsecond\r",
                "unquoted carriage return found in data",
                "COPY t, line 2",
            ),
            (
                b"first\rsecond\r\n",
                "unquoted newline found in data",
                "COPY t, line 3",
            ),
        ];
        for (payload, expected_msg, expected_ctx) in bad_cases {
            for chunk in [1, 2, payload.len()] {
                let err = feed_all(&csv_spec, payload, chunk, &session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "payload={payload:?} chunk={chunk}"
                );
                assert_eq!(
                    err.error.message, *expected_msg,
                    "payload={payload:?} chunk={chunk}"
                );
                assert_eq!(
                    err.context, *expected_ctx,
                    "payload={payload:?} chunk={chunk}"
                );
            }
        }

        // Embedded LF, CR, and CRLF inside quoted fields are legal under consistent record EOLs.
        let crlf_with_embedded = b"\"a\nb\"\r\n\"c\rd\"\r\n\"e\r\nf\"\r\n";
        let lf_with_embedded = b"\"a\rb\"\n\"c\r\nd\"\n\"e\nf\"\n";
        for (payload, want) in [
            (&crlf_with_embedded[..], vec!["a\nb", "c\rd", "e\r\nf"]),
            (&lf_with_embedded[..], vec!["a\rb", "c\r\nd", "e\nf"]),
        ] {
            for chunk in [1, 2, payload.len()] {
                let rows = feed_all(&csv_spec, payload, chunk, &session).unwrap();
                let got: Vec<&str> = rows
                    .iter()
                    .map(|(_, vals)| match &vals[0] {
                        Some(Value::Text(s)) => s.as_str(),
                        other => panic!("unexpected {other:?}"),
                    })
                    .collect();
                assert_eq!(got, want, "chunk={chunk}");
            }
        }
    }

    #[test]
    fn pg19_csv_context_tracks_physical_line_numbers_across_embedded_newlines() {
        let cols = vec![
            Column {
                name: "v".into(),
                type_oid: type_oid::TEXT,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "n".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        let header_spec =
            parse_copy("COPY t FROM STDIN WITH (FORMAT csv, HEADER match)", cols).unwrap();

        let cases: &[(&[u8], &str, &str)] = &[
            (
                b"v,n\n\"north\nsouth\",1\ninvalid,word\n",
                sqlstate::INVALID_TEXT_REPRESENTATION,
                "COPY t, line 4, column n: \"word\"",
            ),
            (
                b"v,n\n\"north\nsouth\",word\n",
                sqlstate::INVALID_TEXT_REPRESENTATION,
                "COPY t, line 3, column n: \"word\"",
            ),
            (
                b"v,n\n\"a\nb\nc\",1\n\"d\ne\",2\nbad,word\n",
                sqlstate::INVALID_TEXT_REPRESENTATION,
                "COPY t, line 7, column n: \"word\"",
            ),
            (
                b"v,n\r\n\"north\r\nsouth\",1\r\ninvalid,word\r\n",
                sqlstate::INVALID_TEXT_REPRESENTATION,
                "COPY t, line 4, column n: \"word\"",
            ),
            (
                b"v,n\n\"a\nb",
                sqlstate::BAD_COPY_FILE_FORMAT,
                "COPY t, line 3",
            ),
        ];
        for (payload, expected_state, expected_ctx) in cases {
            for chunk in [1, 2, payload.len()] {
                let err = feed_all(&header_spec, payload, chunk, &session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate, *expected_state,
                    "payload={payload:?} chunk={chunk}"
                );
                assert_eq!(
                    err.context, *expected_ctx,
                    "payload={payload:?} chunk={chunk}"
                );
            }
        }
    }

    #[test]
    fn pg19_text_delimiter_rejects_backslash_dot_lowercase_and_digits_only_in_non_csv() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let forbidden = "\\.abcdefghijklmnopqrstuvwxyz0123456789";
        for ch in forbidden.chars() {
            let text_sql = format!("COPY t FROM STDIN WITH (FORMAT text, DELIMITER '{ch}')");
            let err = parse_copy(&text_sql, cols.clone()).expect_err(&text_sql);
            assert_eq!(
                err.sqlstate,
                sqlstate::INVALID_PARAMETER_VALUE,
                "{text_sql}: {err:?}"
            );
            assert_eq!(
                err.message,
                format!("COPY delimiter cannot be \"{ch}\""),
                "{text_sql}"
            );

            // Default implicit FORMAT text must apply the same rule.
            let default_sql = format!("COPY t FROM STDIN WITH (DELIMITER '{ch}')");
            let err = parse_copy(&default_sql, cols.clone()).expect_err(&default_sql);
            assert_eq!(err.sqlstate, sqlstate::INVALID_PARAMETER_VALUE);

            // CSV mode allows all of these characters as delimiter.
            let csv_sql = format!("COPY t FROM STDIN WITH (FORMAT csv, DELIMITER '{ch}')");
            let spec = parse_copy(&csv_sql, cols.clone()).expect(&csv_sql);
            assert!(
                matches!(spec.format, CopyFormat::Csv { delimiter, .. } if delimiter == ch as u8),
                "{csv_sql}: {:?}",
                spec.format
            );
        }

        // Uppercase ASCII letters and punctuation remain allowed in FORMAT text.
        for ch in ['A', 'Z', '|', ',', ';', ':', '!'] {
            let sql = format!("COPY t FROM STDIN WITH (FORMAT text, DELIMITER '{ch}')");
            let spec = parse_copy(&sql, cols.clone()).expect(&sql);
            assert!(
                matches!(spec.format, CopyFormat::Text { delimiter, .. } if delimiter == ch as u8),
                "{sql}: {:?}",
                spec.format
            );
        }
    }

    #[test]
    fn pg19_format_option_unquoted_folds_and_quoted_uppercase_refuses_22023() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        assert!(matches!(
            parse_copy("COPY t FROM STDIN WITH (FORMAT CSV)", cols.clone())
                .unwrap()
                .format,
            CopyFormat::Csv { .. }
        ));
        assert!(matches!(
            parse_copy("COPY t FROM STDIN WITH (FORMAT TEXT)", cols.clone())
                .unwrap()
                .format,
            CopyFormat::Text { .. }
        ));
        assert_eq!(
            parse_copy("COPY t FROM STDIN WITH (FORMAT BINARY)", cols.clone())
                .unwrap()
                .format,
            CopyFormat::Binary
        );

        for quoted in ["CSV", "TEXT", "BINARY"] {
            let sql = format!("COPY t FROM STDIN WITH (FORMAT '{quoted}')");
            let err = parse_copy(&sql, cols.clone()).expect_err(&sql);
            assert_eq!(err.sqlstate, sqlstate::INVALID_PARAMETER_VALUE, "{sql}");
            assert_eq!(
                err.message,
                format!("COPY format \"{quoted}\" not recognized"),
                "{sql}"
            );
        }
    }

    #[test]
    fn pg19_r3_binary_clean_eof_at_tuple_boundary_and_truncated_or_trailing_refusals() {
        let cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::INT4,
            typmod: -1,
            not_null: false,
        }];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);
        let spec = parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", cols).unwrap();

        let mut header = BINARY_SIGNATURE.to_vec();
        header.extend_from_slice(&0u32.to_be_bytes());
        header.extend_from_slice(&0u32.to_be_bytes());

        let one_int: &[u8] = &[0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x07];
        let trailer: &[u8] = &[0xff, 0xff];

        // empty-binary-stream: HEADER alone -> COPY 0.
        for chunk in [1, 7, header.len()] {
            assert_eq!(
                feed_all(&spec, &header, chunk, &session).unwrap(),
                Vec::new(),
                "empty-binary-stream chunk={chunk}"
            );
        }

        // HEADER + non-empty extension + clean EOF -> COPY 0.
        let mut header_ext = BINARY_SIGNATURE.to_vec();
        header_ext.extend_from_slice(&0u32.to_be_bytes());
        header_ext.extend_from_slice(&4u32.to_be_bytes());
        header_ext.extend_from_slice(b"ext!");
        for chunk in [1, 7, header_ext.len()] {
            assert_eq!(
                feed_all(&spec, &header_ext, chunk, &session).unwrap(),
                Vec::new(),
                "header-ext-eof chunk={chunk}"
            );
        }

        // eof-between-rows: HEADER + ONE_INT without trailer -> COPY 1.
        let mut no_trailer = header.clone();
        no_trailer.extend_from_slice(one_int);
        let expected_one = vec![(1, vec![Some(Value::Int4(7))])];
        for chunk in [1, 7, no_trailer.len()] {
            assert_eq!(
                feed_all(&spec, &no_trailer, chunk, &session).unwrap(),
                expected_one,
                "eof-between-rows chunk={chunk}"
            );
        }

        // complete-binary: HEADER + ONE_INT + TRAILER -> COPY 1.
        let mut complete = no_trailer.clone();
        complete.extend_from_slice(trailer);
        for chunk in [1, 7, complete.len()] {
            assert_eq!(
                feed_all(&spec, &complete, chunk, &session).unwrap(),
                expected_one,
                "complete-binary chunk={chunk}"
            );
        }

        // PG19 CopyFromBinaryOneRow treats 1-byte EOF in TupleCount as clean EOF.
        let mut short_after_hdr = header.clone();
        short_after_hdr.push(0x00);
        let mut short_after_row = no_trailer;
        short_after_row.push(0xff);
        for (label, payload, want) in [
            ("short count after header", short_after_hdr, Vec::new()),
            ("short count after row", short_after_row, expected_one),
        ] {
            for chunk in [1, payload.len()] {
                assert_eq!(
                    feed_all(&spec, &payload, chunk, &session).unwrap(),
                    want,
                    "{label} chunk={chunk}"
                );
            }
        }

        // Trailing bytes after \xff\xff still fail 22P04 with PG19 message.
        let mut after_trailer = complete;
        after_trailer.push(0x00);
        for chunk in [1, after_trailer.len()] {
            let err = feed_all(&spec, &after_trailer, chunk, &session).unwrap_err();
            assert_eq!(
                err.error.sqlstate,
                sqlstate::BAD_COPY_FILE_FORMAT,
                "after-trailer chunk={chunk}"
            );
            assert_eq!(
                err.error.message, "received copy data after EOF marker",
                "after-trailer chunk={chunk}"
            );
        }
    }

    #[test]
    fn pg19_r3_header_match_refuses_empty_stream_and_supports_integer_headers() {
        let cols = vec![
            Column {
                name: "v".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
            Column {
                name: "n".into(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            },
        ];
        let rel = StubRelations {
            columns: cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let session = test_session(&rel, &path, &tz);

        // empty-match-csv and empty-match-text: 0-byte input fails 22P04 at line 1.
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER MATCH)",
            "COPY t FROM STDIN WITH (FORMAT text, HEADER MATCH)",
        ] {
            let spec = parse_copy(sql, cols.clone()).unwrap();
            for chunk in [1, 16] {
                let err = feed_all(&spec, b"", chunk, &session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "{sql} chunk={chunk}"
                );
                assert_eq!(err.context, "COPY t, line 1", "{sql} chunk={chunk}");
            }
        }

        // Text EOF marker on line 1 before header line also fails HEADER MATCH with 22P04.
        let text_match = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT text, HEADER MATCH)",
            cols.clone(),
        )
        .unwrap();
        for chunk in [1, 16] {
            let err = feed_all(&text_match, b"\\.\n", chunk, &session).unwrap_err();
            assert_eq!(err.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
            assert_eq!(err.context, "COPY t, line 1");
        }

        // HEADER true on empty stream returns COPY 0; HEADER MATCH with valid header-only returns COPY 0.
        let csv_skip = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER true)",
            cols.clone(),
        )
        .unwrap();
        assert_eq!(feed_all(&csv_skip, b"", 1, &session).unwrap(), Vec::new());
        let csv_match = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER MATCH)",
            cols.clone(),
        )
        .unwrap();
        for chunk in [1, 16] {
            assert_eq!(
                feed_all(&csv_match, b"v,n\n", chunk, &session).unwrap(),
                Vec::new()
            );
        }

        // Multi-line integer HEADER skips N lines in CSV and text (quoted strings via gram::parse;
        // unquoted NumericOnly is also exercised on Tree::Integer below).
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER '2')",
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER ' 2 ')",
        ] {
            let spec = parse_copy(sql, cols.clone()).unwrap();
            let payload = b"skip1,a\nskip2,b\n7,8\n";
            for chunk in [1, payload.len()] {
                assert_eq!(
                    feed_all(&spec, payload, chunk, &session).unwrap(),
                    vec![(3, vec![Some(Value::Int4(7)), Some(Value::Int4(8))])],
                    "{sql} chunk={chunk}"
                );
            }
            // Fewer than 2 lines before EOF succeeds with 0 rows.
            assert_eq!(
                feed_all(&spec, b"only_one_header\n", 1, &session).unwrap(),
                Vec::new()
            );
        }
        let text_skip2 =
            parse_copy("COPY t FROM STDIN WITH (FORMAT text, HEADER '2')", cols).unwrap();
        for chunk in [1, 32] {
            assert_eq!(
                feed_all(&text_skip2, b"h1\nh2\n9\t10\n", chunk, &session).unwrap(),
                vec![(3, vec![Some(Value::Int4(9)), Some(Value::Int4(10))])],
                "text HEADER '2' chunk={chunk}"
            );
        }
    }

    #[test]
    fn pg19_r3_options_sqlstates_newline_escape_and_quoted_header_negative() {
        let int_cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::INT4,
            typmod: -1,
            not_null: false,
        }];
        let text_cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];

        // binary-delimiter & binary-null -> 42601; null-newline -> 22023; quoted-header-negative -> 22023.
        let option_errors = [
            (
                "COPY t FROM STDIN WITH (FORMAT binary, DELIMITER '|')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, NULL 'NA')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                r"COPY t FROM STDIN WITH (FORMAT csv, NULL E'\n')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                r"COPY t FROM STDIN WITH (FORMAT csv, NULL E'\r')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                r"COPY t FROM STDIN WITH (FORMAT text, NULL E'\n')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                r"COPY t FROM STDIN WITH (FORMAT text, NULL E'\r')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER '-1')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER ' -1 ')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER '-2147483648')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, HEADER '-1')",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT binary, HEADER '2')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER '2.5')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER '2147483648')",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "COPY t FROM STDIN WITH (FORMAT csv, HEADER '-2147483649')",
                sqlstate::SYNTAX_ERROR,
            ),
        ];
        for (sql, expected) in option_errors {
            let err = parse_copy(sql, int_cols.clone()).expect_err(sql);
            assert_eq!(err.sqlstate, expected, "{sql}: {err:?}");
        }

        // Verify Node::Integer and Node::Float handling directly in header_option too.
        let mut tree = Tree::default();
        let neg_id = tree.push(Node::Integer(-1)).unwrap();
        let zero_id = tree.push(Node::Integer(0)).unwrap();
        let one_id = tree.push(Node::Integer(1)).unwrap();
        let two_id = tree.push(Node::Integer(2)).unwrap();
        let float_id = tree.push(Node::Float("2.5".to_owned())).unwrap();
        assert_eq!(
            header_option(&tree, Some(neg_id), 0).unwrap_err().sqlstate,
            sqlstate::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            header_option(&tree, Some(zero_id), 0).unwrap(),
            HeaderMode::None
        );
        assert_eq!(
            header_option(&tree, Some(one_id), 0).unwrap(),
            HeaderMode::Skip(NonZeroU32::MIN)
        );
        assert_eq!(
            header_option(&tree, Some(two_id), 0).unwrap(),
            HeaderMode::Skip(NonZeroU32::new(2).unwrap())
        );
        assert_eq!(
            header_option(&tree, Some(float_id), 0)
                .unwrap_err()
                .sqlstate,
            sqlstate::SYNTAX_ERROR
        );

        // FORMAT binary with HEADER '0' / '-0' is allowed (header disabled).
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT binary, HEADER '0')",
            "COPY t FROM STDIN WITH (FORMAT binary, HEADER '-0')",
        ] {
            let spec = parse_copy(sql, int_cols.clone()).expect(sql);
            assert_eq!(spec.format, CopyFormat::Binary, "{sql}");
        }

        // escape-newline: ESCAPE E'\n' and ESCAPE E'\r' are valid single-byte CSV escapes.
        let int_rel = StubRelations {
            columns: int_cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| int_rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let int_session = test_session(&int_rel, &path, &tz);

        let esc_nl_int = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, ESCAPE E'\n')",
            int_cols.clone(),
        )
        .unwrap();
        for chunk in [1, 8] {
            assert_eq!(
                feed_all(&esc_nl_int, b"7\n", chunk, &int_session).unwrap(),
                vec![(1, vec![Some(Value::Int4(7))])],
                "escape-newline int chunk={chunk}"
            );
        }

        let esc_cr_int = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, ESCAPE E'\r')",
            int_cols,
        )
        .unwrap();
        for chunk in [1, 8] {
            assert_eq!(
                feed_all(&esc_cr_int, b"7\r\n", chunk, &int_session).unwrap(),
                vec![(1, vec![Some(Value::Int4(7))])],
                "escape-cr int chunk={chunk}"
            );
        }

        // Quoted fields using \n and \r as CSV ESCAPE across 1-byte and full-buffer chunks.
        let text_rel = StubRelations {
            columns: text_cols.clone(),
        };
        let text_session = test_session(&text_rel, &path, &tz);
        let esc_nl_text = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, ESCAPE E'\n')",
            text_cols.clone(),
        )
        .unwrap();
        let nl_payload = b"\"a\n\"b\"\n\"c\nd\"\n\"e\n\n\"tail\n";
        let expected_nl = vec![
            (1, vec![Some(Value::Text("a\"b".into()))]),
            (3, vec![Some(Value::Text("c\nd".into()))]),
            (6, vec![Some(Value::Text("e\ntail".into()))]),
        ];
        for chunk in [1, 3, nl_payload.len()] {
            assert_eq!(
                feed_all(&esc_nl_text, nl_payload, chunk, &text_session).unwrap(),
                expected_nl,
                "escape-nl quoted chunk={chunk}"
            );
        }
        // Quote escaped by \n leaves quoted field unterminated at EOF -> 22P04.
        for chunk in [1, 16] {
            let err = feed_all(&esc_nl_text, b"\"a\n\"\n", chunk, &text_session).unwrap_err();
            assert_eq!(err.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
        }

        let esc_cr_text = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, ESCAPE E'\r')",
            text_cols,
        )
        .unwrap();
        let cr_payload = b"\"a\r\"b\"\r\n\"c\r\nd\"\r\n\"e\r\r\"tail\r\n";
        for chunk in [1, 3, cr_payload.len()] {
            let rows = feed_all(&esc_cr_text, cr_payload, chunk, &text_session).unwrap();
            let values: Vec<&str> = rows
                .iter()
                .map(|(_, vals)| match &vals[0] {
                    Some(Value::Text(s)) => s.as_str(),
                    other => panic!("unexpected {other:?}"),
                })
                .collect();
            assert_eq!(
                values,
                vec!["a\"b", "c\r\nd", "e\rtail"],
                "escape-cr quoted chunk={chunk}"
            );
        }
    }

    #[test]
    fn pg19_r4_quote_eol_header_skip_open_quote_short_count_eof_and_binary_default() {
        let int_cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::INT4,
            typmod: -1,
            not_null: false,
        }];
        let text_cols = vec![Column {
            name: "v".into(),
            type_oid: type_oid::TEXT,
            typmod: -1,
            not_null: false,
        }];
        let int_rel = StubRelations {
            columns: int_cols.clone(),
        };
        let text_rel = StubRelations {
            columns: text_cols.clone(),
        };
        let path = SearchPath::new(&["public"], "ada", None, |n| int_rel.namespace(n));
        let tz = crate::tz::time_zone("UTC").unwrap();
        let int_session = test_session(&int_rel, &path, &tz);
        let text_session = test_session(&text_rel, &path, &tz);

        // 1. quote-is-cr and quote-is-lf: quote state transitions before EOL handling (CopyReadLineText).
        let quote_cr = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, QUOTE E'\r')",
            text_cols.clone(),
        )
        .unwrap();
        for payload in [&b"one\rtwo"[..], &b"one\r\ntwo\r\n"[..]] {
            for chunk in [1, 3, payload.len()] {
                let err = feed_all(&quote_cr, payload, chunk, &text_session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "quote-is-cr payload={payload:?} chunk={chunk}"
                );
                assert_eq!(
                    err.error.message, "unterminated CSV quoted field",
                    "quote-is-cr payload={payload:?} chunk={chunk}"
                );
            }
        }
        // Positive PG19 control: QUOTE E'\r' with LF record terminators loads both rows.
        for chunk in [1, 16] {
            assert_eq!(
                feed_all(&quote_cr, b"one\ntwo\n", chunk, &text_session).unwrap(),
                vec![
                    (1, vec![Some(Value::Text("one".into()))]),
                    (2, vec![Some(Value::Text("two".into()))]),
                ],
                "quote-is-cr lf-records chunk={chunk}"
            );
        }

        let quote_lf = parse_copy(
            r"COPY t FROM STDIN WITH (FORMAT csv, QUOTE E'\n')",
            text_cols.clone(),
        )
        .unwrap();
        for payload in [&b"one\ntwo"[..], &b"one\ntwo\n"[..]] {
            for chunk in [1, 3, payload.len()] {
                let err = feed_all(&quote_lf, payload, chunk, &text_session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "quote-is-lf payload={payload:?} chunk={chunk}"
                );
                assert_eq!(
                    err.error.message, "unterminated CSV quoted field",
                    "quote-is-lf payload={payload:?} chunk={chunk}"
                );
            }
        }
        // Positive PG19 control: QUOTE E'\n' with CRLF or CR record terminators loads both rows.
        for payload in [&b"one\r\ntwo\r\n"[..], &b"one\rtwo\r"[..]] {
            for chunk in [1, 3, payload.len()] {
                assert_eq!(
                    feed_all(&quote_lf, payload, chunk, &text_session).unwrap(),
                    vec![
                        (1, vec![Some(Value::Text("one".into()))]),
                        (2, vec![Some(Value::Text("two".into()))]),
                    ],
                    "quote-is-lf non-lf-records payload={payload:?} chunk={chunk}"
                );
            }
        }

        // 2. header-skip-open-quote: HEADER true / HEADER N skips raw line without rejecting
        //    unterminated quotes at EOF, while HEADER MATCH and data rows still fail 22P04.
        let hdr_true = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER true)",
            int_cols.clone(),
        )
        .unwrap();
        for payload in [
            &b"\"unclosed"[..],
            &b"heading \"draft"[..],
            &b"heading \"draft\nmore"[..],
        ] {
            for chunk in [1, payload.len()] {
                assert_eq!(
                    feed_all(&hdr_true, payload, chunk, &int_session).unwrap(),
                    Vec::new(),
                    "header-skip-open-quote payload={payload:?} chunk={chunk}"
                );
            }
        }
        // Skipped header with invalid UTF-8 still fails 22021.
        for chunk in [1, 32] {
            let err = feed_all(&hdr_true, b"heading \"draft\xff", chunk, &int_session).unwrap_err();
            assert_eq!(
                err.error.sqlstate,
                sqlstate::CHARACTER_NOT_IN_REPERTOIRE,
                "header-skip-open-quote invalid utf8 chunk={chunk}"
            );
        }
        // Data row after valid skipped header with unclosed quote still fails 22P04 at line 2.
        for chunk in [1, 16] {
            let err = feed_all(&hdr_true, b"h1\n\"unclosed", chunk, &int_session).unwrap_err();
            assert_eq!(err.error.sqlstate, sqlstate::BAD_COPY_FILE_FORMAT);
            assert_eq!(err.error.message, "unterminated CSV quoted field");
            assert_eq!(err.context, "COPY t, line 2");
        }
        let hdr_two = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER '2')",
            int_cols.clone(),
        )
        .unwrap();
        for payload in [&b"h1\nh2 \"draft"[..], &b"h1 \"open"[..]] {
            for chunk in [1, payload.len()] {
                assert_eq!(
                    feed_all(&hdr_two, payload, chunk, &int_session).unwrap(),
                    Vec::new(),
                    "header-two-open-quote payload={payload:?} chunk={chunk}"
                );
            }
        }
        // Physical line tracking across embedded header newlines stays exact.
        for chunk in [1, 32] {
            let err = feed_all(
                &hdr_two,
                b"header\n\"two\nlines\"\nbad\n",
                chunk,
                &int_session,
            )
            .unwrap_err();
            assert_eq!(err.error.sqlstate, sqlstate::INVALID_TEXT_REPRESENTATION);
            assert_eq!(err.context, "COPY t, line 4, column v: \"bad\"");
        }
        // HEADER MATCH with unclosed quote still fails 22P04.
        let hdr_match = parse_copy(
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER MATCH)",
            int_cols.clone(),
        )
        .unwrap();
        for payload in [&b"\"unclosed"[..], &b"heading \"draft"[..]] {
            for chunk in [1, payload.len()] {
                let err = feed_all(&hdr_match, payload, chunk, &int_session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "header-match-open-quote payload={payload:?} chunk={chunk}"
                );
                assert_eq!(err.error.message, "unterminated CSV quoted field");
                assert_eq!(err.context, "COPY t, line 1");
            }
        }

        // 3. short-count-at-eof: 1-byte EOF at binary TupleCount returns clean End and consumes the byte.
        let bin_spec =
            parse_copy("COPY t FROM STDIN WITH (FORMAT binary)", int_cols.clone()).unwrap();
        let mut header = BINARY_SIGNATURE.to_vec();
        header.extend_from_slice(&0u32.to_be_bytes());
        header.extend_from_slice(&0u32.to_be_bytes());
        let one_int: &[u8] = &[0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x07];
        let trailer: &[u8] = &[0xff, 0xff];

        let mut short_after_row = header.clone();
        short_after_row.extend_from_slice(one_int);
        short_after_row.push(0xff);
        for chunk in [1, 7, short_after_row.len()] {
            assert_eq!(
                feed_all(&bin_spec, &short_after_row, chunk, &int_session).unwrap(),
                vec![(1, vec![Some(Value::Int4(7))])],
                "short-count-at-eof after row chunk={chunk}"
            );
        }
        let mut short_after_hdr = header.clone();
        short_after_hdr.push(0x00);
        for chunk in [1, short_after_hdr.len()] {
            assert_eq!(
                feed_all(&bin_spec, &short_after_hdr, chunk, &int_session).unwrap(),
                Vec::new(),
                "short-count-at-eof after header chunk={chunk}"
            );
        }
        // Verify trailing 1 byte is consumed so buffered_bytes() drops to 0 on Event::End.
        let mut reader = bin_spec.reader();
        reader.push(&short_after_row);
        assert!(matches!(
            reader.next_row(&bin_spec, &int_session, false).unwrap(),
            Event::Row { number: 1, .. }
        ));
        assert_eq!(reader.buffered_bytes(), 1);
        assert_eq!(
            reader.next_row(&bin_spec, &int_session, true).unwrap(),
            Event::End
        );
        assert_eq!(reader.buffered_bytes(), 0);

        // Strictly truncated header, field length, field value, and byte after trailer stay 22P04.
        let incomplete_header = header[..14].to_vec();
        let mut incomplete_field_len = header.clone();
        incomplete_field_len.extend_from_slice(&one_int[..5]);
        let mut incomplete_field_val = header.clone();
        incomplete_field_val.extend_from_slice(&one_int[..one_int.len() - 1]);
        let mut byte_after_trailer = header;
        byte_after_trailer.extend_from_slice(one_int);
        byte_after_trailer.extend_from_slice(trailer);
        byte_after_trailer.push(b'a');
        for (label, payload) in [
            ("incomplete-header", incomplete_header),
            ("incomplete-field-length", incomplete_field_len),
            ("incomplete-field-value", incomplete_field_val),
            ("byte-after-trailer", byte_after_trailer),
        ] {
            for chunk in [1, payload.len()] {
                let err = feed_all(&bin_spec, &payload, chunk, &int_session).unwrap_err();
                assert_eq!(
                    err.error.sqlstate,
                    sqlstate::BAD_COPY_FILE_FORMAT,
                    "{label} chunk={chunk}"
                );
            }
        }

        // 4. binary-default-option: FORMAT binary + DEFAULT returns 42601 in any option order,
        //    while non-binary DEFAULT keeps returning 0A000.
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT binary, DEFAULT 'D')",
            "COPY t FROM STDIN WITH (DEFAULT 'D', FORMAT binary)",
            "COPY t FROM STDIN WITH (FORMAT binary, QUOTE '\"', DEFAULT 'D')",
        ] {
            let err = parse_copy(sql, int_cols.clone()).expect_err(sql);
            assert_eq!(err.sqlstate, sqlstate::SYNTAX_ERROR, "{sql}: {err:?}");
            assert_eq!(
                err.message, "cannot specify DEFAULT in BINARY mode",
                "{sql}"
            );
        }
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT csv, DEFAULT 'D')",
            "COPY t FROM STDIN WITH (FORMAT text, DEFAULT 'D')",
            "COPY t FROM STDIN WITH (FORMAT csv, FORCE_NULL 'v', DEFAULT 'D')",
        ] {
            let err = parse_copy(sql, text_cols.clone()).expect_err(sql);
            assert_eq!(
                err.sqlstate,
                sqlstate::FEATURE_NOT_SUPPORTED,
                "{sql}: {err:?}"
            );
        }
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT csv, DEFAULT 'a', DEFAULT 'b')",
            "COPY t FROM STDIN WITH (FORMAT csv, DEFAULT)",
        ] {
            let err = parse_copy(sql, text_cols.clone()).expect_err(sql);
            assert_eq!(err.sqlstate, sqlstate::SYNTAX_ERROR, "{sql}: {err:?}");
        }
    }
}
