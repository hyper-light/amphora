//! The DER subset X.509 SVIDs need (ITU-T X.690 §8 and §10; RFC 5280 §4.1): definite lengths
//! only, read flat (no recursion: each nested structure is a new reader over its contents).

use hyper_tls::pki_types::CertificateDer;

use super::IdentityError;

pub(super) const BOOLEAN: u8 = 0x01;
pub(super) const INTEGER: u8 = 0x02;
pub(super) const BIT_STRING: u8 = 0x03;
pub(super) const OCTET_STRING: u8 = 0x04;
pub(super) const UTF8_STRING: u8 = 0x0C;
pub(super) const UTC_TIME: u8 = 0x17;
pub(super) const GENERALIZED_TIME: u8 = 0x18;
pub(super) const SEQUENCE: u8 = 0x30;
pub(super) const SET: u8 = 0x31;
/// `[0] EXPLICIT`: the TBSCertificate's version.
pub(super) const VERSION: u8 = 0xA0;
/// `[3] EXPLICIT`: the TBSCertificate's extensions.
pub(super) const EXTENSIONS: u8 = 0xA3;
/// GeneralName `uniformResourceIdentifier [6] IMPLICIT IA5String` (RFC 5280 §4.2.1.6).
pub(super) const URI_NAME: u8 = 0x86;
/// Every GeneralName's tag (RFC 5280 §4.2.1.6): otherName `[0]`, rfc822Name `[1]`, dNSName `[2]`,
/// x400Address `[3]`, directoryName `[4]`, ediPartyName `[5]`, uniformResourceIdentifier `[6]`,
/// iPAddress `[7]`, registeredID `[8]`.
const GENERAL_NAME_TAGS: [u8; 9] = [0xA0, 0x81, 0x82, 0xA3, 0xA4, 0xA5, URI_NAME, 0x87, 0x88];
const OBJECT_IDENTIFIER: u8 = 0x06;
/// TBSCertificate's `issuerUniqueID [1] IMPLICIT` and `subjectUniqueID [2] IMPLICIT`.
const ISSUER_UNIQUE_ID: u8 = 0x81;
const SUBJECT_UNIQUE_ID: u8 = 0x82;
/// The fields a TBSCertificate may carry after its subjectPublicKeyInfo, each at most once and in
/// this order (RFC 5280 §4.1).
const TBS_TAIL: [u8; 3] = [ISSUER_UNIQUE_ID, SUBJECT_UNIQUE_ID, EXTENSIONS];
/// X.690 §8.1.2.4: a tag octet whose number bits are all set announces the high-tag-number form.
const HIGH_TAG_NUMBER: u8 = 0x1F;
/// DER's only encoding of BOOLEAN TRUE (X.690 §11.1); FALSE, the `critical` DEFAULT, is omitted.
const DER_TRUE: &[u8] = &[0xFF];
/// RFC 5280 §4.1.2.5: validity dates through 2049 are UTCTime, so a GeneralizedTime starts here.
const FIRST_GENERALIZED_YEAR: u64 = 2_050;

/// id-ce-subjectAltName (2.5.29.17), as its DER OBJECT IDENTIFIER.
pub(super) const OID_SUBJECT_ALT_NAME: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x11];

/// A certificate travels in TLS 1.3's `opaque cert_data<1..2^24-1>` (RFC 8446 §4.4.2), so no
/// certificate's length needs more than three length octets.
const MAX_LENGTH_OCTETS: usize = 3;

/// Appends one TLV: `tag`, the definite length of `contents` (minimal, X.690 §10.1), `contents`.
/// A length beyond three octets is refused with nothing appended.
pub(super) fn push_tlv(out: &mut Vec<u8>, tag: u8, contents: &[u8]) -> Result<(), IdentityError> {
    let len = contents.len();
    let octets = len.to_be_bytes();
    let leading = octets.iter().take_while(|octet| **octet == 0).count();
    let significant = octets.get(leading..).ok_or(IdentityError::Der)?;
    if significant.len() > MAX_LENGTH_OCTETS {
        return Err(IdentityError::Der);
    }
    let count = u8::try_from(significant.len()).map_err(|_| IdentityError::Der)?;
    out.push(tag);
    if let Ok(short) = u8::try_from(len)
        && short < 0x80
    {
        out.push(short);
    } else {
        out.push(0x80 | count);
        out.extend_from_slice(significant);
    }
    out.extend_from_slice(contents);
    Ok(())
}

/// One TLV as a new buffer.
pub(super) fn tlv(tag: u8, contents: &[u8]) -> Result<Vec<u8>, IdentityError> {
    let mut out = Vec::with_capacity(contents.len().saturating_add(1 + 1 + MAX_LENGTH_OCTETS));
    push_tlv(&mut out, tag, contents)?;
    Ok(out)
}

/// A cursor over consecutive TLVs.
pub(super) struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(super) const fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    /// The next TLV's tag, its contents, and the whole TLV's bytes.
    pub(super) fn read(&mut self) -> Result<(u8, &'a [u8], &'a [u8]), IdentityError> {
        let start = self.rest;
        let (&tag, after_tag) = start.split_first().ok_or(IdentityError::Der)?;
        if tag & HIGH_TAG_NUMBER == HIGH_TAG_NUMBER {
            return Err(IdentityError::Der);
        }
        let (&first, mut after_len) = after_tag.split_first().ok_or(IdentityError::Der)?;
        let len = if first < 0x80 {
            usize::from(first)
        } else {
            let count = usize::from(first & 0x7F);
            if count == 0 || count > MAX_LENGTH_OCTETS {
                return Err(IdentityError::Der);
            }
            let (octets, rest) = after_len
                .split_at_checked(count)
                .ok_or(IdentityError::Der)?;
            if octets.first() == Some(&0) {
                return Err(IdentityError::Der);
            }
            let mut len = 0_usize;
            for octet in octets {
                len = len
                    .checked_mul(256)
                    .and_then(|len| len.checked_add(usize::from(*octet)))
                    .ok_or(IdentityError::Der)?;
            }
            if len < 0x80 {
                return Err(IdentityError::Der);
            }
            after_len = rest;
            len
        };
        let (contents, rest) = after_len.split_at_checked(len).ok_or(IdentityError::Der)?;
        let whole_len = start
            .len()
            .checked_sub(rest.len())
            .ok_or(IdentityError::Der)?;
        let whole = start.get(..whole_len).ok_or(IdentityError::Der)?;
        self.rest = rest;
        Ok((tag, contents, whole))
    }

    /// The next TLV's contents, refusing any other tag.
    pub(super) fn expect(&mut self, tag: u8) -> Result<&'a [u8], IdentityError> {
        match self.read()? {
            (found, contents, _) if found == tag => Ok(contents),
            _ => Err(IdentityError::Der),
        }
    }

    /// Refuses anything left: every structure read here ends where its last field does.
    fn finish(&self) -> Result<(), IdentityError> {
        if self.is_empty() {
            Ok(())
        } else {
            Err(IdentityError::Der)
        }
    }
}

/// The contents of `bytes`, which must be exactly one TLV tagged `tag`.
fn only(bytes: &[u8], tag: u8) -> Result<&[u8], IdentityError> {
    let mut reader = Reader::new(bytes);
    let contents = reader.expect(tag)?;
    reader.finish()?;
    Ok(contents)
}

/// Concatenated DER certificates (the Workload API's `x509_svid` and `bundle` fields) split into
/// one `CertificateDer` each; anything but whole SEQUENCEs is refused.
pub(super) fn split_certificates(
    bytes: &[u8],
) -> Result<Vec<CertificateDer<'static>>, IdentityError> {
    let mut reader = Reader::new(bytes);
    let mut certificates = Vec::new();
    while !reader.is_empty() {
        match reader.read()? {
            (SEQUENCE, _, whole) => certificates.push(CertificateDer::from(whole.to_vec())),
            _ => return Err(IdentityError::Der),
        }
    }
    Ok(certificates)
}

/// The fields of a certificate's TBSCertificate this module reads.
struct Tbs<'a> {
    validity: &'a [u8],
    extensions: Option<&'a [u8]>,
}

/// `Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }` (RFC 5280
/// §4.1), with nothing after any of its parts.
fn tbs(certificate: &[u8]) -> Result<Tbs<'_>, IdentityError> {
    let mut outer = Reader::new(only(certificate, SEQUENCE)?);
    let mut fields = Reader::new(outer.expect(SEQUENCE)?);
    outer.expect(SEQUENCE)?;
    outer.expect(BIT_STRING)?;
    outer.finish()?;
    let (mut tag, _, _) = fields.read()?;
    if tag == VERSION {
        (tag, _, _) = fields.read()?;
    }
    if tag != INTEGER {
        return Err(IdentityError::Der);
    }
    fields.expect(SEQUENCE)?;
    fields.expect(SEQUENCE)?;
    let validity = fields.expect(SEQUENCE)?;
    fields.expect(SEQUENCE)?;
    fields.expect(SEQUENCE)?;
    let mut extensions = None;
    let mut tail: &[u8] = &TBS_TAIL;
    while !fields.is_empty() {
        let (tag, contents, _) = fields.read()?;
        let at = tail
            .iter()
            .position(|allowed| *allowed == tag)
            .ok_or(IdentityError::Der)?;
        tail = tail
            .get(at.checked_add(1).ok_or(IdentityError::Der)?..)
            .ok_or(IdentityError::Der)?;
        if tag == EXTENSIONS {
            extensions = Some(only(contents, SEQUENCE)?);
        }
    }
    Ok(Tbs {
        validity,
        extensions,
    })
}

/// `Extension ::= SEQUENCE { extnID, critical BOOLEAN DEFAULT FALSE, extnValue OCTET STRING }`
/// (RFC 5280 §4.1): the extnID's whole TLV and the extnValue's contents.
fn extension(bytes: &[u8]) -> Result<(&[u8], &[u8]), IdentityError> {
    let mut fields = Reader::new(bytes);
    let (tag, _, oid) = fields.read()?;
    if tag != OBJECT_IDENTIFIER {
        return Err(IdentityError::Der);
    }
    let (mut tag, mut value, _) = fields.read()?;
    if tag == BOOLEAN {
        if value != DER_TRUE {
            return Err(IdentityError::Der);
        }
        (tag, value, _) = fields.read()?;
    }
    if tag != OCTET_STRING {
        return Err(IdentityError::Der);
    }
    fields.finish()?;
    Ok((oid, value))
}

/// The one URI SAN of an X.509 SVID (X509-SVID standard §2: exactly one URI SAN). Other SAN types
/// are allowed beside it; a second URI or a second SAN extension is refused, and the extension's
/// value is exactly one GeneralNames holding only GeneralName tags.
pub(super) fn single_uri_san(certificate: &[u8]) -> Result<&str, IdentityError> {
    let mut extensions = Reader::new(tbs(certificate)?.extensions.unwrap_or_default());
    let mut uris = 0_usize;
    let mut found = None;
    let mut san_extensions = 0_usize;
    while !extensions.is_empty() {
        let (oid, value) = extension(extensions.expect(SEQUENCE)?)?;
        if oid != OID_SUBJECT_ALT_NAME {
            continue;
        }
        san_extensions = san_extensions.checked_add(1).ok_or(IdentityError::Der)?;
        let mut names = Reader::new(only(value, SEQUENCE)?);
        while !names.is_empty() {
            let (tag, name, _) = names.read()?;
            if !GENERAL_NAME_TAGS.contains(&tag) {
                return Err(IdentityError::Der);
            }
            if tag == URI_NAME {
                uris = uris.checked_add(1).ok_or(IdentityError::Der)?;
                found = Some(name);
            }
        }
    }
    match (san_extensions, uris, found) {
        (1, 1, Some(name)) => std::str::from_utf8(name).map_err(|_| IdentityError::Der),
        (0 | 1, found, _) => Err(IdentityError::UriSanCount { found }),
        _ => Err(IdentityError::Der),
    }
}

/// A certificate's validity window as Unix seconds, both ends inclusive (RFC 5280 §4.1.2.5).
pub(super) fn validity_secs(certificate: &[u8]) -> Result<(u64, u64), IdentityError> {
    let mut validity = Reader::new(tbs(certificate)?.validity);
    let (tag, not_before, _) = validity.read()?;
    let not_before = parse_time(tag, not_before)?;
    let (tag, not_after, _) = validity.read()?;
    validity.finish()?;
    Ok((not_before, parse_time(tag, not_after)?))
}

const SECS_PER_DAY: u64 = 86_400;
/// Days from 0000-03-01 to 1970-01-01 in the proleptic Gregorian calendar (Hinnant,
/// "chrono-Compatible Low-Level Date Algorithms", `days_from_civil`).
const EPOCH_SHIFT_DAYS: u64 = 719_468;
const DAYS_PER_ERA: u64 = 146_097;

fn time(value: Option<u64>) -> Result<u64, IdentityError> {
    value.ok_or(IdentityError::TimeOutOfRange)
}

/// The proleptic Gregorian date of Unix day `days` (Hinnant's `civil_from_days`).
fn civil_from_days(days: u64) -> Result<(u64, u64, u64), IdentityError> {
    let z = time(days.checked_add(EPOCH_SHIFT_DAYS))?;
    let era = time(z.checked_div(DAYS_PER_ERA))?;
    let doe = time(z.checked_sub(time(era.checked_mul(DAYS_PER_ERA))?))?;
    let yoe = time(
        doe.checked_sub(time(doe.checked_div(1_460))?)
            .and_then(|v| v.checked_add(doe.checked_div(36_524)?))
            .and_then(|v| v.checked_sub(doe.checked_div(146_096)?))
            .and_then(|v| v.checked_div(365)),
    )?;
    let doy = time(
        yoe.checked_mul(365)
            .and_then(|v| v.checked_add(yoe.checked_div(4)?))
            .and_then(|v| v.checked_sub(yoe.checked_div(100)?))
            .and_then(|v| doe.checked_sub(v)),
    )?;
    let mp = time(
        doy.checked_mul(5)
            .and_then(|v| v.checked_add(2))
            .and_then(|v| v.checked_div(153)),
    )?;
    let day = time(
        mp.checked_mul(153)
            .and_then(|v| v.checked_add(2))
            .and_then(|v| v.checked_div(5))
            .and_then(|v| doy.checked_sub(v))
            .and_then(|v| v.checked_add(1)),
    )?;
    let month = time(if mp < 10 {
        mp.checked_add(3)
    } else {
        mp.checked_sub(9)
    })?;
    let year = time(
        yoe.checked_add(time(era.checked_mul(400))?)
            .and_then(|v| v.checked_add(u64::from(month <= 2))),
    )?;
    Ok((year, month, day))
}

/// Unix day of a proleptic Gregorian date (Hinnant's `days_from_civil`); dates before 1970 are
/// refused.
fn days_from_civil(year: u64, month: u64, day: u64) -> Result<u64, IdentityError> {
    let year = time(year.checked_sub(u64::from(month <= 2)))?;
    let era = time(year.checked_div(400))?;
    let yoe = time(year.checked_sub(time(era.checked_mul(400))?))?;
    let shifted_month = time(if month > 2 {
        month.checked_sub(3)
    } else {
        month.checked_add(9)
    })?;
    let doy = time(
        shifted_month
            .checked_mul(153)
            .and_then(|v| v.checked_add(2))
            .and_then(|v| v.checked_div(5))
            .and_then(|v| v.checked_add(day))
            .and_then(|v| v.checked_sub(1)),
    )?;
    let doe = time(
        yoe.checked_mul(365)
            .and_then(|v| v.checked_add(yoe.checked_div(4)?))
            .and_then(|v| v.checked_sub(yoe.checked_div(100)?))
            .and_then(|v| v.checked_add(doy)),
    )?;
    time(
        era.checked_mul(DAYS_PER_ERA)
            .and_then(|v| v.checked_add(doe))
            .and_then(|v| v.checked_sub(EPOCH_SHIFT_DAYS)),
    )
}

fn push_digits(out: &mut Vec<u8>, value: u64, width: u32) -> Result<(), IdentityError> {
    for place in (0..width).rev() {
        let digit = time(
            10_u64
                .checked_pow(place)
                .and_then(|power| value.checked_div(power))
                .and_then(|v| v.checked_rem(10)),
        )?;
        let digit = u8::try_from(digit).map_err(|_| IdentityError::TimeOutOfRange)?;
        out.push(
            b'0'.checked_add(digit)
                .ok_or(IdentityError::TimeOutOfRange)?,
        );
    }
    Ok(())
}

/// The X.509 Time for Unix second `secs`: UTCTime through 2049, GeneralizedTime from 2050
/// (RFC 5280 §4.1.2.5), always in Zulu with seconds.
pub(super) fn encode_time(secs: u64) -> Result<Vec<u8>, IdentityError> {
    let days = time(secs.checked_div(SECS_PER_DAY))?;
    let of_day = time(secs.checked_rem(SECS_PER_DAY))?;
    let (year, month, day) = civil_from_days(days)?;
    if year > 9_999 {
        return Err(IdentityError::TimeOutOfRange);
    }
    let mut text = Vec::with_capacity(15);
    let tag = if year < 2_050 {
        push_digits(&mut text, time(year.checked_rem(100))?, 2)?;
        UTC_TIME
    } else {
        push_digits(&mut text, year, 4)?;
        GENERALIZED_TIME
    };
    push_digits(&mut text, month, 2)?;
    push_digits(&mut text, day, 2)?;
    push_digits(&mut text, time(of_day.checked_div(3_600))?, 2)?;
    push_digits(
        &mut text,
        time(of_day.checked_rem(3_600).and_then(|s| s.checked_div(60)))?,
        2,
    )?;
    push_digits(&mut text, time(of_day.checked_rem(60))?, 2)?;
    text.push(b'Z');
    tlv(tag, &text)
}

fn read_digits(text: &[u8]) -> Result<u64, IdentityError> {
    let mut value = 0_u64;
    for byte in text {
        if !byte.is_ascii_digit() {
            return Err(IdentityError::Der);
        }
        value = time(
            value
                .checked_mul(10)
                .and_then(|v| v.checked_add(u64::from(byte.checked_sub(b'0')?))),
        )?;
    }
    Ok(value)
}

/// A UTCTime (`YYMMDDHHMMSSZ`, 1950 to 2049) or GeneralizedTime (`YYYYMMDDHHMMSSZ`, from 2050)
/// naming a real calendar date, as Unix seconds: the forms RFC 5280 §4.1.2.5 allows.
fn parse_time(tag: u8, text: &[u8]) -> Result<u64, IdentityError> {
    let (year, rest) = match (tag, text.len()) {
        (UTC_TIME, 13) => {
            let (yy, rest) = text.split_at_checked(2).ok_or(IdentityError::Der)?;
            let yy = read_digits(yy)?;
            let century: u64 = if yy < 50 { 2_000 } else { 1_900 };
            (time(century.checked_add(yy))?, rest)
        }
        (GENERALIZED_TIME, 15) => {
            let (yyyy, rest) = text.split_at_checked(4).ok_or(IdentityError::Der)?;
            let year = read_digits(yyyy)?;
            if year < FIRST_GENERALIZED_YEAR {
                return Err(IdentityError::Der);
            }
            (year, rest)
        }
        _ => return Err(IdentityError::Der),
    };
    let (body, zulu) = rest.split_at_checked(10).ok_or(IdentityError::Der)?;
    if zulu != b"Z" {
        return Err(IdentityError::Der);
    }
    let field = |at: usize| -> Result<u64, IdentityError> {
        read_digits(
            body.get(at..at.checked_add(2).ok_or(IdentityError::Der)?)
                .ok_or(IdentityError::Der)?,
        )
    };
    let (month, day, hour, minute, second) =
        (field(0)?, field(2)?, field(4)?, field(6)?, field(8)?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return Err(IdentityError::Der);
    }
    let days = days_from_civil(year, month, day)?;
    if civil_from_days(days)? != (year, month, day) {
        return Err(IdentityError::Der);
    }
    time(
        days.checked_mul(SECS_PER_DAY)
            .and_then(|v| v.checked_add(hour.checked_mul(3_600)?))
            .and_then(|v| v.checked_add(minute.checked_mul(60)?))
            .and_then(|v| v.checked_add(second)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Encoding then parsing a time returns it, on both sides of the UTCTime/GeneralizedTime
    /// switch and at leap days (an independent oracle: dates worked by hand).
    #[test]
    fn times_round_trip_and_match_hand_worked_dates() {
        for (secs, text) in [
            (0_u64, &b"700101000000Z"[..]),
            (951_782_400, b"000229000000Z"),
            (1_780_000_000, b"260528202640Z"),
            (2_524_607_999, b"491231235959Z"),
            (2_524_608_000, b"20500101000000Z"),
        ] {
            let encoded = encode_time(secs).unwrap();
            let mut reader = Reader::new(&encoded);
            let (tag, contents, _) = reader.read().unwrap();
            assert_eq!(contents, text);
            assert_eq!(parse_time(tag, contents).unwrap(), secs);
        }
    }

    #[test]
    fn reader_refuses_non_minimal_and_truncated_lengths() {
        assert_eq!(
            Reader::new(&[0x30, 0x81, 0x05, 0, 0, 0, 0, 0])
                .read()
                .map(|r| r.0),
            Err(IdentityError::Der)
        );
        assert_eq!(
            Reader::new(&[0x30, 0x80]).read().map(|r| r.0),
            Err(IdentityError::Der)
        );
        assert_eq!(
            Reader::new(&[0x30, 0x03, 0x02]).read().map(|r| r.0),
            Err(IdentityError::Der)
        );
        assert_eq!(
            Reader::new(&[0x30, 0x84, 1, 0, 0, 0]).read().map(|r| r.0),
            Err(IdentityError::Der)
        );
        let long = tlv(OCTET_STRING, &[7; 300]).unwrap();
        assert_eq!(long.get(..4), Some(&[OCTET_STRING, 0x82, 0x01, 0x2C][..]));
        assert_eq!(Reader::new(&long).read().unwrap().1.len(), 300);
    }

    /// X.690 §8.1.2.4: a tag number of 31 or more takes the high-tag-number form, which no X.509
    /// SVID field uses; reading it as a one-octet tag would misframe everything after it.
    #[test]
    fn reader_refuses_the_high_tag_number_form() {
        assert_eq!(
            Reader::new(&[0x9F, 0x1F, 0x00]).read().map(|r| r.0),
            Err(IdentityError::Der)
        );
        assert_eq!(
            Reader::new(&[0x1F, 0x01, 0x00]).read().map(|r| r.0),
            Err(IdentityError::Der)
        );
    }

    /// A length needing four octets is refused before anything is written.
    #[test]
    fn push_tlv_refuses_an_oversized_length_without_writing() {
        let mut out = vec![1, 2];
        assert_eq!(
            push_tlv(&mut out, OCTET_STRING, &vec![0; 1 << 24]),
            Err(IdentityError::Der)
        );
        assert_eq!(out, [1, 2]);
    }

    /// A certificate shell (unsigned) whose extensions are `extensions` (each a whole Extension),
    /// wrapped in `blocks` `[3]` blocks: enough for `tbs` to walk.
    fn certificate(extensions: &[Vec<u8>], blocks: usize) -> Vec<u8> {
        let list = tlv(SEQUENCE, &extensions.concat()).unwrap();
        let mut validity = encode_time(0).unwrap();
        validity.extend(encode_time(1).unwrap());
        let mut tbs = tlv(VERSION, &tlv(INTEGER, &[2]).unwrap()).unwrap();
        tbs.extend(tlv(INTEGER, &[1]).unwrap());
        for _ in 0..2 {
            tbs.extend(tlv(SEQUENCE, &[]).unwrap());
        }
        tbs.extend(tlv(SEQUENCE, &validity).unwrap());
        for _ in 0..2 {
            tbs.extend(tlv(SEQUENCE, &[]).unwrap());
        }
        for _ in 0..blocks {
            tbs.extend(tlv(EXTENSIONS, &list).unwrap());
        }
        let mut certificate = tlv(SEQUENCE, &tbs).unwrap();
        certificate.extend(tlv(SEQUENCE, &[]).unwrap());
        certificate.extend(tlv(BIT_STRING, &[0]).unwrap());
        tlv(SEQUENCE, &certificate).unwrap()
    }

    fn san(critical: &[u8], value: &[u8]) -> Vec<u8> {
        let mut extension = OID_SUBJECT_ALT_NAME.to_vec();
        extension.extend_from_slice(critical);
        push_tlv(&mut extension, OCTET_STRING, value).unwrap();
        tlv(SEQUENCE, &extension).unwrap()
    }

    const LOG: &[u8] = b"spiffe://amphora.test/cell/1/role/log/node/1";
    const GATEWAY: &[u8] = b"spiffe://amphora.test/cell/1/role/gateway/node/1";

    /// RFC 5280 §4.2.1.6 and X.690 §8.1.2.4 at the parser itself: one GeneralNames and nothing
    /// after it, only the nine GeneralName tags, a critical flag only as DER's TRUE, and one `[3]`
    /// block. Each smuggling shape is refused; the well-formed control yields its URI.
    #[test]
    fn san_smuggling_shapes_are_malformed_der() {
        let log = tlv(URI_NAME, LOG).unwrap();
        let gateway = tlv(URI_NAME, GATEWAY).unwrap();
        let one = tlv(SEQUENCE, &gateway).unwrap();
        assert_eq!(
            single_uri_san(&certificate(&[san(&[], &one)], 1)),
            Ok(std::str::from_utf8(GATEWAY).unwrap())
        );
        assert_eq!(
            single_uri_san(&certificate(&[san(&[BOOLEAN, 1, 0xFF], &one)], 1)),
            Ok(std::str::from_utf8(GATEWAY).unwrap())
        );

        let mut trailing = tlv(SEQUENCE, &log).unwrap();
        trailing.extend(tlv(SEQUENCE, &gateway).unwrap());
        let mut hidden = vec![0xAA; 30];
        hidden.extend(&log);
        hidden.extend([OCTET_STRING, u8::try_from(gateway.len()).unwrap()]);
        let mut names = vec![0x9F, 0x1F, u8::try_from(hidden.len()).unwrap()];
        names.extend(&hidden);
        names.extend(&gateway);
        let polyglot = tlv(SEQUENCE, &names).unwrap();
        let mut foreign = tlv(OCTET_STRING, &[]).unwrap();
        foreign.extend(&gateway);
        let foreign = tlv(SEQUENCE, &foreign).unwrap();
        for (case, certificate) in [
            (
                "trailing GeneralNames",
                certificate(&[san(&[], &trailing)], 1),
            ),
            ("high-tag polyglot", certificate(&[san(&[], &polyglot)], 1)),
            (
                "foreign GeneralName tag",
                certificate(&[san(&[], &foreign)], 1),
            ),
            (
                "critical FALSE spelled out",
                certificate(&[san(&[BOOLEAN, 1, 0x00], &one)], 1),
            ),
            (
                "critical as a non-DER TRUE",
                certificate(&[san(&[BOOLEAN, 1, 0x01], &one)], 1),
            ),
            (
                "a second [3] block",
                certificate(&[san(&[], &tlv(SEQUENCE, &log).unwrap())], 2),
            ),
        ] {
            assert_eq!(
                single_uri_san(&certificate),
                Err(IdentityError::Der),
                "{case}"
            );
        }
    }

    /// RFC 5280 §4.1.2.5: a time names a real calendar date, and dates through 2049 are UTCTime.
    #[test]
    fn times_that_name_no_date_or_misuse_generalized_time_are_refused() {
        assert_eq!(
            parse_time(UTC_TIME, b"260231000000Z"),
            Err(IdentityError::Der)
        );
        assert_eq!(
            parse_time(UTC_TIME, b"250229000000Z"),
            Err(IdentityError::Der)
        );
        assert_eq!(
            parse_time(GENERALIZED_TIME, b"20260528202640Z"),
            Err(IdentityError::Der)
        );
        assert_eq!(parse_time(UTC_TIME, b"240229000000Z"), Ok(1_709_164_800));
        assert_eq!(
            parse_time(GENERALIZED_TIME, b"20500101000000Z"),
            Ok(2_524_608_000)
        );
    }
}
