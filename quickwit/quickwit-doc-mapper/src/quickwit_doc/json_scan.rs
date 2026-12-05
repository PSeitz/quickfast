// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Low-level JSON string scanning/unescaping and number parsing helpers for [`super::parse`].

use serde::de::Error;

use super::{TAG_F64, TAG_I64, TAG_U64};

/// Scans forward from `pos` until a `"`, `\`, or ASCII control byte (`< 0x20`).
#[inline]
pub(super) fn scan_string_stop(bytes: &[u8], mut pos: usize) -> usize {
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::{
            vceqq_u8, vcltq_u8, vdupq_n_u8, vget_lane_u64, vld1q_u8, vorrq_u8, vreinterpret_u64_u8,
            vreinterpretq_u16_u8, vshrn_n_u16,
        };
        // SAFETY: aarch64 always supports NEON; we check `pos + 16 <= bytes.len()`.
        unsafe {
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let ctrl = vdupq_n_u8(0x20);
            while pos + 16 <= bytes.len() {
                let chunk = vld1q_u8(bytes.as_ptr().add(pos));
                let mask = vorrq_u8(
                    vorrq_u8(vceqq_u8(chunk, quote), vceqq_u8(chunk, backslash)),
                    vcltq_u8(chunk, ctrl),
                );
                let narrow = vshrn_n_u16(vreinterpretq_u16_u8(mask), 4);
                let bits = vget_lane_u64(vreinterpret_u64_u8(narrow), 0);
                if bits != 0 {
                    return pos + (bits.trailing_zeros() as usize >> 2);
                }
                pos += 16;
            }
        }
    }
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::{
            __m128i, _mm_and_si128, _mm_cmpeq_epi8, _mm_loadu_si128, _mm_movemask_epi8,
            _mm_or_si128, _mm_set1_epi8, _mm_setzero_si128,
        };
        // SAFETY: x86_64 always supports SSE2; we check `pos + 16 <= bytes.len()`.
        unsafe {
            let quote = _mm_set1_epi8(b'"' as i8);
            let backslash = _mm_set1_epi8(b'\\' as i8);
            let ctrl_mask = _mm_set1_epi8(0xE0u8 as i8);
            let zero = _mm_setzero_si128();
            while pos + 16 <= bytes.len() {
                let chunk = _mm_loadu_si128(bytes.as_ptr().add(pos) as *const __m128i);
                let is_ctrl = _mm_cmpeq_epi8(_mm_and_si128(chunk, ctrl_mask), zero);
                let mask = _mm_or_si128(
                    _mm_or_si128(
                        _mm_cmpeq_epi8(chunk, quote),
                        _mm_cmpeq_epi8(chunk, backslash),
                    ),
                    is_ctrl,
                );
                let bits = _mm_movemask_epi8(mask) as u32;
                if bits != 0 {
                    return pos + bits.trailing_zeros() as usize;
                }
                pos += 16;
            }
        }
    }
    while pos < bytes.len() {
        let byte = bytes[pos];
        if byte == b'"' || byte == b'\\' || byte < 0x20 {
            return pos;
        }
        pos += 1;
    }
    pos
}

/// Unescapes a JSON string starting at `start` (right after the opening `"`) whose first stop
/// byte is at `stop`, writing valid UTF-8 into `scratch` and returning the byte offset right
/// after the closing `"`.
#[cold]
pub(super) fn unescape_string(
    input: &[u8],
    start: usize,
    mut stop: usize,
    scratch: &mut Vec<u8>,
) -> serde_json::Result<usize> {
    scratch.clear();
    let mut chunk_start = start;
    loop {
        if stop >= input.len() {
            return Err(Error::custom("unterminated string"));
        }
        let byte = input[stop];
        if byte == b'"' {
            scratch.extend_from_slice(&input[chunk_start..stop]);
            return Ok(stop + 1);
        }
        if byte < 0x20 {
            return Err(Error::custom("unescaped control character in string"));
        }
        // `byte == b'\\'`
        scratch.extend_from_slice(&input[chunk_start..stop]);
        let Some(&escaped) = input.get(stop + 1) else {
            return Err(Error::custom("unterminated escape sequence"));
        };
        let mut next_pos = stop + 2;
        match escaped {
            b'"' => scratch.push(b'"'),
            b'\\' => scratch.push(b'\\'),
            b'/' => scratch.push(b'/'),
            b'b' => scratch.push(0x08),
            b'f' => scratch.push(0x0C),
            b'n' => scratch.push(b'\n'),
            b'r' => scratch.push(b'\r'),
            b't' => scratch.push(b'\t'),
            b'u' => {
                let code_unit = parse_hex4(input, next_pos)?;
                next_pos += 4;
                let ch = if (0xD800..=0xDBFF).contains(&code_unit) {
                    if input.get(next_pos..next_pos + 2) != Some(b"\\u") {
                        return Err(Error::custom("unpaired high surrogate"));
                    }
                    let low = parse_hex4(input, next_pos + 2)?;
                    if !(0xDC00..=0xDFFF).contains(&low) {
                        return Err(Error::custom("invalid low surrogate"));
                    }
                    next_pos += 6;
                    let code_point =
                        0x10000 + (((code_unit as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                    char::from_u32(code_point)
                        .ok_or_else(|| Error::custom("invalid unicode scalar"))?
                } else if (0xDC00..=0xDFFF).contains(&code_unit) {
                    return Err(Error::custom("unexpected low surrogate"));
                } else {
                    char::from_u32(code_unit as u32)
                        .ok_or_else(|| Error::custom("invalid unicode scalar"))?
                };
                let mut utf8_buf = [0u8; 4];
                scratch.extend_from_slice(ch.encode_utf8(&mut utf8_buf).as_bytes());
            }
            _ => return Err(Error::custom("invalid escape sequence")),
        }
        chunk_start = next_pos;
        stop = scan_string_stop(input, chunk_start);
    }
}

#[inline]
fn parse_hex4(bytes: &[u8], pos: usize) -> serde_json::Result<u16> {
    let Some(slice) = bytes.get(pos..pos + 4) else {
        return Err(Error::custom("unterminated \\u escape"));
    };
    let mut val = 0u16;
    for &byte in slice {
        let digit = match byte {
            b'0'..=b'9' => (byte - b'0') as u16,
            b'a'..=b'f' => (byte - b'a' + 10) as u16,
            b'A'..=b'F' => (byte - b'A' + 10) as u16,
            _ => return Err(Error::custom("invalid hex digit in \\u escape")),
        };
        val = (val << 4) | digit;
    }
    Ok(val)
}

/// Parses an RFC 8259 JSON number starting at `*pos` and appends its tagged encoding to `out`.
/// Integers overflowing `i64`/`u64` fall back to `f64` (matching `big-int-as-float`).
#[inline]
pub(super) fn parse_number(
    input: &[u8],
    pos: &mut usize,
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    let start = *pos;
    let negative = input[*pos] == b'-';
    if negative {
        *pos += 1;
    }
    let Some(&first) = input.get(*pos) else {
        return Err(Error::custom("expected digit after '-'"));
    };
    if !first.is_ascii_digit() {
        return Err(Error::custom("invalid number"));
    }
    *pos += 1;

    let mut acc = (first - b'0') as u64;
    let mut digits = 1usize;
    if first == b'0' {
        if matches!(input.get(*pos), Some(b'0'..=b'9')) {
            return Err(Error::custom("leading zeros are not allowed in JSON"));
        }
    } else {
        while let Some(&byte) = input.get(*pos) {
            if !byte.is_ascii_digit() {
                break;
            }
            *pos += 1;
            digits += 1;
            if digits <= 18 {
                acc = acc * 10 + (byte - b'0') as u64;
            }
        }
    }

    let is_float = matches!(input.get(*pos), Some(b'.' | b'e' | b'E'));
    if !is_float && digits <= 18 {
        if negative {
            out.push(TAG_I64);
            out.extend_from_slice(&(-(acc as i64)).to_le_bytes());
        } else {
            out.push(TAG_U64);
            out.extend_from_slice(&acc.to_le_bytes());
        }
        return Ok(());
    }
    parse_number_slow(input, pos, start, negative, is_float, out)
}

#[cold]
fn parse_number_slow(
    input: &[u8],
    pos: &mut usize,
    start: usize,
    negative: bool,
    mut is_float: bool,
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    if input.get(*pos) == Some(&b'.') {
        is_float = true;
        *pos += 1;
        if !matches!(input.get(*pos), Some(b'0'..=b'9')) {
            return Err(Error::custom("expected digit after decimal point"));
        }
        while matches!(input.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }
    if matches!(input.get(*pos), Some(b'e' | b'E')) {
        is_float = true;
        *pos += 1;
        if matches!(input.get(*pos), Some(b'+' | b'-')) {
            *pos += 1;
        }
        if !matches!(input.get(*pos), Some(b'0'..=b'9')) {
            return Err(Error::custom("expected digit in exponent"));
        }
        while matches!(input.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }

    // SAFETY: all bytes in `start..*pos` are ASCII digits, `-`, `+`, `.`, `e`, `E`.
    let num_str = unsafe { std::str::from_utf8_unchecked(&input[start..*pos]) };
    if !is_float {
        if negative {
            if let Ok(val) = num_str.parse::<i64>() {
                out.push(TAG_I64);
                out.extend_from_slice(&val.to_le_bytes());
                return Ok(());
            }
        } else if let Ok(val) = num_str.parse::<u64>() {
            out.push(TAG_U64);
            out.extend_from_slice(&val.to_le_bytes());
            return Ok(());
        }
    }
    let val: f64 = num_str
        .parse()
        .map_err(|_| Error::custom("invalid float"))?;
    if !val.is_finite() {
        return Err(Error::custom("number out of f64 range"));
    }
    out.push(TAG_F64);
    out.extend_from_slice(&val.to_le_bytes());
    Ok(())
}
