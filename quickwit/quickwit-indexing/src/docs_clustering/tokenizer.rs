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

//! Tokenization for fingerprint computation.
//!
//! Splits a string into alternating `TOKEN` and `GAP` runs and yields each run's [`TokenType`]
//! so values with the same template order together. All non-ASCII bytes (`>= 0x80`) are `TOKEN`
//! bytes, so cuts only occur on single-byte ASCII positions.

/// Classification of a token run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TokenType {
    /// Fallback type for any token matching no special pattern.
    Word = 1,
    /// Pure ASCII digits or a decimal (digits with one dot).
    Number = 2,
    /// Dotted-quad IPv4 address (four octets `0..=255`, no leading zeros).
    IPv4 = 3,
    /// UUID-shaped token (8-4-4-4-12 hex, 36 bytes).
    Uuid = 4,
    /// Inter-token whitespace or separator run.
    Gap = 5,
}

const IS_TOKEN_BYTE: [bool; 256] = {
    let mut table = [false; 256];
    let mut i = 0;
    while i < 256 {
        let byte = i as u8;
        table[i] = byte >= 0x80
            || byte.is_ascii_alphanumeric()
            || matches!(byte, b'.' | b',' | b';' | b'\'' | b'_' | b':' | b'-');
        i += 1;
    }
    table
};

/// Writes up to `max_tokens` [`TokenType`] tags for `input` into `out`.
pub fn tokenize_into(input: &str, max_tokens: usize, out: &mut Vec<u8>) {
    out.clear();
    out.reserve(max_tokens);
    let bytes = input.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() && out.len() < max_tokens {
        let start = pos;
        let run_is_token = IS_TOKEN_BYTE[bytes[start] as usize];
        pos += 1;
        while pos < bytes.len() && IS_TOKEN_BYTE[bytes[pos] as usize] == run_is_token {
            pos += 1;
        }
        let token = if run_is_token {
            classify(&bytes[start..pos])
        } else {
            TokenType::Gap
        };
        out.push(token as u8);
    }
}

#[inline]
fn classify(bytes: &[u8]) -> TokenType {
    if !bytes[0].is_ascii_hexdigit() {
        return TokenType::Word;
    }
    if is_uuid(bytes) {
        return TokenType::Uuid;
    }
    if is_number(bytes) {
        return TokenType::Number;
    }
    if is_ipv4(bytes) {
        return TokenType::IPv4;
    }
    TokenType::Word
}

#[inline]
fn is_uuid(bytes: &[u8]) -> bool {
    bytes.len() == 36
        && bytes[8] == b'-'
        && bytes[13] == b'-'
        && bytes[18] == b'-'
        && bytes[23] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| matches!(i, 8 | 13 | 18 | 23) || b.is_ascii_hexdigit())
}

#[inline]
fn is_number(bytes: &[u8]) -> bool {
    let mut dots = 0u8;
    for &byte in bytes {
        if byte == b'.' {
            dots += 1;
            if dots > 1 {
                return false;
            }
        } else if !byte.is_ascii_digit() {
            return false;
        }
    }
    dots == 0 || bytes.len() >= 3
}

#[inline]
fn is_ipv4(bytes: &[u8]) -> bool {
    let mut octets = 0u8;
    for part in bytes.split(|&b| b == b'.') {
        if part.is_empty()
            || part.len() > 3
            || (part.len() > 1 && part[0] == b'0')
            || !part.iter().all(u8::is_ascii_digit)
        {
            return false;
        }
        let val = part
            .iter()
            .fold(0u16, |acc, &b| acc * 10 + (b - b'0') as u16);
        if val > 255 {
            return false;
        }
        octets += 1;
    }
    octets == 4
}

#[cfg(test)]
#[test]
fn test_tokenizer_classification() {
    use TokenType::*;
    let tokens = |input: &str| -> Vec<u8> {
        let mut out = Vec::new();
        tokenize_into(input, 50, &mut out);
        out
    };
    let expected = |items: &[TokenType]| -> Vec<u8> { items.iter().map(|&t| t as u8).collect() };

    assert!(tokens("").is_empty());
    assert_eq!(tokens(" \t\n "), expected(&[Gap]));
    assert_eq!(
        tokens("user=日本語 ip=192.168.1.1!"),
        expected(&[Word, Gap, Word, Gap, Word, Gap, IPv4, Gap])
    );
    assert_eq!(
        tokens("id=550e8400-e29b-41d4-a716-446655440000 n=3.14"),
        expected(&[Word, Gap, Uuid, Gap, Word, Gap, Number])
    );
    for (text, expected) in [
        ("hello", Word),
        ("0.0.0.0", IPv4),
        ("255.255.255.255", IPv4),
        ("256.1.1.1", Word),
        ("01.0.0.0", Word),
        ("192.168.1.1.1", Word),
        ("550e8400-e29b-41d4-a716-446655440000", Uuid),
        ("550e8400-e29b-41d4-a716", Word),
        ("0", Number),
        ("01", Number),
        ("3.14", Number),
        ("1.2.3", Word),
    ] {
        assert_eq!(classify(text.as_bytes()), expected, "{text}");
    }
}
