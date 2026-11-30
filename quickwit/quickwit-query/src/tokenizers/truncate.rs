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

use tantivy::tokenizer::{Token, TokenFilter, TokenStream, Tokenizer};

/// Truncates token text to at most `max_length` UTF-8 bytes, without splitting a character.
/// Positions and offsets still refer to the complete token in the original input.
#[derive(Clone)]
pub struct TruncateFilter {
    max_length: usize,
}

impl TruncateFilter {
    pub fn new(max_length: usize) -> Self {
        Self { max_length }
    }
}

impl TokenFilter for TruncateFilter {
    type Tokenizer<T: Tokenizer> = TruncateFilterWrapper<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> Self::Tokenizer<T> {
        TruncateFilterWrapper {
            max_length: self.max_length,
            inner: tokenizer,
        }
    }
}

#[derive(Clone)]
pub struct TruncateFilterWrapper<T> {
    max_length: usize,
    inner: T,
}

impl<T: Tokenizer> Tokenizer for TruncateFilterWrapper<T> {
    type TokenStream<'a> = TruncateTokenStream<T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        TruncateTokenStream {
            max_length: self.max_length,
            inner: self.inner.token_stream(text),
        }
    }
}

pub struct TruncateTokenStream<T> {
    max_length: usize,
    inner: T,
}

impl<T: TokenStream> TokenStream for TruncateTokenStream<T> {
    fn advance(&mut self) -> bool {
        if !self.inner.advance() {
            return false;
        }
        let text = &mut self.inner.token_mut().text;
        text.truncate(text.floor_char_boundary(self.max_length));
        true
    }

    fn token(&self) -> &Token {
        self.inner.token()
    }

    fn token_mut(&mut self) -> &mut Token {
        self.inner.token_mut()
    }
}

#[cfg(test)]
mod tests {
    use tantivy::tokenizer::{RawTokenizer, TextAnalyzer};

    use super::*;

    #[test]
    fn test_truncate_utf8_boundaries() {
        let mut analyzer = TextAnalyzer::builder(RawTokenizer::default())
            .filter(TruncateFilter::new(5))
            .build();
        for (input, expected) in [
            ("", ""),
            ("hello", "hello"),
            ("hello world", "hello"),
            ("abcdé", "abcd"),
            ("abcé", "abcé"),
            ("abc€", "abc"),
            ("ab€", "ab€"),
            ("ab🦀", "ab"),
            ("a🦀", "a🦀"),
        ] {
            let mut stream = analyzer.token_stream(input);
            assert!(stream.advance());
            let token = stream.token();
            assert_eq!(token.text, expected);
            assert_eq!(token.offset_from, 0);
            assert_eq!(token.offset_to, input.len());
            assert_eq!(token.position, 0);
            assert_eq!(token.position_length, 1);
            assert!(!stream.advance());
        }
    }
}
