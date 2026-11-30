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

mod chinese_compatible;
mod code_tokenizer;
mod tokenizer_manager;
mod truncate;
mod unicode_segmenter_tokenizer;

use std::sync::LazyLock;

use tantivy::tokenizer::{
    AsciiFoldingFilter, LowerCaser, RawTokenizer, RemoveLongFilter, SimpleTokenizer, TextAnalyzer,
    WhitespaceTokenizer,
};

use self::chinese_compatible::ChineseTokenizer;
pub use self::code_tokenizer::CodeTokenizer;
pub use self::tokenizer_manager::{RAW_TOKENIZER_NAME, TokenizerManager};
pub use self::unicode_segmenter_tokenizer::UnicodeSegmenterTokenizer;
use crate::tokenizers::truncate::TruncateFilter;

pub const DEFAULT_REMOVE_TOKEN_LENGTH: usize = 255;
/// Maximum token length in UTF-8 bytes for tokenizers truncating long tokens instead of dropping
/// them (`raw` and `raw_lowercase` used for indexing, and `datadog`).
const TRUNCATE_TOKEN_LENGTH: usize = 1024;

/// Quickwit's tokenizer/analyzer manager.
pub fn create_default_quickwit_tokenizer_manager() -> TokenizerManager {
    let tokenizer_manager = TokenizerManager::new();

    let raw_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
        .filter(TruncateFilter::new(TRUNCATE_TOKEN_LENGTH))
        .build();
    tokenizer_manager.register("raw", raw_tokenizer, false);

    let raw_lowercase_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
        .filter(LowerCaser)
        .filter(TruncateFilter::new(TRUNCATE_TOKEN_LENGTH))
        .build();
    tokenizer_manager.register("raw_lowercase", raw_lowercase_tokenizer, true);

    let lower_case_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
        .filter(LowerCaser)
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .build();
    tokenizer_manager.register("lowercase", lower_case_tokenizer, true);

    let default_tokenizer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .filter(LowerCaser)
        .build();
    tokenizer_manager.register("default", default_tokenizer, true);
    tokenizer_manager.register("whitespace", WhitespaceTokenizer::default(), false);

    let chinese_tokenizer = TextAnalyzer::builder(ChineseTokenizer)
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .filter(LowerCaser)
        .build();
    tokenizer_manager.register("chinese_compatible", chinese_tokenizer, true);
    tokenizer_manager.register(
        "source_code_default",
        TextAnalyzer::builder(CodeTokenizer::default())
            .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
            .filter(LowerCaser)
            .filter(AsciiFoldingFilter)
            .build(),
        true,
    );
    tokenizer_manager.register(
        "source_code_with_hex",
        TextAnalyzer::builder(CodeTokenizer::with_hex_support())
            .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
            .filter(LowerCaser)
            .filter(AsciiFoldingFilter)
            .build(),
        true,
    );
    let unicode_segmenter_tokenizer = TextAnalyzer::builder(UnicodeSegmenterTokenizer)
        .filter(LowerCaser)
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .build();
    tokenizer_manager.register("unicode_segmenter", unicode_segmenter_tokenizer, true);
    let datadog_tokenizer = TextAnalyzer::builder(UnicodeSegmenterTokenizer)
        .filter(LowerCaser)
        .filter(TruncateFilter::new(TRUNCATE_TOKEN_LENGTH))
        .build();
    tokenizer_manager.register("datadog", datadog_tokenizer, true);
    tokenizer_manager
}

fn create_quickwit_fastfield_normalizer_manager() -> TokenizerManager {
    let raw_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .build();
    let lower_case_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
        .filter(LowerCaser)
        .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
        .build();
    let tokenizer_manager = TokenizerManager::new();
    tokenizer_manager.register("raw", raw_tokenizer, false);
    tokenizer_manager.register("lowercase", lower_case_tokenizer, true);
    tokenizer_manager
}

pub fn get_quickwit_fastfield_normalizer_manager() -> &'static TokenizerManager {
    static QUICKWIT_FAST_FIELD_NORMALIZER_MANAGER: LazyLock<TokenizerManager> =
        LazyLock::new(create_quickwit_fastfield_normalizer_manager);
    &QUICKWIT_FAST_FIELD_NORMALIZER_MANAGER
}

#[cfg(test)]
mod tests {
    use tantivy::collector::Count;
    use tantivy::schema::{IndexRecordOption, Schema, TextFieldIndexing, TextOptions};
    use tantivy::{Index, TantivyDocument, doc};

    use crate::query_ast::{
        BuildTantivyAstContext, FullTextMode, FullTextParams, FullTextQuery, QueryAst,
    };
    use crate::{BooleanOperand, MatchAllOrNone};

    #[test]
    fn test_tokenizers_in_manager() {
        let tokenizer_manager = super::create_default_quickwit_tokenizer_manager();
        tokenizer_manager
            .get_tokenizer("chinese_compatible")
            .unwrap();
        tokenizer_manager.get_tokenizer("default").unwrap();
        tokenizer_manager.get_tokenizer("raw").unwrap();
    }

    #[test]
    fn test_raw_tokenizer() {
        let tokenizer_manager = super::create_default_quickwit_tokenizer_manager();
        let my_haiku = r#"
        white sandy beach
        a strong wind is coming
        sand in my face
        "#;
        let my_long_text = "a text, that is just too long, no one will type it, no one will like \
                            it, no one shall find it. I just need some more chars, now you may \
                            not pass.";

        let mut tokenizer = tokenizer_manager.get_tokenizer("raw").unwrap();
        let mut haiku_stream = tokenizer.token_stream(my_haiku);
        assert!(haiku_stream.advance());
        assert!(!haiku_stream.advance());
        let mut other_tokenizer = tokenizer_manager.get_tokenizer("raw").unwrap();
        let mut other_stream = other_tokenizer.token_stream(my_long_text);
        assert!(other_stream.advance());
        assert!(!other_stream.advance());
    }

    #[test]
    fn test_raw_tokenizers_truncate_long_tokens() {
        let manager = super::create_default_quickwit_tokenizer_manager();
        let limit = super::TRUNCATE_TOKEN_LENGTH;
        for (name, text, expected) in [
            ("raw", "A".repeat(limit), "A".repeat(limit)),
            ("raw", "A".repeat(limit + 1), "A".repeat(limit)),
            (
                "raw",
                format!("{}é", "A".repeat(limit - 1)),
                "A".repeat(limit - 1),
            ),
            ("raw_lowercase", "A".repeat(limit), "a".repeat(limit)),
            ("raw_lowercase", "A".repeat(limit + 1), "a".repeat(limit)),
            // U+0130 expands to `i` + combining dot (3 bytes) when lowercased.
            (
                "raw_lowercase",
                format!("{}İ", "A".repeat(limit - 2)),
                format!("{}i", "a".repeat(limit - 2)),
            ),
        ] {
            let mut tokenizer = manager.get_tokenizer(name).unwrap();
            let mut stream = tokenizer.token_stream(&text);
            let token = stream.next().unwrap();
            assert_eq!(token.text, expected);
            assert_eq!((token.offset_from, token.offset_to), (0, text.len()));
            assert!(!stream.advance());
        }
    }

    #[test]
    fn test_raw_fastfield_normalizer_drops_long_tokens() {
        let manager = super::get_quickwit_fastfield_normalizer_manager();
        let text = "a".repeat(super::DEFAULT_REMOVE_TOKEN_LENGTH);
        for name in ["raw", "lowercase"] {
            let mut normalizer = manager.get_tokenizer(name).unwrap();
            assert!(!normalizer.token_stream(&text).advance(), "{name}");
        }
    }

    #[test]
    fn test_datadog_truncation() {
        let limit = super::TRUNCATE_TOKEN_LENGTH;
        let mut analyzer = super::create_default_quickwit_tokenizer_manager()
            .get_tokenizer("datadog")
            .unwrap();
        assert!(!analyzer.token_stream("").advance());
        for (word, expected) in [
            ("A".repeat(limit - 1), "a".repeat(limit - 1)),
            ("A".repeat(limit), "a".repeat(limit)),
            ("A".repeat(limit + 1), "a".repeat(limit)),
            ("A".repeat(limit * 2), "a".repeat(limit)),
            // U+0130 expands to `i` + combining dot (3 bytes) when lowercased.
            (
                format!("{}İ", "A".repeat(limit - 2)),
                format!("{}i", "a".repeat(limit - 2)),
            ),
        ] {
            let input = format!("Before {word} AFTER");
            let mut stream = analyzer.token_stream(&input);
            for (position, (text, start, end)) in [
                ("before", 0, 6),
                (expected.as_str(), 7, 7 + word.len()),
                ("after", 8 + word.len(), input.len()),
            ]
            .into_iter()
            .enumerate()
            {
                let token = stream.next().unwrap();
                assert_eq!(token.text, text);
                assert_eq!((token.offset_from, token.offset_to), (start, end));
                assert_eq!((token.position, token.position_length), (position, 1));
            }
            assert!(!stream.advance());
        }
    }

    #[test]
    fn test_datadog_truncation_does_not_change_other_analyzers() {
        let manager = super::create_default_quickwit_tokenizer_manager();
        let text = "a".repeat(super::DEFAULT_REMOVE_TOKEN_LENGTH);
        for name in ["lowercase", "default", "unicode_segmenter"] {
            let mut analyzer = manager.get_tokenizer(name).unwrap();
            assert!(!analyzer.token_stream(&text).advance(), "{name}");
        }
    }

    #[test]
    fn test_datadog_truncation_index_and_query() {
        let mut schema_builder = Schema::builder();
        let options = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("datadog")
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let message = schema_builder.add_text_field("message", options);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema.clone());
        let manager = super::create_default_quickwit_tokenizer_manager();
        index
            .tokenizers()
            .register("datadog", manager.get_tokenizer("datadog").unwrap());
        let mut writer = index
            .writer_with_num_threads::<TantivyDocument>(1, 15_000_000)
            .unwrap();
        let prefix = "A".repeat(super::TRUNCATE_TOKEN_LENGTH);
        let long_word = format!("{prefix}suffix");
        writer
            .add_document(doc!(message => format!("before {long_word} after")))
            .unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();

        let term_mode: FullTextMode = BooleanOperand::And.into();
        let phrase_mode = FullTextMode::Phrase { slop: 0 };
        for (text, mode, expected_count) in [
            (long_word.clone(), term_mode, 1),
            (prefix.to_lowercase(), term_mode, 1),
            // Different suffixes intentionally match when the retained prefixes are identical.
            (format!("{prefix}different"), term_mode, 1),
            ("suffix".to_string(), term_mode, 0),
            (format!("before {long_word} after"), phrase_mode, 1),
            (format!("after {long_word} before"), phrase_mode, 0),
        ] {
            let query = QueryAst::FullText(FullTextQuery {
                field: "message".to_string(),
                text,
                params: FullTextParams {
                    tokenizer: None,
                    mode,
                    zero_terms_query: MatchAllOrNone::MatchNone,
                },
                lenient: false,
            });
            let tantivy_query = query
                .build_tantivy_query(&BuildTantivyAstContext::for_test(&schema))
                .unwrap();
            assert_eq!(
                searcher.search(&tantivy_query, &Count).unwrap(),
                expected_count,
                "{query:?}"
            );
        }
    }

    #[test]
    fn test_code_tokenizer_in_tokenizer_manager() {
        let mut code_tokenizer = super::create_default_quickwit_tokenizer_manager()
            .get_tokenizer("source_code_default")
            .unwrap();
        let mut token_stream = code_tokenizer.token_stream("PigCaféFactory2");
        let mut tokens = Vec::new();
        while let Some(token) = token_stream.next() {
            tokens.push(token.text.to_string());
        }
        assert_eq!(tokens, vec!["pig", "cafe", "factory", "2"])
    }

    #[test]
    fn test_raw_lowercase_tokenizer() {
        let tokenizer_manager = super::create_default_quickwit_tokenizer_manager();
        let my_long_text = "a text, that is just too long, no one will type it, no one will like \
                            it, no one shall find it. I just need some more chars, now you may \
                            not pass.";

        let mut tokenizer = tokenizer_manager.get_tokenizer("raw_lowercase").unwrap();
        let mut stream = tokenizer.token_stream(my_long_text);
        assert!(stream.advance());
        assert_eq!(stream.token().text.len(), my_long_text.len());
        // there are non letter, so we can't check for all lowercase directly
        assert!(stream.token().text.chars().all(|c| !c.is_uppercase()));
        assert!(!stream.advance());
    }
}
