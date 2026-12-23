// SPDX-License-Identifier: Apache-2.0

//! Text boundaries for one streaming synthesis response.

use std::time::Duration;

/// When to send buffered LLM text to the synthesizer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AggregationStrategy {
    /// Send every nonempty LLM chunk immediately.
    Token,
    /// Split on commas, colons, semicolons and sentence boundaries.
    #[default]
    Phrase,
    /// Split on sentence-ending punctuation and newlines.
    Sentence,
}

/// Size and time limits apply even to unpunctuated text.
#[derive(Debug, Clone)]
pub struct Aggregation {
    pub strategy: AggregationStrategy,
    /// Unicode scalar values per chunk, clamped to 1..=4096.
    pub max_chars: usize,
    /// Maximum time from the first buffered character to a forced flush.
    pub max_delay: Duration,
}

impl Default for Aggregation {
    fn default() -> Self {
        Self {
            strategy: AggregationStrategy::Phrase,
            max_chars: 160,
            max_delay: Duration::from_millis(200),
        }
    }
}

pub(super) struct TextBuffer {
    config: Aggregation,
    text: String,
    chars: usize,
}

impl TextBuffer {
    pub(super) fn new(config: Aggregation) -> Self {
        Self {
            config,
            text: String::new(),
            chars: 0,
        }
    }

    pub(super) fn take(&mut self) -> String {
        self.chars = 0;
        std::mem::take(&mut self.text)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    fn pending_numeric_boundary(&self) -> bool {
        let mut it = self.text.chars().rev();
        let eligible = match it.next() {
            Some('.') => true,
            Some(',' | ':') => self.config.strategy == AggregationStrategy::Phrase,
            _ => false,
        };
        eligible && it.next().is_some_and(char::is_numeric)
    }

    fn abbreviation(&self) -> bool {
        let token = self
            .text
            .split_whitespace()
            .next_back()
            .unwrap_or_default()
            .trim_end_matches('.');
        matches!(
            token.to_ascii_lowercase().as_str(),
            "dr" | "mr"
                | "ms"
                | "mrs"
                | "prof"
                | "sr"
                | "jr"
                | "st"
                | "vs"
                | "etc"
                | "jan"
                | "feb"
                | "mar"
                | "apr"
                | "jun"
                | "jul"
                | "aug"
                | "sep"
                | "sept"
                | "oct"
                | "nov"
                | "dec"
        ) || token
            .split('.')
            .all(|word| word.len() == 1 && word.as_bytes()[0].is_ascii_alphabetic())
    }

    pub(super) fn push(&mut self, input: &str) -> Vec<String> {
        let mut chunks = Vec::new();
        for c in input.chars() {
            // Look one scalar ahead across token boundaries. A numeric separator
            // is ambiguous until the next digit (prices, dates, clocks).
            if self.config.strategy != AggregationStrategy::Token
                && !c.is_numeric()
                && self.pending_numeric_boundary()
            {
                chunks.push(self.take());
            }
            self.text.push(c);
            self.chars += 1;
            let sentence = matches!(c, '.' | '!' | '?' | '\n' | '。' | '！' | '？' | '।' | '؟');
            let boundary = match self.config.strategy {
                AggregationStrategy::Token => false,
                AggregationStrategy::Sentence => sentence,
                AggregationStrategy::Phrase => {
                    sentence || matches!(c, ',' | ':' | ';' | '，' | '：' | '；' | '、' | '،')
                }
            };
            let split =
                boundary && !self.pending_numeric_boundary() && !(c == '.' && self.abbreviation());
            if split || self.chars >= self.config.max_chars.clamp(1, 4096) {
                chunks.push(self.take());
            }
        }
        if self.config.strategy == AggregationStrategy::Token && !self.is_empty() {
            chunks.push(self.take());
        }
        chunks
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    #[test]
    fn streaming_numbers_titles_dates_and_initials() {
        let mut b = TextBuffer::new(Aggregation::default());
        for s in [
            "Dr.",
            " Smith paid $1,",
            "000.",
            "35 on 12.03.",
            "2026 at 10:",
            "30 a.m. in the U.S.",
            " today",
        ] {
            assert!(b.push(s).is_empty(), "premature flush at {s}");
        }
        assert_eq!(
            b.push("!"),
            ["Dr. Smith paid $1,000.35 on 12.03.2026 at 10:30 a.m. in the U.S. today!"]
        );
        assert!(b.push("Pay 12.").is_empty());
        assert_eq!(b.push(" Next"), ["Pay 12."]);
        assert_eq!(b.take(), " Next");
    }

    #[test]
    fn phrase_chunks_preserve_unicode_whitespace_and_bound_long_tokens() {
        let config = Aggregation {
            max_chars: 4,
            ..Aggregation::default()
        };
        let mut buffer = TextBuffer::new(config);
        assert_eq!(
            buffer.push("你好， 好的。abcde"),
            ["你好，", " 好的。", "abcd"]
        );
        assert_eq!(buffer.take(), "e");
        assert!(buffer.take().is_empty());
    }

    #[test]
    fn sentence_and_token_boundaries_differ() {
        let mut config = Aggregation {
            strategy: AggregationStrategy::Sentence,
            ..Aggregation::default()
        };
        let mut sentences = TextBuffer::new(config.clone());
        assert!(sentences.push("one, ").is_empty());
        assert_eq!(sentences.push("two!"), ["one, two!"]);
        config.strategy = AggregationStrategy::Token;
        let mut tokens = TextBuffer::new(config);
        assert_eq!(tokens.push("one, two"), ["one, two"]);
    }
}
