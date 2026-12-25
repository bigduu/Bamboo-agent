use super::ResponsesSseParser;
use crate::types::LLMChunk;

mod answer;
mod cache;
mod calls;
mod discovery;
mod input;
mod prefix;
mod reasoning;
mod request;
mod terminal;
mod tools;

fn assert_streamed_once(delta: (&str, &str), done: (&str, &str), expected: LLMChunk) {
    let mut parser = ResponsesSseParser::new();
    let first = parser.handle_event(delta.0, delta.1).unwrap();
    match (first, expected) {
        (Some(LLMChunk::Token(actual)), LLMChunk::Token(text))
        | (Some(LLMChunk::ReasoningToken(actual)), LLMChunk::ReasoningToken(text)) => {
            assert_eq!(actual, text)
        }
        (actual, expected) => panic!("expected {expected:?}, got {actual:?}"),
    }
    assert!(parser.handle_event(done.0, done.1).unwrap().is_none());
}
