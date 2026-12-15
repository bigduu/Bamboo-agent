//! Memory plugin wire types and host-side formatting.
//!
//! Derived from the Jiandu 0.7.0 data model. Keep the encoding of every
//! frontmatter field stable for content pins. Storage, queries and lifecycle
//! operations run in the plugin process.

// MIT License
//
// Copyright (c) 2026 bigduu
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

mod display;
mod project;
mod types;

pub use display::*;
pub use project::*;
pub use types::*;

pub const DEFAULT_SESSION_TOPIC: &str = "default";
pub const MAX_MEMORY_ID_LEN: usize = 128;
pub const MAX_MEMORY_TITLE_LEN: usize = 160;
pub const MAX_MEMORY_TAGS: usize = 32;
/// Caller-supplied retrieval hints stay intentionally small; deterministic
/// fallback expansion retains the wider legacy coverage below.
pub const MAX_EXPLICIT_MEMORY_KEYWORDS: usize = 32;
pub const MAX_EXPLICIT_MEMORY_ENTITIES: usize = 16;
pub const MAX_MEMORY_KEYWORDS: usize = 128;
pub const MAX_MEMORY_ENTITIES: usize = 64;
pub const MAX_RETRIEVAL_TERM_CHARS: usize = 96;
pub const MAX_MEMORY_TAG_CHARS: usize = 64;
pub const MAX_MEMORY_QUERY_CHARS: usize = 512;
pub const DEFAULT_QUERY_LIMIT: usize = 3;
pub const MAX_QUERY_LIMIT: usize = 20;
pub const MAX_MAX_CHARS: usize = 6_000;
