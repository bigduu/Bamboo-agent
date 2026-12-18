//! Discover only literal output redirects. Never execute a shell to resolve a path.
use std::path::{Path, PathBuf};

pub(super) fn outputs(command: &str, cwd: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    let mut parser = tree_sitter::Parser::new();
    if parser
        .set_language(&tree_sitter_bash::LANGUAGE.into())
        .is_err()
    {
        return paths;
    }
    let Some(tree) = parser.parse(command, None) else {
        return paths;
    };
    if tree.root_node().has_error() {
        return paths;
    }
    let mut cursor = tree.walk();
    let mut known_directory = true;
    loop {
        let node = cursor.node();
        if node.kind() == "command_name"
            && matches!(&command[node.byte_range()], "cd" | "pushd" | "popd")
        {
            // Shell directory state is not observable after this point.
            known_directory = false;
        }
        if node.kind() == "file_redirect" {
            if let Some(dest) = node.child_by_field_name("destination") {
                let prefix = command[node.start_byte()..dest.start_byte()]
                    .trim_start_matches(|c: char| c.is_ascii_digit())
                    .trim();
                let raw = &command[dest.byte_range()];
                if matches!(prefix, ">" | ">>" | ">|" | "&>" | "&>>")
                    && matches!(dest.kind(), "word" | "raw_string" | "string")
                    && !raw.contains(['$', '~', '\u{0060}', '*', '?', '[', '{'])
                {
                    if let Some(words) = shlex::split(raw) {
                        if let [path] = words.as_slice() {
                            if !path.is_empty()
                                && (known_directory || Path::new(path).is_absolute())
                            {
                                paths.push(cwd.join(path));
                                if paths.len() >= 16 {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        if cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return paths;
            }
        }
    }
    paths
}
