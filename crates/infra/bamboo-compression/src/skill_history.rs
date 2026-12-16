//! Exact Skill names protected by the summary and transient fit paths.

pub(super) fn is_skill_tool_name(name: &str) -> bool {
    matches!(name, "load_skill" | "read_skill_resource")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_skill_matching_remains_exact() {
        for (name, exact) in [
            ("load_skill", true),
            ("read_skill_resource", true),
            ("LOAD_SKILL", false),
            ("READ_SKILL_RESOURCE", false),
            ("default::LoAd_SkIlL", false),
            ("outer::inner::read_skill_resource", false),
            (" read_skill_resource ", false),
            ("namespace:: LOAD_SKILL ", false),
            ("mcp__server__load_skill", false),
            ("mcp__server__read_skill_resource", false),
            ("preload_skill", false),
            ("read_skill_resource_extra", false),
            ("load_skill()", false),
            ("skills_list", false),
            ("skills_read", false),
            ("namespace::load_skill::", false),
            ("", false),
            ("  ", false),
        ] {
            assert_eq!(is_skill_tool_name(name), exact, "{name:?}");
        }
    }
}
