//! Conservative checks on the question and the actual source text.
//! None of these hints may select a turn without a vector match.
pub(super) fn identifier_tokens(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_ascii_alphanumeric() && !"#./_-".contains(c))
        .map(|key| key.trim_matches('.'))
}

// Compare a question to the subject of a short key/value assertion as
// well as the full value. A leading Latin label stays in the original.
pub(super) fn subject_question(text: &str) -> Option<String> {
    let line = text.lines().next()?;
    if line.contains("://") {
        return None;
    }
    let (key, value) = line
        .split_once(['为', '是', '：', ':', '='])
        .or_else(|| line.split_once(" is "))
        .or_else(|| line.split_once(" are "))?;
    let key = key.trim();
    if value.trim().is_empty() || !(4..=64).contains(&key.chars().count()) {
        return None;
    }
    if let Some(at) = key.find(|c| matches!(c, '\u{3400}'..='\u{9fff}')) {
        let name = &key[at..];
        return (name.chars().count() >= 4).then(|| format!("{name}是什么？"));
    }
    Some(format!("What is {key}?"))
}

pub(super) fn supports_quantity(query: &str, text: &str) -> bool {
    let any = |s: &str, cues: &[&str]| cues.iter().any(|cue| s.contains(cue));
    let number = text
        .chars()
        .any(|c| c.is_ascii_digit() || "零一二两三四五六七八九十百千".contains(c))
        || text.split(|c: char| !c.is_ascii_alphabetic()).any(|word| {
            matches!(
                word,
                "one"
                    | "two"
                    | "three"
                    | "four"
                    | "five"
                    | "six"
                    | "seven"
                    | "eight"
                    | "nine"
                    | "ten"
                    | "hundred"
            )
        });
    if !number {
        return false;
    }
    (any(
        query,
        &["how long", "how many days", "多久", "多长时间", "几天"],
    ) && any(
        text,
        &[
            " seconds", " minutes", " hours", " days", " weeks", " months", " years", "秒", "分钟",
            "小时", "天", "星期", "个月",
        ],
    )) || (any(query, &["how much", "多少钱", "金额"])
        && any(text, &["$", "€", "£", "¥", " dollars", " cents", "元"]))
        || (any(query, &["how many times", "几次", "几遍", "多少次"])
            && any(text, &[" times", "次", "遍"]))
        || (any(query, &["status code", "状态码"])
            && text
                .split(|c: char| !c.is_ascii_digit())
                .any(|n| n.len() == 3))
}

// Distinct events routinely share a topic and calendar. Require a
// stronger match for dates and an actual clock value for clock questions.
pub(super) fn time_conflict(query: &str, text: &str, score: f32) -> bool {
    let clock = query.contains("几点") || query.contains("what time");
    let date = crate::history_terms::contains(query, "when")
        || [
            "what date",
            "什么时候",
            "何时",
            "几时",
            "几号",
            "哪天",
            "哪一天",
        ]
        .iter()
        .any(|s| query.contains(s));
    if !clock && !date {
        return false;
    }
    let clock_value = text
        .as_bytes()
        .windows(3)
        .any(|w| w[0].is_ascii_digit() && w[1] == b':' && w[2].is_ascii_digit())
        || text.contains("noon")
        || text.contains("midnight")
        || text
            .split_once('点')
            .and_then(|(prefix, _)| prefix.chars().next_back())
            .is_some_and(|c| c.is_ascii_digit() || "零一二两三四五六七八九十".contains(c))
        || text
            .as_bytes()
            .windows(4)
            .any(|w| w[0].is_ascii_digit() && matches!(&w[1..], b" am" | b" pm"))
        || text.split_whitespace().any(|word| {
            let word = word.trim_end_matches(['.', ',']);
            word.strip_suffix("am")
                .or_else(|| word.strip_suffix("pm"))
                .is_some_and(|prefix| prefix.ends_with(|c: char| c.is_ascii_digit()))
        });
    if clock {
        return !clock_value || score < 0.60;
    }
    const CALENDAR: &[&str] = &[
        "today",
        "yesterday",
        "tomorrow",
        "hour",
        "hours",
        "minutes",
        "week",
        "weeks",
        "days",
        "month",
        "year",
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
        "january",
        "february",
        "march",
        "april",
        "june",
        "july",
        "august",
        "september",
        "october",
        "november",
        "december",
    ];
    let calendar = [
        "年", "月", "日", "周", "天", "小时", "分钟", "早上", "下午", "晚上", "明早",
    ]
    .iter()
    .any(|s| text.contains(s))
        || text
            .as_bytes()
            .windows(3)
            .any(|w| w[0].is_ascii_digit() && matches!(w[1], b'-' | b'/') && w[2].is_ascii_digit())
        || text.split(|c: char| !c.is_ascii_alphabetic()).any(|word| {
            CALENDAR.contains(&word) || (word == "may" && text.bytes().any(|b| b.is_ascii_digit()))
        });
    score < 0.65 || !(calendar || clock_value)
}
