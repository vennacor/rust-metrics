pub(super) fn number(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string();
    }
    if v == 0.0 {
        return "0".to_owned();
    }
    let text = digits(v.abs());
    let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let sign = if v < 0.0 { "-" } else { "" };
    if !(-4..17).contains(&exponent) {
        let point = if mantissa.contains('.') { "" } else { ".0" };
        return format!("{sign}{mantissa}{point}e{exponent:+}");
    }
    let digits = mantissa.replace('.', "");
    let Ok(whole) = usize::try_from(exponent) else {
        let zeros = "0".repeat(exponent.unsigned_abs() as usize - 1);
        return format!("{sign}0.{zeros}{digits}");
    };
    if digits.len() <= whole + 1 {
        format!("{sign}{digits:0<width$}", width = whole + 1)
    } else {
        let (whole, rest) = digits.split_at(whole + 1);
        format!("{sign}{whole}.{rest}")
    }
}

fn digits(v: f64) -> String {
    let s = format!("{v:e}");
    let n = s
        .split('e')
        .next()
        .unwrap()
        .bytes()
        .filter(u8::is_ascii_digit)
        .count();
    let near = format!("{:.*e}", n - 1, v);
    if near.parse() == Ok(v) { near } else { s }
}

pub(super) fn string(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' | '/' => out.extend(['\\', c]),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            ' '..='\u{7f}' => out.push(c),
            _ => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
    out
}

pub(super) fn labels<'a>(values: impl Iterator<Item = &'a str>) -> String {
    let values: Vec<_> = values.map(string).collect();
    format!("[{}]", values.join(","))
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    #[test]
    fn writes_numbers_like_the_fixture() {
        let pairs = include_str!("../../tests/fixtures/numbers.json");
        let pairs: Vec<(f64, String)> = serde_json::from_str(pairs).unwrap();
        assert_eq!(pairs.len(), 23);
        for (value, expected) in pairs {
            assert_eq!(number(value), expected);
        }
    }

    #[test]
    fn writes_other_numbers() {
        for (value, expected) in [
            (0.0, "0"),
            (120.0, "120"),
            (-0.05, "-0.05"),
            (1234.5, "1234.5"),
            (-1.25e-9, "-1.25e-9"),
            (f64::INFINITY, "inf"),
        ] {
            assert_eq!(number(value), expected);
        }
    }

    #[test]
    fn writes_label_text_like_the_fixture() {
        let cases = include_str!("../../tests/fixtures/layout/writes.json");
        let cases: Value = serde_json::from_str(cases).unwrap();
        let case = cases
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == "counter_label_text")
            .unwrap();
        let stored = case["store"]["{metrics:}:counter:app_texts_total"]
            .as_object()
            .unwrap();
        let texts: Vec<_> = case["steps"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|step| step["labels"]["text"].as_str())
            .collect();
        assert_eq!(texts.len(), 10);
        for text in texts {
            let member = labels([text].into_iter());
            assert_eq!(member, format!("[{}]", string(text)));
            assert!(stored.contains_key(&member), "{member}");
        }
    }

    #[test]
    fn writes_lists_of_labels() {
        assert_eq!(labels([].into_iter()), "[]");
        assert_eq!(labels(["a", ""].into_iter()), r#"["a",""]"#);
    }
}
