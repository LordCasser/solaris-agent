//! Zero-dependency `agentskills.io` SKILL.md YAML frontmatter parser and bounded,
//! symlink-safe directory discovery (Layer 3).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::json;
use sha2::{Digest, Sha256};

use crate::definitions::skill::{
    DEFAULT_SKILL_IGNORE_DIRS, DiscoverSkillsOptions, DiscoveredSkill, ParseSkillOptions,
    ParsedSkill, SkillDiagnosticSeverity, SkillDirParseResult, SkillDiscoveryDiagnostic,
    SkillDiscoveryResult, SkillDuplicatePolicy, SkillIdStrategy, SkillMarkdownParseResult,
    SkillResourceEntry, SkillResourceKind, SkillValidationMode, is_valid_skill_id,
};
use crate::errors::{Error, Result};

const KNOWN_FRONTMATTER_KEYS: [&str; 6] = [
    "name",
    "description",
    "license",
    "compatibility",
    "metadata",
    "allowed-tools",
];

fn diag(
    severity: SkillDiagnosticSeverity,
    code: &str,
    message: impl Into<String>,
    path: Option<String>,
    skill_id: Option<String>,
) -> SkillDiscoveryDiagnostic {
    SkillDiscoveryDiagnostic {
        severity,
        code: code.to_owned(),
        message: message.into(),
        path,
        skill_id,
    }
}

#[derive(Clone, Copy, Debug)]
struct BlockScalarHeader {
    folded: bool,
    chomp: char, // ' ' (clip), '-' (strip), '+' (keep)
    explicit_indent: Option<usize>,
}

fn parse_block_scalar_header(raw_val: &str) -> Option<BlockScalarHeader> {
    let trimmed = strip_unquoted_comment(raw_val).trim();
    let mut chars = trimmed.chars();
    let style = chars.next()?;
    if style != '|' && style != '>' {
        return None;
    }
    let folded = style == '>';
    let mut chomp = ' ';
    let mut explicit_indent: Option<usize> = None;
    for ch in chars {
        match ch {
            '-' | '+' if chomp == ' ' => chomp = ch,
            '1'..='9' if explicit_indent.is_none() => {
                explicit_indent = Some((ch as u8 - b'0') as usize);
            }
            _ => return None,
        }
    }
    Some(BlockScalarHeader {
        folded,
        chomp,
        explicit_indent,
    })
}

fn leading_spaces(line: &str) -> usize {
    line.bytes().take_while(|&b| b == b' ').count()
}

fn has_tab_indent(line: &str) -> bool {
    line.bytes()
        .take_while(|&b| b == b' ' || b == b'\t')
        .any(|b| b == b'\t')
}

fn is_yaml_seq_item_line(trimmed: &str) -> bool {
    trimmed == "-" || trimmed.starts_with("- ") || trimmed.starts_with("-\t")
}

fn is_closing_delimiter(line: &str) -> bool {
    if line.starts_with(' ') || line.starts_with('\t') {
        return false;
    }
    let t = line.trim_end_matches([' ', '\t']);
    t == "---" || t == "..."
}

fn strip_unquoted_comment(s: &str) -> &str {
    let bytes = s.as_bytes();
    let trimmed_start = s.trim_start_matches([' ', '\t']);
    let lead = s.len() - trimmed_start.len();
    if trimmed_start.starts_with('\'') {
        // Scan single-quoted scalar ('' escapes ') before considering trailing comments.
        let mut i = lead + 1;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                i += 1;
                break;
            }
            i += 1;
        }
        for j in i..bytes.len() {
            if bytes[j] == b'#' && (j == i || bytes[j - 1] == b' ' || bytes[j - 1] == b'\t') {
                return s[..j].trim_end_matches([' ', '\t']);
            }
        }
        return s.trim_end_matches([' ', '\t']);
    }
    if trimmed_start.starts_with('"') {
        // Scan double-quoted scalar (\ escapes next char) before considering trailing comments.
        let mut i = lead + 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i = (i + 2).min(bytes.len());
                continue;
            }
            if bytes[i] == b'"' {
                i += 1;
                break;
            }
            i += 1;
        }
        for j in i..bytes.len() {
            if bytes[j] == b'#' && (j == i || bytes[j - 1] == b' ' || bytes[j - 1] == b'\t') {
                return s[..j].trim_end_matches([' ', '\t']);
            }
        }
        return s.trim_end_matches([' ', '\t']);
    }
    if trimmed_start.starts_with('{') || trimmed_start.starts_with('[') {
        // Flow collection: only treat `#` as a comment outside quotes and outside `{}`/`[]`.
        let mut in_single = false;
        let mut in_double = false;
        let mut escape = false;
        let mut depth_brace = 0usize;
        let mut depth_bracket = 0usize;
        let mut expect_scalar = true;
        let mut i = lead;
        while i < bytes.len() {
            let b = bytes[i];
            if escape {
                escape = false;
                i += 1;
                continue;
            }
            if in_double {
                if b == b'\\' {
                    escape = true;
                } else if b == b'"' {
                    in_double = false;
                    expect_scalar = false;
                }
                i += 1;
                continue;
            }
            if in_single {
                if b == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    in_single = false;
                    expect_scalar = false;
                }
                i += 1;
                continue;
            }
            if expect_scalar && b == b'\'' {
                in_single = true;
                expect_scalar = false;
                i += 1;
                continue;
            }
            if expect_scalar && b == b'"' {
                in_double = true;
                expect_scalar = false;
                i += 1;
                continue;
            }
            match b {
                b'{' => {
                    depth_brace += 1;
                    expect_scalar = true;
                }
                b'}' => {
                    depth_brace = depth_brace.saturating_sub(1);
                    expect_scalar = false;
                }
                b'[' => {
                    depth_bracket += 1;
                    expect_scalar = true;
                }
                b']' => {
                    depth_bracket = depth_bracket.saturating_sub(1);
                    expect_scalar = false;
                }
                b',' | b':' => {
                    expect_scalar = true;
                }
                b' ' | b'\t' => {}
                b'#' if depth_brace == 0
                    && depth_bracket == 0
                    && (i == lead || bytes[i - 1] == b' ' || bytes[i - 1] == b'\t') =>
                {
                    return s[..i].trim_end_matches([' ', '\t']);
                }
                _ => {
                    expect_scalar = false;
                }
            }
            i += 1;
        }
        return s.trim_end_matches([' ', '\t']);
    }
    for i in 0..bytes.len() {
        if bytes[i] == b'#' && (i == 0 || bytes[i - 1] == b' ' || bytes[i - 1] == b'\t') {
            return s[..i].trim_end_matches([' ', '\t']);
        }
    }
    s.trim_end_matches([' ', '\t'])
}

fn parse_single_quoted(s: &str) -> std::result::Result<String, &'static str> {
    let inner = s.strip_prefix('\'').ok_or("expected single quote")?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                out.push('\'');
            } else {
                let rest: String = chars.collect();
                let after = strip_unquoted_comment(rest.trim_start_matches([' ', '\t']));
                if after.is_empty() {
                    return Ok(out);
                }
                return Err("trailing characters after single-quoted scalar");
            }
        } else {
            out.push(c);
        }
    }
    Err("unterminated single-quoted scalar")
}

fn parse_double_quoted(s: &str) -> std::result::Result<String, &'static str> {
    let inner = s.strip_prefix('"').ok_or("expected double quote")?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '"' {
            let rest: String = chars.collect();
            let after = strip_unquoted_comment(rest.trim_start_matches([' ', '\t']));
            if after.is_empty() {
                return Ok(out);
            }
            return Err("trailing characters after double-quoted scalar");
        }
        if c == '\\' {
            let esc = chars.next().ok_or("unterminated escape sequence")?;
            match esc {
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                '/' => out.push('/'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'b' => out.push('\u{0008}'),
                'f' => out.push('\u{000C}'),
                '0' => out.push('\0'),
                ' ' => out.push(' '),
                'u' => {
                    let mut hex = String::with_capacity(4);
                    for _ in 0..4 {
                        hex.push(chars.next().ok_or("short \\u escape")?);
                    }
                    let code = u16::from_str_radix(&hex, 16).map_err(|_| "invalid \\u escape")?;
                    if (0xD800..=0xDBFF).contains(&code) {
                        // Surrogate pair
                        if chars.next() != Some('\\') || chars.next() != Some('u') {
                            return Err("unpaired high surrogate");
                        }
                        let mut hex2 = String::with_capacity(4);
                        for _ in 0..4 {
                            hex2.push(chars.next().ok_or("short \\u low surrogate")?);
                        }
                        let low =
                            u16::from_str_radix(&hex2, 16).map_err(|_| "invalid low surrogate")?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err("invalid low surrogate range");
                        }
                        let cp = 0x10000
                            + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                        out.push(char::from_u32(cp).ok_or("invalid unicode scalar")?);
                    } else {
                        out.push(char::from_u32(code as u32).ok_or("invalid unicode scalar")?);
                    }
                }
                other => {
                    out.push('\\');
                    out.push(other);
                }
            }
        } else {
            out.push(c);
        }
    }
    Err("unterminated double-quoted scalar")
}

fn parse_scalar_value(raw: &str) -> std::result::Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.starts_with('\'') {
        parse_single_quoted(trimmed)
    } else if trimmed.starts_with('"') {
        parse_double_quoted(trimmed)
    } else {
        Ok(strip_unquoted_comment(trimmed).to_owned())
    }
}

fn collect_block_scalar(
    lines: &[&str],
    start_idx: usize,
    parent_indent: usize,
    hdr: BlockScalarHeader,
) -> (String, usize) {
    let mut i = start_idx;
    let mut raw_block_lines: Vec<&str> = Vec::new();
    let mut block_indent: Option<usize> = hdr.explicit_indent.map(|d| parent_indent + d);

    while i < lines.len() {
        let line = lines[i];
        if line.trim().is_empty() {
            raw_block_lines.push(line);
            i += 1;
            continue;
        }
        let indent = leading_spaces(line);
        if indent <= parent_indent {
            break;
        }
        if let Some(bi) = block_indent {
            if indent < bi {
                break;
            }
        } else {
            block_indent = Some(indent);
        }
        raw_block_lines.push(line);
        i += 1;
    }

    let indent_cut = block_indent.unwrap_or(parent_indent + 1);
    let mut stripped: Vec<&str> = raw_block_lines
        .iter()
        .map(|line| {
            if line.len() >= indent_cut && line.as_bytes()[..indent_cut].iter().all(|&b| b == b' ')
            {
                &line[indent_cut..]
            } else if line.trim().is_empty() {
                ""
            } else {
                line.trim_start()
            }
        })
        .collect();

    let mut trailing_empty = 0usize;
    while stripped.last().is_some_and(|l| l.is_empty()) {
        stripped.pop();
        trailing_empty += 1;
    }

    let mut out = String::new();
    if !stripped.is_empty() {
        if !hdr.folded {
            out = stripped.join("\n");
        } else {
            // Standard YAML folded block scalar `>`: fold single newlines between normal lines to spaces,
            // preserve newlines around empty lines and more-indented lines.
            let mut prev_more_indented = false;
            let mut pending_blanks = 0usize;
            for (idx, line) in stripped.iter().enumerate() {
                if line.is_empty() {
                    pending_blanks += 1;
                    continue;
                }
                let more_indented = line.starts_with(' ') || line.starts_with('\t');
                if idx == 0 {
                    out.push_str(line);
                } else if pending_blanks > 0 {
                    for _ in 0..pending_blanks {
                        out.push('\n');
                    }
                    if prev_more_indented || more_indented {
                        out.push('\n');
                    }
                    out.push_str(line);
                    pending_blanks = 0;
                } else if prev_more_indented || more_indented {
                    out.push('\n');
                    out.push_str(line);
                } else {
                    out.push(' ');
                    out.push_str(line);
                }
                prev_more_indented = more_indented;
            }
        }
        match hdr.chomp {
            '-' => {}
            '+' => {
                out.push('\n');
                for _ in 0..trailing_empty {
                    out.push('\n');
                }
            }
            _ => {
                out.push('\n');
            }
        }
    } else if hdr.chomp == '+' {
        for _ in 0..trailing_empty {
            out.push('\n');
        }
    }

    (out, i)
}

/// Parenthesis-depth-aware whitespace splitting for `allowed-tools` strings:
/// e.g. `"Bash(git status) Read"` -> `["Bash(git status)", "Read"]`.
pub(crate) fn split_allowed_tools(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut paren_depth: usize = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;

    for ch in raw.chars() {
        if escape {
            cur.push(ch);
            escape = false;
            continue;
        }
        if in_double && ch == '\\' {
            cur.push(ch);
            escape = true;
            continue;
        }
        if ch == '\'' && !in_double {
            in_single = !in_single;
            cur.push(ch);
            continue;
        }
        if ch == '"' && !in_single {
            in_double = !in_double;
            cur.push(ch);
            continue;
        }
        if !in_single && !in_double {
            match ch {
                '(' => {
                    paren_depth += 1;
                    cur.push(ch);
                    continue;
                }
                ')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                    cur.push(ch);
                    continue;
                }
                c if c.is_whitespace() && paren_depth == 0 => {
                    if !cur.is_empty() {
                        out.push(std::mem::take(&mut cur));
                    }
                    continue;
                }
                _ => {}
            }
        }
        cur.push(ch);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Extract the interior slice of a single top-level flow collection (`{...}` or `[...]`),
/// tracking quotes/escapes and nested delimiters so quoted `#` never truncates the collection
/// and unbalanced or extra trailing closing delimiters (e.g. `{ a: foo } }`) are strictly rejected.
fn extract_flow_inner(
    raw: &str,
    open: char,
    close: char,
) -> std::result::Result<&str, &'static str> {
    let trimmed = raw.trim_start_matches([' ', '\t']);
    if !trimmed.starts_with(open) {
        return Err("malformed flow collection");
    }
    let mut stack: Vec<char> = vec![close];
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    let mut expect_scalar = true;
    let mut chars = trimmed.char_indices().peekable();
    // Skip opening delimiter
    let Some((_, _)) = chars.next() else {
        return Err("malformed flow collection");
    };
    let start = open.len_utf8();

    while let Some((idx, ch)) = chars.next() {
        if escape {
            escape = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
                expect_scalar = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                if chars.peek().is_some_and(|&(_, next)| next == '\'') {
                    chars.next();
                    continue;
                }
                in_single = false;
                expect_scalar = false;
            }
            continue;
        }
        if expect_scalar && ch == '\'' {
            in_single = true;
            expect_scalar = false;
            continue;
        }
        if expect_scalar && ch == '"' {
            in_double = true;
            expect_scalar = false;
            continue;
        }
        match ch {
            '{' => {
                stack.push('}');
                expect_scalar = true;
            }
            '[' => {
                stack.push(']');
                expect_scalar = true;
            }
            '}' | ']' => {
                if stack.last().copied() != Some(ch) {
                    return Err("unbalanced flow collection");
                }
                stack.pop();
                expect_scalar = false;
                if stack.is_empty() {
                    let rest = &trimmed[idx + ch.len_utf8()..];
                    let trailing = strip_unquoted_comment(rest.trim_start_matches([' ', '\t']));
                    if !trailing.is_empty() {
                        return Err("trailing characters after flow collection");
                    }
                    return Ok(&trimmed[start..idx]);
                }
            }
            ',' | ':' => {
                expect_scalar = true;
            }
            ' ' | '\t' => {}
            _ => {
                expect_scalar = false;
            }
        }
    }
    Err("unterminated flow collection")
}

fn split_flow_items(inner: &str) -> std::result::Result<Vec<String>, &'static str> {
    let mut items = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    let mut expect_scalar = true;
    let mut depth_brace = 0usize;
    let mut depth_bracket = 0usize;
    let mut depth_paren = 0usize;

    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if escape {
            cur.push(ch);
            escape = false;
            continue;
        }
        if in_double {
            cur.push(ch);
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
                expect_scalar = false;
            }
            continue;
        }
        if in_single {
            cur.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                    continue;
                }
                in_single = false;
                expect_scalar = false;
            }
            continue;
        }
        if expect_scalar && ch == '\'' {
            in_single = true;
            expect_scalar = false;
            cur.push(ch);
            continue;
        }
        if expect_scalar && ch == '"' {
            in_double = true;
            expect_scalar = false;
            cur.push(ch);
            continue;
        }
        match ch {
            '{' => {
                depth_brace += 1;
                expect_scalar = true;
            }
            '}' => {
                if depth_brace == 0 {
                    return Err("unbalanced flow collection");
                }
                depth_brace -= 1;
                expect_scalar = false;
            }
            '[' => {
                depth_bracket += 1;
                expect_scalar = true;
            }
            ']' => {
                if depth_bracket == 0 {
                    return Err("unbalanced flow collection");
                }
                depth_bracket -= 1;
                expect_scalar = false;
            }
            '(' => {
                depth_paren += 1;
                expect_scalar = false;
            }
            ')' => {
                depth_paren = depth_paren.saturating_sub(1);
                expect_scalar = false;
            }
            ',' if depth_brace == 0 && depth_bracket == 0 && depth_paren == 0 => {
                items.push(std::mem::take(&mut cur));
                expect_scalar = true;
                continue;
            }
            ':' => {
                expect_scalar = true;
            }
            ' ' | '\t' => {}
            _ => {
                expect_scalar = false;
            }
        }
        cur.push(ch);
    }
    if in_single || in_double || depth_brace != 0 || depth_bracket != 0 || depth_paren != 0 {
        return Err("unbalanced flow collection");
    }
    if !cur.trim().is_empty() {
        items.push(cur);
    }
    Ok(items)
}

fn split_first_mapping_colon(line: &str) -> Option<(&str, &str)> {
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    let mut seen_key_char = false;
    let mut quoted_key_closed = false;
    let bytes = line.as_bytes();
    let mut chars = line.char_indices().peekable();
    while let Some((i, ch)) = chars.next() {
        if escape {
            escape = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
                quoted_key_closed = true;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                if chars.peek().is_some_and(|&(_, next)| next == '\'') {
                    chars.next();
                    continue;
                }
                in_single = false;
                quoted_key_closed = true;
            }
            continue;
        }
        if !seen_key_char {
            if ch == ' ' || ch == '\t' {
                continue;
            }
            seen_key_char = true;
            if ch == '\'' {
                in_single = true;
                continue;
            }
            if ch == '"' {
                in_double = true;
                continue;
            }
        }
        if ch == ':' {
            let next = bytes.get(i + 1).copied();
            // YAML 1.2 / JSON compatibility: a quoted key (`"k":"v"` / `'k':'v'`) allows `:` without trailing space.
            if quoted_key_closed || next.is_none() || matches!(next, Some(b' ' | b'\t')) {
                return Some((&line[..i], &line[i + 1..]));
            }
        } else if ch != ' ' && ch != '\t' {
            quoted_key_closed = false;
        }
    }
    None
}

fn parse_flow_metadata(
    raw: &str,
    strict: bool,
    diagnostics: &mut Vec<SkillDiscoveryDiagnostic>,
) -> std::result::Result<BTreeMap<String, String>, bool> {
    let inner = match extract_flow_inner(raw, '{', '}') {
        Ok(inner) => inner,
        Err(msg) => {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "invalid-metadata",
                format!("Malformed flow mapping for metadata: {msg}."),
                None,
                None,
            ));
            return Err(strict);
        }
    };
    let items = match split_flow_items(inner) {
        Ok(it) => it,
        Err(msg) => {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "invalid-metadata",
                msg,
                None,
                None,
            ));
            return Err(strict);
        }
    };
    let mut map = BTreeMap::new();
    let mut fatal = false;
    for item in items {
        let trimmed_item = item.trim();
        if trimmed_item.is_empty() {
            continue;
        }
        let Some((k_raw, v_raw)) = split_first_mapping_colon(trimmed_item) else {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "invalid-metadata",
                "Invalid key-value entry in inline metadata mapping.",
                None,
                None,
            ));
            if strict {
                fatal = true;
            }
            continue;
        };
        let key = match parse_scalar_value(k_raw) {
            Ok(k) if !k.is_empty() => k,
            _ => {
                diagnostics.push(diag(
                    if strict {
                        SkillDiagnosticSeverity::Error
                    } else {
                        SkillDiagnosticSeverity::Warning
                    },
                    "invalid-metadata",
                    "Invalid key in metadata mapping.",
                    None,
                    None,
                ));
                if strict {
                    fatal = true;
                }
                continue;
            }
        };
        let vt = v_raw.trim();
        if vt.starts_with('{') || vt.starts_with('[') {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "invalid-metadata",
                format!("Metadata key '{key}' must have a scalar string value, not a nested collection."),
                None,
                None,
            ));
            if strict {
                fatal = true;
            }
            continue;
        }
        match parse_scalar_value(vt) {
            Ok(val) => {
                map.insert(key, val);
            }
            Err(msg) => {
                diagnostics.push(diag(
                    if strict {
                        SkillDiagnosticSeverity::Error
                    } else {
                        SkillDiagnosticSeverity::Warning
                    },
                    "invalid-metadata",
                    format!("Metadata key '{key}' has invalid scalar: {msg}"),
                    None,
                    None,
                ));
                if strict {
                    fatal = true;
                }
            }
        }
    }
    if fatal { Err(true) } else { Ok(map) }
}

fn parse_flow_list(raw: &str) -> std::result::Result<Vec<String>, &'static str> {
    let inner = extract_flow_inner(raw, '[', ']')?;
    let items = split_flow_items(inner)?;
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('[') || trimmed.starts_with('{') {
            return Err("nested collections are not allowed in flow list");
        }
        let val = parse_scalar_value(trimmed)?;
        let vt = val.trim();
        if !vt.is_empty() {
            out.push(vt.to_owned());
        }
    }
    Ok(out)
}

fn is_valid_agentskills_name(name: &str) -> bool {
    let count = name.chars().count();
    if count == 0 || count > 64 {
        return false;
    }
    if name.starts_with('-') || name.ends_with('-') || name.contains("--") {
        return false;
    }
    name.chars()
        .all(|c| c.is_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Pure in-memory `SKILL.md` parser following `agentskills.io/specification` (zero filesystem I/O).
/// Never returns an error or panics on malformed YAML frontmatter; all issues are reported via `diagnostics`.
pub fn parse_skill_markdown(raw: &str, opts: &ParseSkillOptions) -> SkillMarkdownParseResult {
    let strict = opts.validation == SkillValidationMode::Strict;
    let mut diagnostics: Vec<SkillDiscoveryDiagnostic> = Vec::new();

    // 1. Strip optional UTF-8 BOM and normalize line endings.
    let no_bom = raw.strip_prefix('\u{FEFF}').unwrap_or(raw);
    let normalized = no_bom.replace("\r\n", "\n").replace('\r', "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();

    if lines.is_empty() || lines[0].starts_with([' ', '\t']) || lines[0].trim_end_matches([' ', '\t']) != "---" {
        diagnostics.push(diag(
            SkillDiagnosticSeverity::Error,
            "missing-frontmatter",
            "SKILL.md must begin with a YAML frontmatter '---' delimiter on line 1.",
            None,
            None,
        ));
        return SkillMarkdownParseResult {
            skill: None,
            diagnostics,
        };
    }

    // 2. Scan for top-level closing delimiter while tracking block scalars so indented `---` NEVER closes frontmatter.
    let mut close_idx: Option<usize> = None;
    let mut in_block: Option<(usize, Option<usize>)> = None; // (parent_indent, block_indent)
    for (idx, &line) in lines.iter().enumerate().skip(1) {
        if let Some((parent_indent, ref mut block_indent)) = in_block {
            if line.trim().is_empty() {
                continue;
            }
            let indent = leading_spaces(line);
            if indent > parent_indent && block_indent.is_none_or(|bi| indent >= bi) {
                if block_indent.is_none() {
                    *block_indent = Some(indent);
                }
                continue;
            }
            in_block = None;
        }

        if is_closing_delimiter(line) {
            close_idx = Some(idx);
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((_k, v_raw)) = split_first_mapping_colon(line)
            && let Some(hdr) = parse_block_scalar_header(v_raw)
        {
            let p_indent = leading_spaces(line);
            in_block = Some((p_indent, hdr.explicit_indent.map(|d| p_indent + d)));
        }
    }

    let Some(end_idx) = close_idx else {
        diagnostics.push(diag(
            SkillDiagnosticSeverity::Error,
            "unterminated-frontmatter",
            "YAML frontmatter is missing a closing '---' or '...' delimiter.",
            None,
            None,
        ));
        return SkillMarkdownParseResult {
            skill: None,
            diagnostics,
        };
    };

    let fm_lines = &lines[1..end_idx];
    let body = if end_idx + 1 < lines.len() {
        lines[end_idx + 1..].join("\n").trim().to_owned()
    } else {
        String::new()
    };

    // 3. Parse top-level frontmatter key-value pairs.
    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut license: Option<String> = None;
    let mut compatibility: Option<String> = None;
    let mut metadata: BTreeMap<String, String> = BTreeMap::new();
    let mut allowed_tools: Vec<String> = Vec::new();
    let mut has_error = false;
    let mut i = 0usize;

    while i < fm_lines.len() {
        let line = fm_lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        if leading_spaces(line) > 0 || line.starts_with('\t') {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "invalid-frontmatter",
                format!("Unexpected indented line in YAML frontmatter: '{trimmed}'"),
                None,
                None,
            ));
            has_error = true;
            i += 1;
            continue;
        }
        let Some((key_raw, val_raw)) = split_first_mapping_colon(line) else {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "invalid-frontmatter",
                format!("Invalid YAML frontmatter line (expected 'key: value'): '{trimmed}'"),
                None,
                None,
            ));
            has_error = true;
            i += 1;
            continue;
        };
        let key = match parse_scalar_value(key_raw) {
            Ok(k) if !k.is_empty() => k,
            _ => {
                diagnostics.push(diag(
                    SkillDiagnosticSeverity::Error,
                    "invalid-frontmatter",
                    "Empty or malformed frontmatter key.",
                    None,
                    None,
                ));
                has_error = true;
                i += 1;
                continue;
            }
        };

        let val_trimmed = strip_unquoted_comment(val_raw.trim_start_matches([' ', '\t']));
        let is_known = KNOWN_FRONTMATTER_KEYS.contains(&key.as_str());
        if !is_known {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "unknown-frontmatter-key",
                format!("Unknown frontmatter key '{key}'."),
                None,
                None,
            ));
            if strict {
                has_error = true;
            }
            // Skip block scalar or indented subtree belonging to this unknown key.
            if let Some(hdr) = parse_block_scalar_header(val_raw) {
                let (_, next_i) = collect_block_scalar(fm_lines, i + 1, 0, hdr);
                i = next_i;
            } else {
                i += 1;
                if val_trimmed.is_empty() {
                    while i < fm_lines.len() {
                        let nl = fm_lines[i];
                        let nt = nl.trim();
                        if nt.is_empty()
                            || nt.starts_with('#')
                            || leading_spaces(nl) > 0
                            || has_tab_indent(nl)
                            || is_yaml_seq_item_line(nt)
                        {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                }
            }
            continue;
        }

        match key.as_str() {
            "name" | "description" | "license" | "compatibility" => {
                let parsed_str = if let Some(hdr) = parse_block_scalar_header(val_raw) {
                    let (text, next_i) = collect_block_scalar(fm_lines, i + 1, 0, hdr);
                    i = next_i;
                    text
                } else if val_trimmed.is_empty() {
                    i += 1;
                    // Reject indented collection or zero-indent sequence for scalar string fields.
                    let mut had_nested = false;
                    while i < fm_lines.len() {
                        let nl = fm_lines[i];
                        let nt = nl.trim();
                        if nt.is_empty() || nt.starts_with('#') {
                            i += 1;
                            continue;
                        }
                        if leading_spaces(nl) > 0
                            || has_tab_indent(nl)
                            || is_yaml_seq_item_line(nt)
                        {
                            had_nested = true;
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    if had_nested {
                        diagnostics.push(diag(
                            SkillDiagnosticSeverity::Error,
                            "invalid-frontmatter",
                            format!("Frontmatter field '{key}' must be a scalar string."),
                            None,
                            None,
                        ));
                        has_error = true;
                        continue;
                    }
                    String::new()
                } else {
                    i += 1;
                    match parse_scalar_value(val_raw) {
                        Ok(s) => s,
                        Err(msg) => {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                "invalid-frontmatter",
                                format!("Malformed value for '{key}': {msg}"),
                                None,
                                None,
                            ));
                            has_error = true;
                            continue;
                        }
                    }
                };
                match key.as_str() {
                    "name" => name = Some(parsed_str),
                    "description" => description = Some(parsed_str),
                    "license" => {
                        let t = parsed_str.trim().to_owned();
                        if !t.is_empty() {
                            license = Some(t);
                        }
                    }
                    "compatibility" => compatibility = Some(parsed_str),
                    _ => {}
                }
            }
            "metadata" => {
                if val_trimmed.starts_with('{') {
                    i += 1;
                    match parse_flow_metadata(val_raw, strict, &mut diagnostics) {
                        Ok(map) => metadata = map,
                        Err(fatal) => {
                            if fatal {
                                has_error = true;
                            }
                        }
                    }
                } else if !val_trimmed.is_empty() {
                    i += 1;
                    diagnostics.push(diag(
                        if strict {
                            SkillDiagnosticSeverity::Error
                        } else {
                            SkillDiagnosticSeverity::Warning
                        },
                        "invalid-metadata",
                        "Frontmatter 'metadata' must be a 1-level string map.",
                        None,
                        None,
                    ));
                    if strict {
                        has_error = true;
                    }
                } else {
                    i += 1;
                    let mut map_indent: Option<usize> = None;
                    let mut reported_seq = false;
                    while i < fm_lines.len() {
                        let ml = fm_lines[i];
                        let mt = ml.trim();
                        if mt.is_empty() || mt.starts_with('#') {
                            i += 1;
                            continue;
                        }
                        if has_tab_indent(ml) {
                            diagnostics.push(diag(
                                if strict {
                                    SkillDiagnosticSeverity::Error
                                } else {
                                    SkillDiagnosticSeverity::Warning
                                },
                                "invalid-metadata",
                                "Tab indentation is not allowed inside 'metadata'.",
                                None,
                                None,
                            ));
                            if strict {
                                has_error = true;
                            }
                            i += 1;
                            continue;
                        }
                        let ind = leading_spaces(ml);
                        if ind == 0 {
                            if is_yaml_seq_item_line(mt) {
                                if !reported_seq {
                                    diagnostics.push(diag(
                                        if strict {
                                            SkillDiagnosticSeverity::Error
                                        } else {
                                            SkillDiagnosticSeverity::Warning
                                        },
                                        "invalid-metadata",
                                        "Frontmatter 'metadata' must be a mapping, not a list.",
                                        None,
                                        None,
                                    ));
                                    if strict {
                                        has_error = true;
                                    }
                                    reported_seq = true;
                                }
                                i += 1;
                                while i < fm_lines.len() {
                                    let cont = fm_lines[i];
                                    let ct = cont.trim();
                                    if ct.is_empty()
                                        || ct.starts_with('#')
                                        || leading_spaces(cont) > 0
                                        || has_tab_indent(cont)
                                    {
                                        i += 1;
                                    } else {
                                        break;
                                    }
                                }
                                continue;
                            }
                            break;
                        }
                        let expected_ind = *map_indent.get_or_insert(ind);
                        if ind != expected_ind {
                            // Unexpected nested indentation under metadata.
                            diagnostics.push(diag(
                                if strict {
                                    SkillDiagnosticSeverity::Error
                                } else {
                                    SkillDiagnosticSeverity::Warning
                                },
                                "invalid-metadata",
                                "Nested non-scalar structure inside 'metadata' is not allowed.",
                                None,
                                None,
                            ));
                            if strict {
                                has_error = true;
                            }
                            i += 1;
                            continue;
                        }
                        if is_yaml_seq_item_line(mt) {
                            if !reported_seq {
                                diagnostics.push(diag(
                                    if strict {
                                        SkillDiagnosticSeverity::Error
                                    } else {
                                        SkillDiagnosticSeverity::Warning
                                    },
                                    "invalid-metadata",
                                    "Frontmatter 'metadata' must be a mapping, not a list.",
                                    None,
                                    None,
                                ));
                                if strict {
                                    has_error = true;
                                }
                                reported_seq = true;
                            }
                            i += 1;
                            continue;
                        }
                        let Some((mk_raw, mv_raw)) = split_first_mapping_colon(mt) else {
                            diagnostics.push(diag(
                                if strict {
                                    SkillDiagnosticSeverity::Error
                                } else {
                                    SkillDiagnosticSeverity::Warning
                                },
                                "invalid-metadata",
                                format!("Malformed metadata line: '{mt}'"),
                                None,
                                None,
                            ));
                            if strict {
                                has_error = true;
                            }
                            i += 1;
                            continue;
                        };
                        let mk = match parse_scalar_value(mk_raw) {
                            Ok(k) if !k.is_empty() => k,
                            _ => {
                                diagnostics.push(diag(
                                    if strict {
                                        SkillDiagnosticSeverity::Error
                                    } else {
                                        SkillDiagnosticSeverity::Warning
                                    },
                                    "invalid-metadata",
                                    "Malformed key inside 'metadata'.",
                                    None,
                                    None,
                                ));
                                if strict {
                                    has_error = true;
                                }
                                i += 1;
                                continue;
                            }
                        };
                        let mv_trimmed =
                            strip_unquoted_comment(mv_raw.trim_start_matches([' ', '\t']));
                        if let Some(hdr) = parse_block_scalar_header(mv_raw) {
                            let (text, next_i) =
                                collect_block_scalar(fm_lines, i + 1, expected_ind, hdr);
                            metadata.insert(mk, text);
                            i = next_i;
                        } else if mv_trimmed.starts_with('{') || mv_trimmed.starts_with('[') {
                            diagnostics.push(diag(
                                if strict {
                                    SkillDiagnosticSeverity::Error
                                } else {
                                    SkillDiagnosticSeverity::Warning
                                },
                                "invalid-metadata",
                                format!(
                                    "Metadata key '{mk}' must have a scalar string value, not a nested collection."
                                ),
                                None,
                                None,
                            ));
                            if strict {
                                has_error = true;
                            }
                            i += 1;
                        } else if mv_trimmed.is_empty() {
                            // Check if nested indented mapping/list or tab-indented child follows!
                            i += 1;
                            let mut has_nested = false;
                            let mut had_tab = false;
                            while i < fm_lines.len() {
                                let nl = fm_lines[i];
                                let nt = nl.trim();
                                if nt.is_empty() || nt.starts_with('#') {
                                    i += 1;
                                    continue;
                                }
                                if has_tab_indent(nl) {
                                    had_tab = true;
                                    i += 1;
                                    continue;
                                }
                                let n_ind = leading_spaces(nl);
                                if n_ind > expected_ind
                                    || (n_ind == expected_ind && is_yaml_seq_item_line(nt))
                                {
                                    has_nested = true;
                                    i += 1;
                                } else {
                                    break;
                                }
                            }
                            if had_tab {
                                diagnostics.push(diag(
                                    if strict {
                                        SkillDiagnosticSeverity::Error
                                    } else {
                                        SkillDiagnosticSeverity::Warning
                                    },
                                    "invalid-metadata",
                                    format!(
                                        "Tab indentation under metadata key '{mk}' is not allowed."
                                    ),
                                    None,
                                    None,
                                ));
                                if strict {
                                    has_error = true;
                                }
                            } else if has_nested {
                                diagnostics.push(diag(
                                    if strict {
                                        SkillDiagnosticSeverity::Error
                                    } else {
                                        SkillDiagnosticSeverity::Warning
                                    },
                                    "invalid-metadata",
                                    format!(
                                        "Metadata key '{mk}' has a nested non-scalar value which is not allowed."
                                    ),
                                    None,
                                    None,
                                ));
                                if strict {
                                    has_error = true;
                                }
                            } else {
                                metadata.insert(mk, String::new());
                            }
                        } else {
                            match parse_scalar_value(mv_raw) {
                                Ok(v) => {
                                    metadata.insert(mk, v);
                                }
                                Err(msg) => {
                                    diagnostics.push(diag(
                                        if strict {
                                            SkillDiagnosticSeverity::Error
                                        } else {
                                            SkillDiagnosticSeverity::Warning
                                        },
                                        "invalid-metadata",
                                        format!("Metadata key '{mk}' has malformed value: {msg}"),
                                        None,
                                        None,
                                    ));
                                    if strict {
                                        has_error = true;
                                    }
                                }
                            }
                            i += 1;
                        }
                    }
                }
            }
            "allowed-tools" => {
                if let Some(hdr) = parse_block_scalar_header(val_raw) {
                    let (text, next_i) = collect_block_scalar(fm_lines, i + 1, 0, hdr);
                    i = next_i;
                    allowed_tools = split_allowed_tools(&text);
                } else if val_trimmed.starts_with('[') {
                    i += 1;
                    match parse_flow_list(val_raw) {
                        Ok(list) => allowed_tools = list,
                        Err(msg) => {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                "invalid-frontmatter",
                                format!("Malformed allowed-tools list: {msg}"),
                                None,
                                None,
                            ));
                            has_error = true;
                        }
                    }
                } else if val_trimmed.is_empty() {
                    i += 1;
                    let mut list = Vec::new();
                    let mut seq_indent: Option<usize> = None;
                    while i < fm_lines.len() {
                        let sl = fm_lines[i];
                        let st = sl.trim();
                        if st.is_empty() || st.starts_with('#') {
                            i += 1;
                            continue;
                        }
                        if has_tab_indent(sl) {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                "invalid-frontmatter",
                                "Tab indentation is not allowed in allowed-tools list.",
                                None,
                                None,
                            ));
                            has_error = true;
                            i += 1;
                            continue;
                        }
                        let ind = leading_spaces(sl);
                        if ind == 0 && !is_yaml_seq_item_line(st) {
                            break;
                        }
                        let expected_ind = *seq_indent.get_or_insert(ind);
                        if ind < expected_ind {
                            break;
                        }
                        if let Some(rest) = st
                            .strip_prefix("- ")
                            .or_else(|| st.strip_prefix("-\t"))
                        {
                            match parse_scalar_value(rest) {
                                Ok(item) => {
                                    let it = item.trim();
                                    if !it.is_empty() {
                                        list.push(it.to_owned());
                                    }
                                }
                                Err(msg) => {
                                    diagnostics.push(diag(
                                        SkillDiagnosticSeverity::Error,
                                        "invalid-frontmatter",
                                        format!("Malformed allowed-tools item: {msg}"),
                                        None,
                                        None,
                                    ));
                                    has_error = true;
                                }
                            }
                        } else if st == "-" {
                            // Empty YAML sequence item; skip cleanly.
                        } else {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                "invalid-frontmatter",
                                format!("Expected YAML list item under allowed-tools, got '{st}'"),
                                None,
                                None,
                            ));
                            has_error = true;
                        }
                        i += 1;
                    }
                    allowed_tools = list;
                } else {
                    i += 1;
                    match parse_scalar_value(val_raw) {
                        Ok(s) => allowed_tools = split_allowed_tools(&s),
                        Err(msg) => {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                "invalid-frontmatter",
                                format!("Malformed allowed-tools value: {msg}"),
                                None,
                                None,
                            ));
                            has_error = true;
                        }
                    }
                }
            }
            _ => {
                i += 1;
            }
        }
    }

    // 4. Validate parsed fields per agentskills.io + lenient/strict modes.
    let norm_name = name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    match &norm_name {
        None => {
            diagnostics.push(diag(
                if strict {
                    SkillDiagnosticSeverity::Error
                } else {
                    SkillDiagnosticSeverity::Warning
                },
                "missing-name",
                "Frontmatter is missing required 'name' field.",
                None,
                None,
            ));
            if strict {
                has_error = true;
            }
        }
        Some(nm) => {
            if !is_valid_agentskills_name(nm) {
                diagnostics.push(diag(
                    if strict {
                        SkillDiagnosticSeverity::Error
                    } else {
                        SkillDiagnosticSeverity::Warning
                    },
                    "invalid-skill-name",
                    format!(
                        "Skill name '{nm}' does not satisfy agentskills.io naming rules (1–64 lowercase chars/digits/single hyphens)."
                    ),
                    None,
                    Some(nm.clone()),
                ));
                if strict {
                    has_error = true;
                }
            }
            if !nm.is_ascii() {
                diagnostics.push(diag(
                    SkillDiagnosticSeverity::Warning,
                    "non-ascii-skill-name",
                    format!(
                        "Skill name '{nm}' contains non-ASCII characters; Solaris runtime SKILL_ID requires pure ASCII."
                    ),
                    None,
                    Some(nm.clone()),
                ));
            }
        }
    }

    let norm_desc = description
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_owned();
    if norm_desc.is_empty() {
        // Missing or blank description is ALWAYS an error in both lenient and strict modes!
        diagnostics.push(diag(
            SkillDiagnosticSeverity::Error,
            "missing-description",
            "Frontmatter is missing a non-empty 'description' field.",
            None,
            norm_name.clone(),
        ));
        has_error = true;
    } else if norm_desc.chars().count() > 1024 {
        diagnostics.push(diag(
            if strict {
                SkillDiagnosticSeverity::Error
            } else {
                SkillDiagnosticSeverity::Warning
            },
            "description-too-long",
            "Frontmatter 'description' exceeds 1024 characters.",
            None,
            norm_name.clone(),
        ));
        if strict {
            has_error = true;
        }
    }

    let norm_compat = match compatibility {
        Some(raw_c) => {
            let tc = raw_c.trim().to_owned();
            if tc.is_empty() || tc.chars().count() > 500 {
                diagnostics.push(diag(
                    if strict {
                        SkillDiagnosticSeverity::Error
                    } else {
                        SkillDiagnosticSeverity::Warning
                    },
                    "invalid-compatibility",
                    "Frontmatter 'compatibility' must be 1–500 characters.",
                    None,
                    norm_name.clone(),
                ));
                if strict {
                    has_error = true;
                }
            }
            if tc.is_empty() { None } else { Some(tc) }
        }
        None => None,
    };

    if body.is_empty() {
        diagnostics.push(diag(
            if strict {
                SkillDiagnosticSeverity::Error
            } else {
                SkillDiagnosticSeverity::Warning
            },
            "empty-skill-body",
            "SKILL.md has an empty Markdown body after frontmatter.",
            None,
            norm_name.clone(),
        ));
        if strict {
            has_error = true;
        }
    }

    if has_error {
        return SkillMarkdownParseResult {
            skill: None,
            diagnostics,
        };
    }

    SkillMarkdownParseResult {
        skill: Some(ParsedSkill {
            name: norm_name,
            description: norm_desc,
            body,
            license,
            compatibility: norm_compat,
            metadata,
            allowed_tools,
        }),
        diagnostics,
    }
}

fn find_exact_skill_md(dir: &Path) -> std::io::Result<Option<PathBuf>> {
    for entry_res in fs::read_dir(dir)? {
        let entry = entry_res?;
        if entry.file_name().to_str() == Some("SKILL.md") {
            return Ok(Some(entry.path()));
        }
    }
    Ok(None)
}

fn classify_resource_kind(rel_posix: &str) -> SkillResourceKind {
    if rel_posix.starts_with("scripts/") {
        SkillResourceKind::Script
    } else if rel_posix.starts_with("references/") {
        SkillResourceKind::Reference
    } else if rel_posix.starts_with("assets/") {
        SkillResourceKind::Asset
    } else {
        SkillResourceKind::Other
    }
}

fn enumerate_skill_resources(
    skill_dir: &Path,
    ignore_dirs: &HashSet<&str>,
    max_resources: usize,
    diagnostics: &mut Vec<SkillDiscoveryDiagnostic>,
    skill_id: Option<&str>,
) -> (Vec<SkillResourceEntry>, bool) {
    let mut entries: Vec<SkillResourceEntry> = Vec::new();
    let mut stack: Vec<(PathBuf, Vec<String>)> = vec![(skill_dir.to_path_buf(), Vec::new())];

    while let Some((cur_dir, rel_parts)) = stack.pop() {
        let Ok(read) = fs::read_dir(&cur_dir) else {
            continue;
        };
        let mut children: Vec<(String, PathBuf)> = Vec::new();
        for item in read.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            children.push((name, item.path()));
        }
        // Sort ascending; push subdirs in reverse so DFS visits in ascending UTF-8 order.
        children.sort_by(|a, b| a.0.cmp(&b.0));

        let mut subdirs: Vec<(PathBuf, Vec<String>)> = Vec::new();
        for (name, path) in children {
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                diagnostics.push(diag(
                    SkillDiagnosticSeverity::Warning,
                    "symlink-skipped",
                    format!("Skipped symlink inside skill directory: {}", path.display()),
                    Some(path.display().to_string()),
                    skill_id.map(str::to_owned),
                ));
                continue;
            }
            if meta.is_dir() {
                if ignore_dirs.contains(name.as_str()) {
                    continue;
                }
                let mut next_parts = rel_parts.clone();
                next_parts.push(name);
                subdirs.push((path, next_parts));
            } else if meta.is_file() {
                if rel_parts.is_empty() && name == "SKILL.md" {
                    continue;
                }
                let mut file_parts = rel_parts.clone();
                file_parts.push(name);
                let rel_posix = file_parts.join("/");
                entries.push(SkillResourceEntry {
                    kind: classify_resource_kind(&rel_posix),
                    path: rel_posix,
                    bytes: meta.len(),
                });
            }
        }
        for sd in subdirs.into_iter().rev() {
            stack.push(sd);
        }
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let truncated = entries.len() > max_resources;
    if truncated {
        entries.truncate(max_resources);
    }
    (entries, truncated)
}

/// Parse a single `agentskills.io` skill directory containing exact `"SKILL.md"` and optional
/// bundled resource entries (without reading resource contents and without following symlinks).
///
/// Returns `Err(Error::new("invalid-skill", 400))` if `dir_path` does not exist, is not a directory,
/// or is a symlink. Missing `"SKILL.md"`, symlinked `"SKILL.md"`, or frontmatter errors return
/// `Ok(SkillDirParseResult { skill: None, diagnostics })`.
pub fn parse_skill_dir(
    dir_path: impl AsRef<Path>,
    opts: &ParseSkillOptions,
) -> Result<SkillDirParseResult> {
    let default_ignores: HashSet<&str> = DEFAULT_SKILL_IGNORE_DIRS.iter().copied().collect();
    parse_skill_dir_with_ignores(dir_path.as_ref(), opts, &default_ignores)
}

fn parse_skill_dir_with_ignores(
    dir: &Path,
    opts: &ParseSkillOptions,
    ignore_set: &HashSet<&str>,
) -> Result<SkillDirParseResult> {
    let meta = fs::symlink_metadata(dir).map_err(|_| {
        Error::new("invalid-skill", 400)
            .with_details(json!({"path": dir.display().to_string(), "reason": "not-found"}))
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(Error::new("invalid-skill", 400).with_details(json!({
            "path": dir.display().to_string(),
            "reason": if meta.file_type().is_symlink() { "symlink-not-allowed" } else { "not-a-directory" },
        })));
    }

    let strict = opts.validation == SkillValidationMode::Strict;
    let mut diagnostics: Vec<SkillDiscoveryDiagnostic> = Vec::new();
    let skill_md_path = match find_exact_skill_md(dir) {
        Ok(Some(p)) => p,
        Ok(None) => {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "missing-skill-md",
                format!("Directory '{}' does not contain exact 'SKILL.md'.", dir.display()),
                Some(dir.display().to_string()),
                None,
            ));
            return Ok(SkillDirParseResult {
                skill: None,
                diagnostics,
            });
        }
        Err(_) => {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "unreadable-file",
                format!("Failed to read directory '{}'.", dir.display()),
                Some(dir.display().to_string()),
                None,
            ));
            return Ok(SkillDirParseResult {
                skill: None,
                diagnostics,
            });
        }
    };

    let md_meta = match fs::symlink_metadata(&skill_md_path) {
        Ok(m) => m,
        Err(_) => {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "unreadable-file",
                format!("Failed to stat '{}'.", skill_md_path.display()),
                Some(skill_md_path.display().to_string()),
                None,
            ));
            return Ok(SkillDirParseResult {
                skill: None,
                diagnostics,
            });
        }
    };
    if md_meta.file_type().is_symlink() {
        diagnostics.push(diag(
            SkillDiagnosticSeverity::Warning,
            "symlink-skipped",
            format!("Skipped symlinked SKILL.md at '{}'.", skill_md_path.display()),
            Some(skill_md_path.display().to_string()),
            None,
        ));
        return Ok(SkillDirParseResult {
            skill: None,
            diagnostics,
        });
    }
    if !md_meta.is_file() {
        diagnostics.push(diag(
            SkillDiagnosticSeverity::Error,
            "unreadable-file",
            format!("'{}' is not a regular file.", skill_md_path.display()),
            Some(skill_md_path.display().to_string()),
            None,
        ));
        return Ok(SkillDirParseResult {
            skill: None,
            diagnostics,
        });
    }

    let raw = match fs::read_to_string(&skill_md_path) {
        Ok(s) => s,
        Err(_) => {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Error,
                "unreadable-file",
                format!("Failed to read UTF-8 content from '{}'.", skill_md_path.display()),
                Some(skill_md_path.display().to_string()),
                None,
            ));
            return Ok(SkillDirParseResult {
                skill: None,
                diagnostics,
            });
        }
    };

    let parsed_res = parse_skill_markdown(&raw, opts);
    let file_path_str = skill_md_path.display().to_string();
    for mut d in parsed_res.diagnostics {
        if d.path.is_none() {
            d.path = Some(file_path_str.clone());
        }
        diagnostics.push(d);
    }
    let Some(parsed) = parsed_res.skill else {
        return Ok(SkillDirParseResult {
            skill: None,
            diagnostics,
        });
    };

    let dir_name = dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_owned();

    let resolved_name = match parsed.name {
        Some(nm) => {
            if !dir_name.is_empty() && nm != dir_name {
                diagnostics.push(diag(
                    if strict {
                        SkillDiagnosticSeverity::Error
                    } else {
                        SkillDiagnosticSeverity::Warning
                    },
                    "name-dir-mismatch",
                    format!("Frontmatter name '{nm}' does not match directory name '{dir_name}'."),
                    Some(file_path_str.clone()),
                    Some(nm.clone()),
                ));
                if strict {
                    return Ok(SkillDirParseResult {
                        skill: None,
                        diagnostics,
                    });
                }
            }
            nm
        }
        None => dir_name.clone(),
    };

    let (resources, resources_truncated) = enumerate_skill_resources(
        dir,
        ignore_set,
        opts.max_resources_per_skill,
        &mut diagnostics,
        Some(&resolved_name),
    );
    let sha256 = format!("{:x}", Sha256::digest(parsed.body.as_bytes()));
    let root_dir = dir.parent().unwrap_or(dir).to_path_buf();

    Ok(SkillDirParseResult {
        skill: Some(DiscoveredSkill {
            id: resolved_name.clone(),
            name: resolved_name,
            description: parsed.description,
            body: parsed.body,
            sha256,
            license: parsed.license,
            compatibility: parsed.compatibility,
            metadata: parsed.metadata,
            allowed_tools: parsed.allowed_tools,
            resources,
            resources_truncated,
            root_dir,
            skill_dir: dir.to_path_buf(),
            file_path: skill_md_path,
        }),
        diagnostics,
    })
}

/// Discover `agentskills.io` skill directories across one or more ordered root directories.
///
/// - Immediately returns `Err(Error::new("invalid-skill-id", 400))` if `opts.id_prefix` is invalid.
/// - Missing roots emit a `Warning` `"root-not-found"` diagnostic and scanning continues.
/// - Never follows symlinks (`Warning` `"symlink-skipped"`), skips ignored directories, bounds
///   traversal by `max_depth` and `max_directories`, stops descending inside a skill directory,
///   and skips skills with empty bodies (`Error` `"empty-skill-body"`) or invalid derived `SKILL_ID`
///   (`Error` `"invalid-skill-id"`).
pub fn discover_skills<P: AsRef<Path>>(
    roots: &[P],
    opts: &DiscoverSkillsOptions,
) -> Result<SkillDiscoveryResult> {
    if let Some(ref prefix) = opts.id_prefix
        && !is_valid_skill_id(prefix)
    {
        return Err(
            Error::new("invalid-skill-id", 400).with_details(json!({"idPrefix": prefix})),
        );
    }

    let ignore_set: HashSet<&str> = opts.ignore_dirs.iter().map(String::as_str).collect();
    let parse_opts = ParseSkillOptions {
        validation: opts.validation,
        max_resources_per_skill: opts.max_resources_per_skill,
    };

    let mut diagnostics: Vec<SkillDiscoveryDiagnostic> = Vec::new();
    let mut skills_by_id: BTreeMap<String, DiscoveredSkill> = BTreeMap::new();
    let mut errored_duplicate_ids: HashSet<String> = HashSet::new();
    let mut dirs_visited: usize = 0;
    let mut dir_limit_warned = false;

    for root_ref in roots {
        let root = root_ref.as_ref();
        let meta = match fs::symlink_metadata(root) {
            Ok(m) => m,
            Err(_) => {
                diagnostics.push(diag(
                    SkillDiagnosticSeverity::Warning,
                    "root-not-found",
                    format!("Skill discovery root not found: '{}'.", root.display()),
                    Some(root.display().to_string()),
                    None,
                ));
                continue;
            }
        };
        if meta.file_type().is_symlink() {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Warning,
                "symlink-skipped",
                format!("Skipped symlinked discovery root: '{}'.", root.display()),
                Some(root.display().to_string()),
                None,
            ));
            continue;
        }
        if !meta.is_dir() {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Warning,
                "root-not-found",
                format!("Skill discovery root is not a directory: '{}'.", root.display()),
                Some(root.display().to_string()),
                None,
            ));
            continue;
        }

        // Check root-level SKILL.md -> ignore & warn, still scan subdirectories.
        if let Ok(Some(root_md)) = find_exact_skill_md(root) {
            diagnostics.push(diag(
                SkillDiagnosticSeverity::Warning,
                "root-skill-ignored",
                format!(
                    "Ignored SKILL.md placed directly inside root directory '{}'; skills must reside in subdirectories.",
                    root.display()
                ),
                Some(root_md.display().to_string()),
                None,
            ));
        }

        // Seed DFS stack with immediate child directories of `root` at depth 1 (UTF-8 codepoint order).
        let mut stack: Vec<(PathBuf, Vec<String>, usize)> = Vec::new();
        if let Ok(read) = fs::read_dir(root) {
            let mut top_entries: Vec<(String, PathBuf)> = read
                .flatten()
                .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
                .collect();
            top_entries.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, path) in top_entries.into_iter().rev() {
                let Ok(cm) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if cm.file_type().is_symlink() {
                    diagnostics.push(diag(
                        SkillDiagnosticSeverity::Warning,
                        "symlink-skipped",
                        format!("Skipped symlink during skill discovery: '{}'.", path.display()),
                        Some(path.display().to_string()),
                        None,
                    ));
                    continue;
                }
                if cm.is_dir() && !ignore_set.contains(name.as_str()) {
                    stack.push((path, vec![name], 1));
                }
            }
        }

        while let Some((cur_dir, rel_parts, depth)) = stack.pop() {
            if depth > opts.max_depth {
                diagnostics.push(diag(
                    SkillDiagnosticSeverity::Warning,
                    "scan-limit-reached",
                    format!(
                        "Reached max_depth ({}) while scanning '{}'.",
                        opts.max_depth,
                        cur_dir.display()
                    ),
                    Some(cur_dir.display().to_string()),
                    None,
                ));
                continue;
            }
            if dirs_visited >= opts.max_directories {
                if !dir_limit_warned {
                    dir_limit_warned = true;
                    diagnostics.push(diag(
                        SkillDiagnosticSeverity::Warning,
                        "scan-limit-reached",
                        format!(
                            "Reached max_directories ({}) during skill discovery.",
                            opts.max_directories
                        ),
                        Some(cur_dir.display().to_string()),
                        None,
                    ));
                }
                break;
            }
            dirs_visited += 1;

            match find_exact_skill_md(&cur_dir) {
                Ok(Some(_)) => {
                    // Found a skill directory -> parse it and STOP descending further!
                    match parse_skill_dir_with_ignores(&cur_dir, &parse_opts, &ignore_set) {
                        Ok(mut dir_res) => {
                            let Some(mut skill) = dir_res.skill else {
                                diagnostics.extend(dir_res.diagnostics);
                                continue;
                            };

                            // discover_skills ALWAYS requires non-empty body in both lenient & strict modes.
                            if skill.body.trim().is_empty() {
                                let mut upgraded = false;
                                for d in &mut dir_res.diagnostics {
                                    if d.code == "empty-skill-body" {
                                        d.severity = SkillDiagnosticSeverity::Error;
                                        upgraded = true;
                                    }
                                }
                                if !upgraded {
                                    dir_res.diagnostics.push(diag(
                                        SkillDiagnosticSeverity::Error,
                                        "empty-skill-body",
                                        "Discovered SKILL.md has an empty body and was skipped.",
                                        Some(skill.file_path.display().to_string()),
                                        Some(skill.name.clone()),
                                    ));
                                }
                                diagnostics.extend(dir_res.diagnostics);
                                continue;
                            }

                            diagnostics.extend(dir_res.diagnostics);

                            let base_id = match opts.id_strategy {
                                SkillIdStrategy::RelativePath => rel_parts.join("/"),
                                SkillIdStrategy::Name => skill.name.clone(),
                            };
                            let derived_id = match &opts.id_prefix {
                                Some(pref) => format!("{pref}/{base_id}"),
                                None => base_id,
                            };

                            if !is_valid_skill_id(&derived_id) {
                                diagnostics.push(diag(
                                    SkillDiagnosticSeverity::Error,
                                    "invalid-skill-id",
                                    format!(
                                        "Derived skill ID '{derived_id}' is not a valid ASCII SKILL_ID."
                                    ),
                                    Some(skill.file_path.display().to_string()),
                                    Some(derived_id),
                                ));
                                continue;
                            }

                            skill.id = derived_id.clone();
                            skill.root_dir = root.to_path_buf();

                            if skills_by_id.contains_key(&derived_id)
                                || errored_duplicate_ids.contains(&derived_id)
                            {
                                match opts.on_duplicate {
                                    SkillDuplicatePolicy::FirstWins => {
                                        diagnostics.push(diag(
                                            SkillDiagnosticSeverity::Warning,
                                            "duplicate-skill-id",
                                            format!(
                                                "Duplicate skill ID '{derived_id}' skipped (first-wins)."
                                            ),
                                            Some(skill.file_path.display().to_string()),
                                            Some(derived_id),
                                        ));
                                    }
                                    SkillDuplicatePolicy::LastWins => {
                                        diagnostics.push(diag(
                                            SkillDiagnosticSeverity::Warning,
                                            "duplicate-skill-id",
                                            format!(
                                                "Duplicate skill ID '{derived_id}' replaced earlier entry (last-wins)."
                                            ),
                                            Some(skill.file_path.display().to_string()),
                                            Some(derived_id.clone()),
                                        ));
                                        skills_by_id.insert(derived_id, skill);
                                    }
                                    SkillDuplicatePolicy::Error => {
                                        diagnostics.push(diag(
                                            SkillDiagnosticSeverity::Error,
                                            "duplicate-skill-id",
                                            format!(
                                                "Duplicate skill ID '{derived_id}' rejected (on_duplicate=error)."
                                            ),
                                            Some(skill.file_path.display().to_string()),
                                            Some(derived_id.clone()),
                                        ));
                                        skills_by_id.remove(&derived_id);
                                        errored_duplicate_ids.insert(derived_id);
                                    }
                                }
                            } else {
                                skills_by_id.insert(derived_id, skill);
                            }
                        }
                        Err(err) => {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Error,
                                &err.code,
                                format!("Failed to parse skill directory '{}'.", cur_dir.display()),
                                Some(cur_dir.display().to_string()),
                                None,
                            ));
                        }
                    }
                }
                Ok(None) => {
                    let Ok(read) = fs::read_dir(&cur_dir) else {
                        continue;
                    };
                    let mut children: Vec<(String, PathBuf)> = read
                        .flatten()
                        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
                        .collect();
                    children.sort_by(|a, b| a.0.cmp(&b.0));
                    for (name, path) in children.into_iter().rev() {
                        let Ok(cm) = fs::symlink_metadata(&path) else {
                            continue;
                        };
                        if cm.file_type().is_symlink() {
                            diagnostics.push(diag(
                                SkillDiagnosticSeverity::Warning,
                                "symlink-skipped",
                                format!(
                                    "Skipped symlink during skill discovery: '{}'.",
                                    path.display()
                                ),
                                Some(path.display().to_string()),
                                None,
                            ));
                            continue;
                        }
                        if cm.is_dir() && !ignore_set.contains(name.as_str()) {
                            let mut next_rel = rel_parts.clone();
                            next_rel.push(name);
                            stack.push((path, next_rel, depth + 1));
                        }
                    }
                }
                Err(_) => {
                    diagnostics.push(diag(
                        SkillDiagnosticSeverity::Warning,
                        "unreadable-file",
                        format!("Failed to read directory '{}'.", cur_dir.display()),
                        Some(cur_dir.display().to_string()),
                        None,
                    ));
                }
            }
        }
    }

    Ok(SkillDiscoveryResult {
        skills: skills_by_id.into_values().collect(),
        diagnostics,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_markdown_handles_bom_crlf_block_scalar_with_dashes_quotes_colons_and_allowed_tools() {
        let raw = concat!(
            "\u{FEFF}---\r\n",
            "name: jvm-audit\r\n",
            "description: |\r\n",
            "  Use this skill when: auditing JVM.\r\n",
            "  ---\r\n",
            "  Still inside description!\r\n",
            "license: 'MIT ''custom'''\r\n",
            "compatibility: \"Requires JDK >= 17\\nLinux/macOS\"\r\n",
            "metadata:\r\n",
            "  author: alice\r\n",
            "  tier: \"prod\"\r\n",
            "allowed-tools: Bash(git status) Read Write(src/*.rs)\r\n",
            "---\r\n",
            "# JVM Audit\r\n",
            "Check bytecode.\r\n",
        );

        let res = parse_skill_markdown(raw, &ParseSkillOptions::default());
        assert!(res.diagnostics.is_empty(), "diags: {:?}", res.diagnostics);
        let sk = res.skill.expect("skill parsed");
        assert_eq!(sk.name.as_deref(), Some("jvm-audit"));
        assert!(sk.description.contains("Use this skill when: auditing JVM."));
        assert!(sk.description.contains("\n---\nStill inside description!"));
        assert_eq!(sk.license.as_deref(), Some("MIT 'custom'"));
        assert_eq!(sk.compatibility.as_deref(), Some("Requires JDK >= 17\nLinux/macOS"));
        assert_eq!(sk.metadata.get("author").map(String::as_str), Some("alice"));
        assert_eq!(sk.metadata.get("tier").map(String::as_str), Some("prod"));
        assert_eq!(
            sk.allowed_tools,
            vec!["Bash(git status)", "Read", "Write(src/*.rs)"]
        );
        assert_eq!(sk.body, "# JVM Audit\nCheck bytecode.");
    }

    #[test]
    fn parse_markdown_rejects_missing_description_and_non_scalar_metadata() {
        let missing_desc = "---\nname: test\n---\nBody\n";
        let r1 = parse_skill_markdown(missing_desc, &ParseSkillOptions::default());
        assert!(r1.skill.is_none());
        assert!(r1.diagnostics.iter().any(|d| d.code == "missing-description" && d.severity == SkillDiagnosticSeverity::Error));

        let bad_meta = "---\nname: test\ndescription: ok\nmetadata:\n  nested:\n    a: 1\n  flow: [1, 2]\n  good: yes\n---\nBody\n";
        let r2 = parse_skill_markdown(bad_meta, &ParseSkillOptions::default());
        let sk = r2.skill.expect("lenient still loads valid parts");
        assert_eq!(sk.metadata.get("good").map(String::as_str), Some("yes"));
        assert!(!sk.metadata.contains_key("nested"));
        assert!(!sk.metadata.contains_key("flow"));
        assert!(r2.diagnostics.iter().filter(|d| d.code == "invalid-metadata").count() >= 2);

        let r3 = parse_skill_markdown(
            bad_meta,
            &ParseSkillOptions {
                validation: SkillValidationMode::Strict,
                ..Default::default()
            },
        );
        assert!(r3.skill.is_none());
    }

    #[test]
    fn parse_markdown_unicode_lowercase_name_warns_non_ascii() {
        let raw = "---\nname: café-skill\ndescription: Unicode test\n---\nBody\n";
        let r = parse_skill_markdown(
            raw,
            &ParseSkillOptions {
                validation: SkillValidationMode::Strict,
                ..Default::default()
            },
        );
        assert!(r.skill.is_some());
        assert!(r.diagnostics.iter().any(|d| d.code == "non-ascii-skill-name" && d.severity == SkillDiagnosticSeverity::Warning));
    }

    #[test]
    fn p1_1_flow_collections_preserve_quoted_hash_reject_unbalanced_and_allow_json_colon() {
        let raw = concat!(
            "---\n",
            "name: flow-skill\n",
            "description: Flow collection edge cases\n",
            "metadata: { a: \"foo # bar\", \"x\\\"y\":\"val:with:colon\", 'q':'s # t' } # trailing comment\n",
            "allowed-tools: [\"Bash(echo # hi)\", \"Read\"] # trailing comment\n",
            "---\n",
            "Body\n",
        );
        let res = parse_skill_markdown(
            raw,
            &ParseSkillOptions {
                validation: SkillValidationMode::Strict,
                ..Default::default()
            },
        );
        assert!(res.diagnostics.is_empty(), "unexpected diagnostics: {:?}", res.diagnostics);
        let sk = res.skill.expect("valid flow collections must parse cleanly");
        assert_eq!(sk.metadata.get("a").map(String::as_str), Some("foo # bar"));
        assert_eq!(sk.metadata.get("x\"y").map(String::as_str), Some("val:with:colon"));
        assert_eq!(sk.metadata.get("q").map(String::as_str), Some("s # t"));
        assert_eq!(sk.allowed_tools, vec!["Bash(echo # hi)", "Read"]);

        // Extra unbalanced closing brace in metadata MUST be rejected as invalid-metadata.
        let bad_brace = "---\nname: flow-skill\ndescription: ok\nmetadata: { a: foo } }\n---\nBody\n";
        let r_lenient = parse_skill_markdown(bad_brace, &ParseSkillOptions::default());
        assert!(
            r_lenient
                .diagnostics
                .iter()
                .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Warning),
            "diags: {:?}",
            r_lenient.diagnostics
        );
        assert!(r_lenient.skill.as_ref().unwrap().metadata.is_empty());

        let r_strict = parse_skill_markdown(
            bad_brace,
            &ParseSkillOptions {
                validation: SkillValidationMode::Strict,
                ..Default::default()
            },
        );
        assert!(r_strict.skill.is_none());
        assert!(
            r_strict
                .diagnostics
                .iter()
                .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Error)
        );

        // Extra unbalanced closing bracket in allowed-tools MUST be rejected as invalid-frontmatter.
        let bad_bracket = "---\nname: flow-skill\ndescription: ok\nallowed-tools: [\"Read\"] ]\n---\nBody\n";
        let r_br = parse_skill_markdown(bad_bracket, &ParseSkillOptions::default());
        assert!(r_br.skill.is_none());
        assert!(
            r_br.diagnostics
                .iter()
                .any(|d| d.code == "invalid-frontmatter" && d.severity == SkillDiagnosticSeverity::Error)
        );
    }

    #[test]
    fn p1_1_zero_indent_sequences_and_metadata_tab_indentation() {
        // 1. Zero-indent allowed-tools sequence + zero-indent unknown key sequence in lenient mode.
        let raw_seq = concat!(
            "---\n",
            "name: seq-skill\n",
            "description: Zero-indent YAML 1.2 sequences\n",
            "tags:\n",
            "- rust\n",
            "- agents\n",
            "allowed-tools:\n",
            "- Bash(git status)\n",
            "- Read\n",
            "---\n",
            "Body\n",
        );
        let r_seq = parse_skill_markdown(raw_seq, &ParseSkillOptions::default());
        let sk = r_seq.skill.expect("lenient must accept zero-indent unknown sequence and allowed-tools");
        assert_eq!(sk.allowed_tools, vec!["Bash(git status)", "Read"]);
        assert!(
            r_seq
                .diagnostics
                .iter()
                .any(|d| d.code == "unknown-frontmatter-key" && d.severity == SkillDiagnosticSeverity::Warning)
        );
        assert!(
            !r_seq.diagnostics.iter().any(|d| d.code == "invalid-frontmatter"),
            "zero-indent sequence must NOT trigger invalid-frontmatter: {:?}",
            r_seq.diagnostics
        );

        // 2. Zero-indent sequence under metadata -> invalid-metadata (NOT fatal invalid-frontmatter in lenient!).
        let raw_meta_seq = "---\nname: meta-seq\ndescription: ok\nmetadata:\n- item1\n- item2\n---\nBody\n";
        let r_ms_lenient = parse_skill_markdown(raw_meta_seq, &ParseSkillOptions::default());
        assert!(r_ms_lenient.skill.is_some());
        assert!(
            r_ms_lenient
                .diagnostics
                .iter()
                .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Warning)
        );
        assert!(!r_ms_lenient.diagnostics.iter().any(|d| d.code == "invalid-frontmatter"));
        let r_ms_strict = parse_skill_markdown(
            raw_meta_seq,
            &ParseSkillOptions {
                validation: SkillValidationMode::Strict,
                ..Default::default()
            },
        );
        assert!(r_ms_strict.skill.is_none());
        assert!(
            r_ms_strict
                .diagnostics
                .iter()
                .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Error)
        );

        // 3. Tab indentation inside metadata: leading `\tkey`, mixed `"  \tkey"`, and nested `\tchild` under empty key.
        let tab_cases = [
            "---\nname: tab-lead\ndescription: ok\nmetadata:\n\tbad: 1\n---\nBody\n",
            "---\nname: tab-mixed\ndescription: ok\nmetadata:\n  good: ok\n  \tbad: 2\n---\nBody\n",
            "---\nname: tab-nested\ndescription: ok\nmetadata:\n  outer:\n\tchild: 3\n---\nBody\n",
        ];
        for case in tab_cases {
            let rl = parse_skill_markdown(case, &ParseSkillOptions::default());
            let skl = rl.skill.expect("lenient keeps skill while warning invalid-metadata");
            assert!(
                !skl.metadata.contains_key("bad") && !skl.metadata.contains_key("outer"),
                "tab-indented key must never be accepted: {:?}",
                skl.metadata
            );
            assert!(
                rl.diagnostics
                    .iter()
                    .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Warning),
                "expected invalid-metadata warning for {case:?}, got {:?}",
                rl.diagnostics
            );
            assert!(
                !rl.diagnostics.iter().any(|d| d.code == "invalid-frontmatter"),
                "tab inside metadata must emit invalid-metadata, not invalid-frontmatter: {:?}",
                rl.diagnostics
            );

            let rs = parse_skill_markdown(
                case,
                &ParseSkillOptions {
                    validation: SkillValidationMode::Strict,
                    ..Default::default()
                },
            );
            assert!(rs.skill.is_none(), "strict must reject tab-indented metadata for {case:?}");
            assert!(
                rs.diagnostics
                    .iter()
                    .any(|d| d.code == "invalid-metadata" && d.severity == SkillDiagnosticSeverity::Error)
            );
        }
    }

    #[test]
    fn p2_3_discover_skills_propagates_custom_ignore_dirs_to_resource_enumeration() {
        let dir = tempfile::tempdir().unwrap();
        let sk_dir = dir.path().join("my-skill");
        fs::create_dir_all(sk_dir.join("scripts")).unwrap();
        fs::create_dir_all(sk_dir.join("vendor")).unwrap();
        fs::create_dir_all(sk_dir.join(".git")).unwrap();
        fs::write(
            sk_dir.join("SKILL.md"),
            "---\nname: my-skill\ndescription: Custom ignore dirs test\n---\nBody content\n",
        )
        .unwrap();
        fs::write(sk_dir.join("scripts/run.sh"), "#!/bin/sh\necho hi\n").unwrap();
        fs::write(sk_dir.join("vendor/third_party.txt"), "ignored").unwrap();
        fs::write(sk_dir.join(".git/config"), "[core]\n").unwrap();

        let mut opts = DiscoverSkillsOptions::default();
        // Replace ignore_dirs with custom `"vendor"` ONLY (removing default `".git"`).
        opts.ignore_dirs = vec!["vendor".to_owned()];

        let res = discover_skills(&[dir.path()], &opts).unwrap();
        assert_eq!(res.skills.len(), 1);
        let paths: Vec<&str> = res.skills[0].resources.iter().map(|r| r.path.as_str()).collect();
        assert!(paths.contains(&"scripts/run.sh"), "paths: {paths:?}");
        assert!(
            !paths.contains(&"vendor/third_party.txt"),
            "custom ignore_dirs MUST skip vendor/ inside skill dir: {paths:?}"
        );
        assert!(
            paths.contains(&".git/config"),
            "removing .git from custom ignore_dirs MUST propagate to skill resource enumeration: {paths:?}"
        );
    }
}
