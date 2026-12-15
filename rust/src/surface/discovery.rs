//! Stateless discovery over a conversation's already eligible tools and skills.

use std::cmp::Reverse;
use std::collections::HashSet;

use serde_json::{Value, json};

use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};

/// Compare the complete identity first. A long list of description hits cannot
/// displace a name match, and page size never affects ambiguity.
pub(crate) fn ranked<'a, T, const N: usize>(
    query: &str,
    entries: impl Iterator<Item = &'a T>,
    fields: impl Fn(&'a T) -> (&'a str, &'a str, [&'a str; N]),
) -> Vec<&'a T> {
    let query = query.to_ascii_lowercase();
    let terms: HashSet<_> = query.split_whitespace().collect();
    let mut matches = Vec::new();
    for entry in entries {
        let (id, name, metadata) = fields(entry);
        let rank = if query == "*" {
            (false, false, false, 0, 0)
        } else {
            let full = id.to_ascii_lowercase();
            let short = name.to_ascii_lowercase();
            let meta = metadata.join(" ").to_ascii_lowercase();
            let mut name_hits = 0;
            let mut other_hits = 0;
            for &term in &terms {
                name_hits += usize::from(full.contains(term) || short.contains(term));
                other_hits += usize::from(meta.contains(term));
            }
            if name_hits + other_hits == 0 {
                continue;
            }
            (
                full == query,
                short == query,
                full.starts_with(&query) || short.starts_with(&query),
                name_hits,
                other_hits,
            )
        };
        matches.push((Reverse(rank), id, entry));
    }
    matches.sort_unstable_by_key(|&(score, id, _)| (score, id));
    matches.into_iter().map(|(_, _, entry)| entry).collect()
}

fn short_name(name: &str) -> &str {
    name.strip_prefix("mcp__")
        .and_then(|rest| rest.split_once("__"))
        .filter(|(server, action)| !server.is_empty() && !action.is_empty())
        .map_or(name, |(_, action)| action)
}

fn receipt(tools: &[&ToolDefinition], total: usize, admitted: &[&str]) -> Value {
    let page: Vec<_> = tools
        .iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": crate::records::delegation::truncate_utf8_bytes(&tool.description, 256),
                "group": tool.effective_group(),
                "kind": tool.effective_kind(),
            })
        })
        .collect();
    json!({"tools": page, "totalMatched": total, "admitted": admitted})
}

pub(crate) fn search_tools(pool: &[ToolDefinition], args: &Value) -> Result<Value> {
    let invalid_field = |field: &str| {
        Error::new("invalid-arguments", 400).with_details(json!({ "field": field }))
    };
    let obj = args.as_object().ok_or_else(|| invalid_field("query"))?;
    if let Some(names) = obj.get("names") {
        let mut unexpected: Vec<&str> = obj
            .keys()
            .map(String::as_str)
            .filter(|k| *k != "names")
            .collect();
        if !unexpected.is_empty() {
            unexpected.sort_unstable();
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": "names",
                "reason": "mutually-exclusive",
                "unexpectedKeys": unexpected,
            })));
        }
        let names = names.as_array().ok_or_else(|| invalid_field("names"))?;
        if !(1..=20).contains(&names.len()) {
            return Err(invalid_field("names"));
        }
        let mut selected = Vec::new();
        let mut admitted = Vec::new();
        for value in names {
            let name = value
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| invalid_field("names"))?;
            if !admitted.contains(&name) {
                let tool = pool.iter().find(|tool| tool.name == name).ok_or_else(|| {
                    Error::new("invalid-arguments", 400)
                        .with_details(json!({ "field": "names", "name": name }))
                })?;
                selected.push(tool);
                admitted.push(name);
            }
        }
        return Ok(receipt(&selected, selected.len(), &admitted));
    }

    let mut unexpected: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|k| !matches!(*k, "query" | "group" | "limit"))
        .collect();
    if !unexpected.is_empty() {
        unexpected.sort_unstable();
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "unexpected-keys",
            "unexpectedKeys": unexpected,
        })));
    }
    let query = args["query"]
        .as_str()
        .map(str::trim)
        .filter(|q| !q.is_empty())
        .ok_or_else(|| invalid_field("query"))?;
    let group = obj
        .get("group")
        .map(|v| {
            v.as_str()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| invalid_field("group"))
        })
        .transpose()?;
    let limit = match obj.get("limit") {
        None => 10,
        Some(n) => n
            .as_u64()
            .filter(|n| (1..=20).contains(n))
            .ok_or_else(|| invalid_field("limit"))? as usize,
    };
    let candidates = pool
        .iter()
        .filter(|t| group.is_none_or(|g| g == t.effective_group()));
    let mut matches = ranked(query, candidates, |t| {
        (
            &t.name,
            short_name(&t.name),
            [&t.description, t.effective_group(), t.effective_kind()],
        )
    });
    let exact = matches.iter().position(|t| t.name == query).or_else(|| {
        let mut short = matches
            .iter()
            .enumerate()
            .filter(|(_, t)| short_name(&t.name) == query);
        let (first, _) = short.next()?;
        short.next().is_none().then_some(first)
    });
    // Ranking folds ASCII case. The selected, case-sensitive identity must be
    // visible even if another spelling would otherwise fill the entire page.
    let admitted = exact.map(|index| {
        matches[..=index].rotate_right(1);
        matches[0].name.as_str()
    });
    Ok(receipt(
        &matches[..limit.min(matches.len())],
        matches.len(),
        admitted.as_slice(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definitions::{ToolOptions, define_tool};
    use std::sync::Arc;

    fn tool(name: &str) -> ToolDefinition {
        define_tool(ToolOptions::new(
            name,
            "Find a file",
            json!({"type":"object"}),
            Arc::new(|_, _| panic!("not executed")),
        ))
        .unwrap()
    }

    #[test]
    fn selected_identity_is_visible_before_limiting_even_when_case_folds() {
        // A registered name without a server component has no MCP short name.
        assert_eq!(short_name("mcp____open"), "mcp____open");
        let pool = [tool("mcp__a__OPEN"), tool("mcp__a__open")];
        for query in ["open", "mcp__a__open"] {
            let page = search_tools(&pool, &json!({"query":query, "limit":1})).unwrap();
            assert_eq!(page["tools"][0]["name"], "mcp__a__open");
            assert_eq!(page["admitted"], json!(["mcp__a__open"]));
            assert_eq!(page["totalMatched"], 2);
        }
    }

    #[test]
    fn wildcard_lists_entries_purely_by_canonical_id_even_if_short_name_starts_with_star() {
        let entries = [("a/first", "First"), ("z/starred", "* Starred Workflow")];
        let result = ranked("*", entries.iter(), |&(id, name)| (id, name, [""]));
        let ids: Vec<_> = result.into_iter().map(|&(id, _)| id).collect();
        assert_eq!(ids, vec!["a/first", "z/starred"]);
    }

    #[test]
    fn rank_all_names_before_paging_and_reject_invalid_selection() {
        let pool = [tool("a_file"), tool("b_file"), tool("z_find_file")];
        let page = search_tools(&pool, &json!({"query":"file find file", "limit":1})).unwrap();
        assert_eq!(page["tools"][0]["name"], "z_find_file");
        assert_eq!(page["totalMatched"], 3);
        assert_eq!(page["admitted"], json!([]));
        for args in [
            json!({}),
            json!({"query":" "}),
            json!({"query":"*", "limit":0}),
            json!({"query":"*", "group":""}),
            json!({"query":"*", "extra":true}),
            json!({"names":[]}),
            json!({"names":vec!["z_find_file";21]}),
            json!({"names":["a_file", "missing"]}),
            json!({"names":["a_file"],"limit":1}),
        ] {
            assert_eq!(
                search_tools(&pool, &args).unwrap_err().code,
                "invalid-arguments"
            );
        }
        let mixed_err =
            search_tools(&pool, &json!({"names":["a_file"],"query":"x","limit":1})).unwrap_err();
        assert_eq!(mixed_err.code, "invalid-arguments");
        assert_eq!(
            mixed_err.details,
            Some(json!({
                "field": "names",
                "reason": "mutually-exclusive",
                "unexpectedKeys": ["limit", "query"],
            }))
        );
        let extra_err = search_tools(&pool, &json!({"query":"*","extra":true})).unwrap_err();
        assert_eq!(
            extra_err.details,
            Some(json!({
                "reason": "unexpected-keys",
                "unexpectedKeys": ["extra"],
            }))
        );
        let missing_err = search_tools(&pool, &json!({"names":["a_file","missing"]})).unwrap_err();
        assert_eq!(
            missing_err.details,
            Some(json!({ "field": "names", "name": "missing" }))
        );
    }
}
