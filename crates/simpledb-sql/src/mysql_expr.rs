use super::*;
use simpledb_common::jsonb::PathSegment;
pub(super) fn tuple_in(
    fields: &[Expr],
    list: &[Expr],
    negated: bool,
    row: &[Datum],
    scope: &RowScope,
) -> DbResult<Datum> {
    let (left, mut has_unk) = (
        fields
            .iter()
            .map(|f| eval_expr(f, row, scope))
            .collect::<DbResult<Vec<_>>>()?,
        false,
    );
    for item in list {
        let Expr::Tuple(values) = item else {
            return Err(DbError::SemanticError("IN row constructor expected".into()));
        };
        if values.len() != left.len() {
            return Err(DbError::SemanticError(
                "IN rows have different widths".into(),
            ));
        }
        let mut eq = Some(true);
        for ((lhs, field), expr) in left.iter().zip(fields).zip(values) {
            let rhs = eval_expr(expr, row, scope)?;
            if lhs.is_null() || rhs.is_null() {
                eq = None;
            } else if cmp_datum_collation(
                lhs,
                &rhs,
                combine_collation_info(
                    expr_collation_info(field, scope),
                    expr_collation_info(expr, scope),
                )
                .0,
            ) != Ordering::Equal
            {
                eq = Some(false);
                break;
            }
        }
        if eq == Some(true) {
            return Ok(Datum::Bool(!negated));
        }
        has_unk |= eq.is_none();
    }
    Ok(if has_unk {
        Datum::Null
    } else {
        Datum::Bool(negated)
    })
}
pub(super) fn compiled_regex(pattern: String, ci: bool) -> DbResult<regex::Regex> {
    static CACHE: OnceLock<moka::sync::Cache<(String, bool), regex::Regex>> = OnceLock::new();
    let (cache, key) = (
        CACHE.get_or_init(|| moka::sync::Cache::new(64)),
        (pattern, ci),
    );
    if let Some(r) = cache.get(&key) {
        return Ok(r);
    }
    let r = regex::RegexBuilder::new(&key.0)
        .case_insensitive(ci)
        .size_limit(2 * 1024 * 1024)
        .dfa_size_limit(2 * 1024 * 1024)
        .build()
        .map_err(|e| DbError::SemanticError(format!("invalid regular expression: {e}")))?;
    cache.insert(key, r.clone());
    Ok(r)
}
/// Zero-regex case-insensitive substring search returning 0-based char offset in `haystack` (Bench #08).
fn find_char_offset_ci(haystack: &str, needle: &str) -> Option<usize> {
    if haystack.is_ascii() && needle.is_ascii() {
        let (hb, nb) = (haystack.as_bytes(), needle.as_bytes());
        if nb.len() > hb.len() {
            return None;
        }
        let (b0_lo, b0_hi) = (nb[0].to_ascii_lowercase(), nb[0].to_ascii_uppercase());
        return (0..=(hb.len() - nb.len())).find(|&i| {
            (hb[i] == b0_lo || hb[i] == b0_hi) && hb[i..i + nb.len()].eq_ignore_ascii_case(nb)
        });
    }
    let n_lc: Vec<char> = needle.chars().flat_map(char::to_lowercase).collect();
    if n_lc.is_empty() {
        return Some(0);
    }
    let mut h_lc: Vec<(usize, char)> = Vec::with_capacity(haystack.len());
    for (ci, ch) in haystack.chars().enumerate() {
        for lc in ch.to_lowercase() {
            h_lc.push((ci, lc));
        }
    }
    if n_lc.len() > h_lc.len() {
        return None;
    }
    (0..=(h_lc.len() - n_lc.len()))
        .find(|&i| {
            (i == 0 || h_lc[i].0 != h_lc[i - 1].0)
                && h_lc[i..i + n_lc.len()]
                    .iter()
                    .zip(&n_lc)
                    .all(|(&(_, a), &b)| a == b)
        })
        .map(|i| h_lc[i].0)
}
pub(super) fn locate(args: &[Datum], ci: bool) -> DbResult<Datum> {
    if !(2..=3).contains(&args.len()) {
        return Err(DbError::SemanticError(
            "LOCATE requires two or three arguments".into(),
        ));
    }
    if args.iter().any(Datum::is_null) {
        return Ok(Datum::Null);
    }
    let start = args.get(2).map_or(Some(1), Datum::as_i64).unwrap_or(0);
    if start <= 0 {
        return Ok(Datum::Int64(0));
    }
    let (needle, text) = (
        args[0].to_string_lossy().unwrap_or_default(),
        args[1].to_string_lossy().unwrap_or_default(),
    );
    let mut chars = text.chars();
    for _ in 1..start {
        if chars.next().is_none() {
            return Ok(Datum::Int64(0));
        }
    }
    let rest = chars.as_str();
    if needle.is_empty() {
        return Ok(Datum::Int64(start));
    }
    let off = if ci {
        find_char_offset_ci(rest, &needle)
    } else {
        rest.find(&needle).map(|i| rest[..i].chars().count())
    };
    Ok(Datum::Int64(off.map_or(0, |c| start + c as i64)))
}
pub(super) fn json_search(args: &[Datum]) -> DbResult<Datum> {
    if args.len() < 3 {
        return Err(DbError::SemanticError(
            "JSON_SEARCH requires at least three arguments".into(),
        ));
    }
    if args[..3]
        .iter()
        .chain(args.iter().skip(4))
        .any(Datum::is_null)
    {
        return Ok(Datum::Null);
    }
    let one = match args[1].as_str().unwrap_or("").to_ascii_lowercase().as_str() {
        "one" => true,
        "all" => false,
        _ => {
            return Err(DbError::SemanticError(
                "JSON_SEARCH mode must be one or all".into(),
            ));
        }
    };
    let escape = match args.get(3) {
        None | Some(Datum::Null) => Some('\\'),
        Some(v) => {
            let mut cs = v
                .as_str()
                .ok_or_else(|| DbError::SemanticError("invalid JSON_SEARCH escape".into()))?
                .chars();
            let e = cs.next();
            if cs.next().is_some() {
                return Err(DbError::SemanticError("invalid JSON_SEARCH escape".into()));
            }
            // BUG-79: empty escape string '' defaults to MySQL '\\'.
            e.or(Some('\\'))
        }
    };
    let (pattern, doc, mut found) = (
        args[2].to_string_lossy().unwrap_or_default(),
        as_jsonb(&args[0])?,
        Vec::new(),
    );
    let filters = args
        .iter()
        .skip(4)
        .map(|p| get_compiled_json_path(p.as_str().unwrap_or("")))
        .collect::<DbResult<Vec<_>>>()?;
    fn walk(
        n: JsonbRef<'_>,
        p: &mut Vec<PathSegment>,
        v: &mut impl FnMut(&[PathSegment], &str) -> bool,
    ) -> bool {
        if let Some(s) = n.as_str() {
            return v(p, s);
        }
        for (i, c) in n.array_iter().enumerate() {
            p.push(PathSegment::Index(i));
            if walk(c, p, v) {
                return true;
            }
            p.pop();
        }
        for (k, c) in n.object_iter() {
            p.push(PathSegment::Field(k.into()));
            if walk(c, p, v) {
                return true;
            }
            p.pop();
        }
        false
    }
    walk(doc.as_ref(), &mut Vec::new(), &mut |path, val| {
        if !(filters.is_empty()
            || filters.iter().any(|p| {
                p.segments.len() <= path.len()
                    && p.segments.iter().zip(path).all(|(a, b)| {
                        a == b
                            || matches!(
                                (a, b),
                                (PathSegment::WildcardArray, PathSegment::Index(_))
                                    | (PathSegment::WildcardObject, PathSegment::Field(_))
                            )
                    })
            }))
            || !sql_like_match_escape(val, &pattern, false, escape)
        {
            return false;
        }
        let mut name = String::from("$");
        for step in path {
            match step {
                PathSegment::Index(i) => name.push_str(&format!("[{i}]")),
                PathSegment::Field(k) => {
                    name.push('.');
                    if k.starts_with(|c: char| c.is_alphabetic() || c == '_' || c == '$')
                        && k.chars()
                            .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
                    {
                        name.push_str(k);
                    } else {
                        name.push_str(&serde_json::Value::String(k.clone()).to_string());
                    }
                }
                _ => unreachable!(),
            }
        }
        found.push(serde_json::Value::String(name));
        one
    });
    Ok(match found.len() {
        0 => Datum::Null,
        1 => Datum::Jsonb(Jsonb::from_serde_value(&found.pop().unwrap())),
        _ => Datum::Jsonb(Jsonb::from_serde_value(&serde_json::Value::Array(found))),
    })
}
