use super::*;
use simpledb_common::jsonb::PathSegment;

pub(super) fn tuple_in(
    fields: &[Expr],
    list: &[Expr],
    negated: bool,
    row: &[Datum],
    scope: &RowScope,
) -> DbResult<Datum> {
    let left = fields
        .iter()
        .map(|f| eval_expr(f, row, scope))
        .collect::<DbResult<Vec<_>>>()?;
    let mut has_unknown = false;
    for item in list {
        let Expr::Tuple(values) = item else {
            return Err(DbError::SemanticError("IN row constructor expected".into()));
        };
        if values.len() != left.len() {
            return Err(DbError::SemanticError(
                "IN rows have different widths".into(),
            ));
        }
        let mut equal = Some(true);
        for ((lhs, field), expr) in left.iter().zip(fields).zip(values) {
            let rhs = eval_expr(expr, row, scope)?;
            if lhs.is_null() || rhs.is_null() {
                equal = None;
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
                equal = Some(false);
                break;
            }
        }
        if equal == Some(true) {
            return Ok(Datum::Bool(!negated));
        }
        has_unknown |= equal.is_none();
    }
    Ok(if has_unknown {
        Datum::Null
    } else {
        Datum::Bool(negated)
    })
}

pub(super) fn compiled_regex(pattern: String, ci: bool) -> DbResult<regex::Regex> {
    static CACHE: OnceLock<moka::sync::Cache<(String, bool), regex::Regex>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| moka::sync::Cache::new(64));
    let key = (pattern, ci);
    if let Some(regex) = cache.get(&key) {
        return Ok(regex);
    }
    let regex = regex::RegexBuilder::new(&key.0)
        .case_insensitive(ci)
        .build()
        .map_err(|err| DbError::SemanticError(format!("invalid regular expression: {err}")))?;
    cache.insert(key, regex.clone());
    Ok(regex)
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
    let text = args[1].to_string_lossy().unwrap_or_default();
    let needle = args[0].to_string_lossy().unwrap_or_default();
    if start <= 0 {
        return Ok(Datum::Int64(0));
    }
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
    let offset = if ci {
        let pattern = compiled_regex(regex::escape(&needle), true)?;
        pattern.find(rest).map(|m| m.start())
    } else {
        rest.find(&needle)
    };
    Ok(Datum::Int64(
        offset.map_or(0, |i| start + rest[..i].chars().count() as i64),
    ))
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
            let text = v
                .as_str()
                .ok_or_else(|| DbError::SemanticError("invalid JSON_SEARCH escape".into()))?;
            let mut chars = text.chars();
            let escape = chars.next();
            if chars.next().is_some() {
                return Err(DbError::SemanticError("invalid JSON_SEARCH escape".into()));
            }
            escape
        }
    };
    let pattern = args[2].to_string_lossy().unwrap_or_default();
    let filters = args
        .iter()
        .skip(4)
        .map(|p| get_compiled_json_path(p.as_str().unwrap_or("")))
        .collect::<DbResult<Vec<_>>>()?;
    let doc = as_jsonb(&args[0])?;
    let mut found = Vec::new();
    fn walk(
        node: JsonbRef<'_>,
        path: &mut Vec<PathSegment>,
        visit: &mut impl FnMut(&[PathSegment], &str) -> bool,
    ) -> bool {
        if let Some(value) = node.as_str() {
            return visit(path, value);
        }
        for (idx, child) in node.array_iter().enumerate() {
            path.push(PathSegment::Index(idx));
            if walk(child, path, visit) {
                return true;
            }
            path.pop();
        }
        for (key, child) in node.object_iter() {
            path.push(PathSegment::Field(key.into()));
            if walk(child, path, visit) {
                return true;
            }
            path.pop();
        }
        false
    }
    walk(doc.as_ref(), &mut Vec::new(), &mut |path, value| {
        let in_scope = filters.is_empty()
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
            });
        if !in_scope || !sql_like_match_escape(value, &pattern, false, escape) {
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
    let result = match found.len() {
        0 => return Ok(Datum::Null),
        1 => found.pop().unwrap(),
        _ => serde_json::Value::Array(found),
    };
    Ok(Datum::Jsonb(Jsonb::from_serde_value(&result)))
}
