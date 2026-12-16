use super::*;
use simpledb_common::jsonb::PathSegment::{
    self as PS, Field, Index, WildcardArray as WA, WildcardObject as WO,
};
pub(super) fn tuple_in(f: &[Expr], l: &[Expr], neg: bool, c: EvalCtx<'_>) -> DbResult<Datum> {
    let left: Vec<_> = f
        .iter()
        .map(|e| eval_expr(e, c.0, c.1))
        .collect::<DbResult<_>>()?;
    let mut unk = false;
    for item in l {
        let vals = match item {
            Expr::Tuple(v) if v.len() == left.len() => v,
            Expr::Tuple(_) => return Err(sem("IN rows have different widths")),
            _ => return Err(sem("IN row constructor expected")),
        };
        let mut eq = Some(true);
        for ((lv, fe), e) in left.iter().zip(f).zip(vals) {
            let rv = eval_expr(e, c.0, c.1)?;
            if lv.is_null() || rv.is_null() {
                eq = None;
            } else if cmp_datum_collation(lv, &rv, pair_col(fe, e, c.1)) != O::Equal {
                eq = Some(false);
                break;
            }
        }
        ret_if!(eq == Some(true) => Ok(D::Bool(!neg)));
        unk |= eq.is_none();
    }
    Ok(iff!(unk => D::Null => D::Bool(neg)))
}
pub(super) fn compiled_regex(pat: String, ci: bool) -> DbResult<regex::Regex> {
    let build = |p: &str| {
        let mut b = regex::RegexBuilder::new(p);
        b.case_insensitive(ci);
        b.size_limit(2 << 20).dfa_size_limit(2 << 20);
        b.build()
            .map_err(|e| sem(format!("invalid regular expression: {e}")))
    };
    if pat.len() > 8 << 10 {
        return build(&pat);
    }
    static CACHE: OnceLock<moka::sync::Cache<(String, bool), regex::Regex>> = OnceLock::new();
    let (c, k) = (CACHE.get_or_init(|| moka::sync::Cache::new(64)), (pat, ci));
    ret_if!(let Some(r) = c.get(&k) => Ok(r));
    let r = build(&k.0)?;
    c.insert(k, r.clone());
    Ok(r)
}
pub(super) fn locate(args: &[Datum], ci: bool) -> DbResult<Datum> {
    ret_if!(!(2..=3).contains(&args.len()) => Err(sem("LOCATE requires two or three arguments")));
    ret_if!(args.iter().any(Datum::is_null));
    let start = args.get(2).map_or(Some(1), Datum::as_i64).unwrap_or(0);
    let (ndl, txt) = (d_str(&args[0]), d_str(&args[1]));
    let mut cs = txt.chars();
    ret_if!(start <= 0 || (1..start).any(|_| cs.next().is_none()) => Ok(D::Int64(0)));
    ret_if!(ndl.is_empty() => Ok(D::Int64(start)));
    let rest = cs.as_str();
    let off = if !ci {
        rest.find(&ndl).map(|i| rest[..i].chars().count())
    } else if rest.is_ascii() && ndl.is_ascii() {
        let (h_lo, n_lo) = (rest.to_ascii_lowercase(), ndl.to_ascii_lowercase());
        h_lo.find(&n_lo)
    } else {
        let n: Vec<char> = ndl.chars().flat_map(char::to_lowercase).collect();
        let m = n.len();
        if m == 0 {
            Some(0)
        } else {
            let mut h = Vec::with_capacity(rest.len());
            for (i, c) in rest.chars().enumerate() {
                h.extend(c.to_lowercase().map(|lc| (i, lc)));
            }
            if m > h.len() {
                None
            } else {
                // R6-Q4: Linear-time O(|h| + |n|) KMP with char-boundary validation.
                let mut lps = vec![0usize; m];
                let (mut len, mut k) = (0usize, 1usize);
                while k < m {
                    if n[k] == n[len] {
                        len += 1;
                        lps[k] = len;
                        k += 1;
                    } else if len > 0 {
                        len = lps[len - 1];
                    } else {
                        k += 1;
                    }
                }
                let (mut hi, mut ni, mut hit) = (0usize, 0usize, None);
                while hi < h.len() {
                    if h[hi].1 == n[ni] {
                        hi += 1;
                        ni += 1;
                        if ni == m {
                            let s = hi - m;
                            let start_ok = s == 0 || h[s].0 != h[s - 1].0;
                            let end_ok = hi == h.len() || h[hi].0 != h[hi - 1].0;
                            if start_ok && end_ok {
                                hit = Some(h[s].0);
                                break;
                            }
                            ni = lps[ni - 1];
                        }
                    } else if ni > 0 {
                        ni = lps[ni - 1];
                    } else {
                        hi += 1;
                    }
                }
                hit
            }
        }
    };
    Ok(D::Int64(off.map_or(0, |c| start + c as i64)))
}
pub(super) fn json_search(args: &[Datum]) -> DbResult<Datum> {
    ret_if!(args.len() < 3 => Err(sem("JSON_SEARCH requires at least three arguments")));
    ret_if!(args.iter().enumerate().any(|(i, a)| i != 3 && a.is_null()));
    let one = parse_one_all(&args[1]).ok_or_else(|| sem("JSON_SEARCH mode must be one or all"))?;
    let esc = match args.get(3) {
        None | Some(D::Null) => Some('\\'),
        Some(v) => match v.as_str().map(|s| s.chars().collect::<Vec<_>>()).as_deref() {
            Some([]) => Some('\\'),
            Some([c]) => Some(*c),
            _ => return Err(sem("invalid JSON_SEARCH escape")),
        },
    };
    let (pat, doc, mut found) = (d_str(&args[2]), as_jsonb(&args[0])?, Vec::new());
    let mk_p = |p: &Datum| get_compiled_json_path(p.as_str().unwrap_or(""));
    let flts: Vec<_> = args.iter().skip(4).map(mk_p).collect::<DbResult<_>>()?;
    fn walk(n: JsonbRef<'_>, p: &mut Vec<PS>, v: &mut impl FnMut(&[PS], &str) -> bool) -> bool {
        ret_if!(let Some(s) = n.as_str() => v(p, s));
        let a = n.array_iter().enumerate().map(|(i, c)| (Index(i), c));
        for (seg, c) in a.chain(n.object_iter().map(|(k, c)| (Field(k.into()), c))) {
            p.push(seg);
            let stop = walk(c, p, v);
            p.pop();
            ret_if!(stop => true);
        }
        false
    }
    let seg_ok = |(a, b): (&PS, &PS)| a == b || matches!((a, b), (WA, Index(_)) | (WO, Field(_)));
    let id_c = |c: char| c.is_alphanumeric() || matches!(c, '_' | '$');
    let id_s = |c: char| c.is_alphabetic() || matches!(c, '_' | '$');
    let fmt = |s: &PS| match s {
        Index(i) => format!("[{i}]"),
        Field(k) if k.starts_with(id_s) && k.chars().all(id_c) => format!(".{k}"),
        Field(k) => format!(".{}", Jv::String(k.clone())),
        _ => unreachable!(),
    };
    let (mut total_bytes, mut err) = (0usize, None::<DbError>);
    walk((*doc).as_ref(), &mut Vec::new(), &mut |path, val| {
        let p_ok = |p: &Arc<JsonPath>| {
            let s = &p.segments;
            s.len() <= path.len() && s.iter().zip(path).all(seg_ok)
        };
        let ok = flts.is_empty() || flts.iter().any(p_ok);
        if !ok { return false; }
        match sql_like_match_escape_checked(val, &pat, false, esc) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => { err = Some(e); return true; }
        }
        let est = path.iter().fold(1usize, |n, s| n.saturating_add(match s {
            Index(_) => 12,
            Field(k) => k.len().saturating_add(4),
            _ => 4,
        }));
        total_bytes = total_bytes.saturating_add(est).saturating_add(16);
        if total_bytes > MAX_EVAL_JSON_BYTES {
            err = Some(DbError::QueryLimitExceeded(format!(
                "JSON_SEARCH exceeds max JSON size ({MAX_EVAL_JSON_BYTES})"
            )));
            return true;
        }
        let formatted = format!("${}", path.iter().map(fmt).collect::<String>());
        found.push(Jv::String(formatted));
        one
    });
    if let Some(e) = err {
        return Err(e);
    }
    let res = match found.len() {
        0 => return Ok(D::Null),
        1 => Jsonb::try_from_serde_value(&found[0])?,
        _ => Jsonb::try_from_serde_value(&Jv::Array(found))?,
    };
    chk_json_len(res.as_bytes().len(), "JSON_SEARCH")?;
    Ok(D::Jsonb(res))
}
