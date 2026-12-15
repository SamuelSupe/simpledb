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
    static CACHE: OnceLock<moka::sync::Cache<(String, bool), regex::Regex>> = OnceLock::new();
    let (c, k) = (CACHE.get_or_init(|| moka::sync::Cache::new(64)), (pat, ci));
    ret_if!(let Some(r) = c.get(&k) => Ok(r));
    let mut b = regex::RegexBuilder::new(&k.0);
    b.case_insensitive(ci);
    b.size_limit(2 << 20).dfa_size_limit(2 << 20);
    let r = b
        .build()
        .map_err(|e| sem(format!("invalid regular expression: {e}")))?;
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
        let (hb, nb) = (rest.as_bytes(), ndl.as_bytes());
        let (lo, hi) = (nb[0].to_ascii_lowercase(), nb[0].to_ascii_uppercase());
        let ok = |w: &[u8]| (w[0] == lo || w[0] == hi) && w.eq_ignore_ascii_case(nb);
        hb.windows(nb.len()).position(ok)
    } else {
        let n: Vec<_> = ndl.chars().flat_map(char::to_lowercase).collect();
        let mut h = Vec::with_capacity(rest.len());
        for (i, c) in rest.chars().enumerate() {
            h.extend(c.to_lowercase().map(|lc| (i, lc)));
        }
        let ok = |&(i, w): &(usize, &[(usize, char)])| {
            (i == 0 || h[i].0 != h[i - 1].0) && w.iter().zip(&n).all(|(&(_, a), &b)| a == b)
        };
        h.windows(n.len()).enumerate().find(ok).map(|t| t.1[0].0)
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
    walk((*doc).as_ref(), &mut Vec::new(), &mut |path, val| {
        let p_ok = |p: &Arc<JsonPath>| {
            let s = &p.segments;
            s.len() <= path.len() && s.iter().zip(path).all(seg_ok)
        };
        let ok = flts.is_empty() || flts.iter().any(p_ok);
        ret_if!(!ok || !sql_like_match_escape(val, &pat, false, esc) => false);
        found.push(Jv::String(format!(
            "${}",
            path.iter().map(fmt).collect::<String>()
        )));
        one
    });
    Ok(match found.len() {
        0 => D::Null,
        1 => D::Jsonb(Jsonb::from_serde_value(&found[0])),
        _ => D::Jsonb(Jsonb::from_serde_value(&Jv::Array(found))),
    })
}
