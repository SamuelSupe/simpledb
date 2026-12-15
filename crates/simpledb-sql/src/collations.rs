const GENERAL: &[u8] = include_bytes!("collations/general_ci.bin");
const GBK: &[u8] = include_bytes!("collations/gbk_chinese_ci.bin");
fn gbk_weight(c: char) -> Option<&'static [u8]> {
    let mut buf = [0; 4];
    let (b, _, r) = encoding_rs::GBK.encode(c.encode_utf8(&mut buf));
    let [l, t]: [u8; 2] = (!r).then_some(&*b)?.try_into().ok()?;
    let (lo, to) = (l.checked_sub(0x81)?, t.checked_sub(0x40)?);
    let i = (lo as usize * 190 + to as usize - usize::from(t > 0x7f)) * 2;
    (l <= 0xfe && t <= 0xfe && t != 0x7f).then(|| &GBK[i..i + 2])
}
pub(crate) fn general_weight(c: char) -> char {
    let (r, be) = (GENERAL.as_chunks::<4>().0, u16::from_be_bytes);
    match u16::try_from(c as u32) {
        _ if c.is_ascii() => c.to_ascii_uppercase(),
        Ok(k) => match r.binary_search_by_key(&k, |x| be([x[0], x[1]])) {
            Ok(i) => char::from_u32(u32::from(be([r[i][2], r[i][3]]))).unwrap_or('\u{fffd}'),
            Err(_) => c,
        },
        Err(_) => '\u{fffd}',
    }
}
pub(crate) fn gbk_text(text: &str) -> String {
    let ok = |c: char| c.is_ascii() || gbk_weight(c).is_some();
    text.chars().map(|c| if ok(c) { c } else { '?' }).collect()
}
pub(crate) fn gbk_key(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    for c in text.trim_end_matches(' ').chars() {
        let b = [c.to_ascii_uppercase() as u8];
        let w = c.is_ascii().then_some(&b[..]).or_else(|| gbk_weight(c));
        out.extend_from_slice(w.unwrap_or(b"?".as_slice()));
    }
    out
}
