// Extracted from MySQL 5.7.41 WEIGHT_STRING tables (big-endian u16 pairs / GBK weights).
const GENERAL: &[u8] = include_bytes!("collations/general_ci.bin");
const GBK: &[u8] = include_bytes!("collations/gbk_chinese_ci.bin");
pub(crate) fn general_weight(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_uppercase();
    }
    let Ok(code) = u16::try_from(c as u32) else {
        return '\u{fffd}';
    };
    let recs = GENERAL.as_chunks::<4>().0;
    match recs.binary_search_by_key(&code, |r| u16::from_be_bytes([r[0], r[1]])) {
        Ok(i) => char::from_u32(u32::from(u16::from_be_bytes([recs[i][2], recs[i][3]])))
            .unwrap_or('\u{fffd}'),
        Err(_) => c,
    }
}
pub(crate) fn gbk_text(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii() {
                c
            } else {
                let mut buf = [0; 4];
                let (bytes, _, rep) = encoding_rs::GBK.encode(c.encode_utf8(&mut buf));
                if rep || bytes.len() != 2 { '?' } else { c }
            }
        })
        .collect()
}
pub(crate) fn gbk_key(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    for c in text.trim_end_matches(' ').chars() {
        if c.is_ascii() {
            out.push(c.to_ascii_uppercase() as u8);
            continue;
        }
        let mut buf = [0; 4];
        let (bytes, _, _) = encoding_rs::GBK.encode(c.encode_utf8(&mut buf));
        if let [lead @ 0x81..=0xfe, trail @ 0x40..=0xfe] = *bytes
            && trail != 0x7f
        {
            let idx = (usize::from(lead - 0x81) * 190 + usize::from(trail - 0x40)
                - usize::from(trail > 0x7f))
                * 2;
            out.extend_from_slice(&GBK[idx..idx + 2]);
        } else {
            out.push(b'?');
        }
    }
    out
}
