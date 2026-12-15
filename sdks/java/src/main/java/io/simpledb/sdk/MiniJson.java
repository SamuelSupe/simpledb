package io.simpledb.sdk;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Zero-dependency RFC 8259 JSON serializer and parser for the SimpleDB Java SDK.
 */
public final class MiniJson {
    private MiniJson() {}

    static final class SqlParams {
        final List<Object> items;
        SqlParams(List<Object> items) { this.items = items == null ? List.of() : items; }
    }

    static SqlParams sqlParams(List<Object> params) {
        return new SqlParams(params);
    }

    public static String stringify(Object val) {
        StringBuilder sb = new StringBuilder(128);
        writeVal(val, sb);
        return sb.toString();
    }

    private static String formatLocalDateTime(LocalDateTime ldt) {
        String base = String.format("%04d-%02d-%02d %02d:%02d:%02d",
                ldt.getYear(), ldt.getMonthValue(), ldt.getDayOfMonth(),
                ldt.getHour(), ldt.getMinute(), ldt.getSecond());
        int nanos = ldt.getNano();
        if (nanos == 0) return base;
        String frac = String.format("%09d", nanos).replaceFirst("0+$", "");
        return base + "." + frac;
    }

    private static String bytesToHex(byte[] raw) {
        StringBuilder hx = new StringBuilder(raw.length * 2);
        for (byte b : raw) hx.append(String.format("%02x", b & 0xff));
        return hx.toString();
    }

    private static boolean isSingleSentinelMap(Map<?, ?> m) {
        if (m.size() != 1) return false;
        Object key = m.keySet().iterator().next();
        return key != null && String.valueOf(key).startsWith("$smdb_");
    }

    private static void writeParamVal(Object val, StringBuilder sb) {
        if (val instanceof BigDecimal bd) {
            sb.append("{\"$smdb_decimal\":");
            writeStr(bd.toPlainString(), sb);
            sb.append('}');
        } else if (val instanceof BigInteger bi) {
            if (bi.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0 || bi.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
                sb.append("{\"$smdb_decimal\":");
                writeStr(bi.toString(), sb);
                sb.append('}');
            } else {
                sb.append(bi);
            }
        } else if (val instanceof LocalDate ld) {
            sb.append("{\"$smdb_date\":");
            writeStr(ld.toString(), sb);
            sb.append('}');
        } else if (val instanceof LocalDateTime ldt) {
            sb.append("{\"$smdb_timestamp\":");
            writeStr(formatLocalDateTime(ldt), sb);
            sb.append('}');
        } else if (val instanceof Instant inst) {
            sb.append("{\"$smdb_timestamp\":");
            writeStr(inst.toString(), sb);
            sb.append('}');
        } else if (val instanceof byte[] raw) {
            sb.append("{\"$smdb_hex\":");
            writeStr(bytesToHex(raw), sb);
            sb.append('}');
        } else if (val instanceof Map<?, ?> m && isSingleSentinelMap(m)) {
            sb.append("{\"$smdb_json\":");
            writeVal(m, sb);
            sb.append('}');
        } else {
            writeVal(val, sb);
        }
    }

    private static void writeVal(Object val, StringBuilder sb) {
        if (val == null) {
            sb.append("null");
        } else if (val instanceof SqlParams sp) {
            sb.append('[');
            for (int i = 0; i < sp.items.size(); i++) {
                if (i > 0) sb.append(',');
                writeParamVal(sp.items.get(i), sb);
            }
            sb.append(']');
        } else if (val instanceof String s) {
            writeStr(s, sb);
        } else if (val instanceof Double d) {
            if (!Double.isFinite(d)) throw new IllegalArgumentException("Non-finite Double (" + d + ") is not valid JSON");
            sb.append(d);
        } else if (val instanceof Float f) {
            if (!Float.isFinite(f)) throw new IllegalArgumentException("Non-finite Float (" + f + ") is not valid JSON");
            sb.append(f);
        } else if (val instanceof BigDecimal bd) {
            writeStr(bd.toPlainString(), sb);
        } else if (val instanceof BigInteger bi) {
            if (bi.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0 || bi.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
                writeStr(bi.toString(), sb);
            } else {
                sb.append(bi);
            }
        } else if (val instanceof LocalDate ld) {
            writeStr(ld.toString(), sb);
        } else if (val instanceof LocalDateTime ldt) {
            writeStr(formatLocalDateTime(ldt), sb);
        } else if (val instanceof Instant inst) {
            writeStr(inst.toString(), sb);
        } else if (val instanceof Boolean || val instanceof Number) {
            sb.append(val);
        } else if (val instanceof byte[] raw) {
            writeStr(bytesToHex(raw), sb);
        } else if (val instanceof Map<?, ?> m) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (!first) sb.append(',');
                first = false;
                writeStr(String.valueOf(e.getKey()), sb);
                sb.append(':');
                writeVal(e.getValue(), sb);
            }
            sb.append('}');
        } else if (val instanceof Iterable<?> it) {
            sb.append('[');
            boolean first = true;
            for (Object item : it) {
                if (!first) sb.append(',');
                first = false;
                writeVal(item, sb);
            }
            sb.append(']');
        } else if (val instanceof Object[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) sb.append(',');
                writeVal(arr[i], sb);
            }
            sb.append(']');
        } else {
            writeStr(val.toString(), sb);
        }
    }

    private static void writeStr(String s, StringBuilder sb) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        sb.append('"');
    }

    public static Object parse(String json) {
        Parser p = new Parser(json);
        Object v = p.parseValue();
        p.skipWs();
        if (p.pos != p.s.length()) {
            throw new IllegalArgumentException("trailing JSON characters at pos " + p.pos);
        }
        return v;
    }

    private static final class Parser {
        final String s;
        int pos = 0;

        Parser(String s) { this.s = s; }

        void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) pos++;
        }

        Object parseValue() {
            skipWs();
            if (pos >= s.length()) throw new IllegalArgumentException("unexpected end of JSON");
            char c = s.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> { expect("true"); yield Boolean.TRUE; }
                case 'f' -> { expect("false"); yield Boolean.FALSE; }
                case 'n' -> { expect("null"); yield null; }
                default -> parseNumber();
            };
        }

        void expect(String kw) {
            if (!s.startsWith(kw, pos)) throw new IllegalArgumentException("expected " + kw + " at " + pos);
            pos += kw.length();
        }

        Map<String, Object> parseObject() {
            pos++; // '{'
            Map<String, Object> out = new LinkedHashMap<>();
            skipWs();
            if (pos < s.length() && s.charAt(pos) == '}') { pos++; return out; }
            while (true) {
                skipWs();
                String key = parseString();
                skipWs();
                if (pos >= s.length() || s.charAt(pos) != ':') throw new IllegalArgumentException("expected ':' at " + pos);
                pos++;
                out.put(key, parseValue());
                skipWs();
                if (pos >= s.length()) throw new IllegalArgumentException("unclosed object");
                char sep = s.charAt(pos++);
                if (sep == '}') return out;
                if (sep != ',') throw new IllegalArgumentException("expected ',' or '}' at " + (pos - 1));
            }
        }

        List<Object> parseArray() {
            pos++; // '['
            List<Object> out = new ArrayList<>();
            skipWs();
            if (pos < s.length() && s.charAt(pos) == ']') { pos++; return out; }
            while (true) {
                out.add(parseValue());
                skipWs();
                if (pos >= s.length()) throw new IllegalArgumentException("unclosed array");
                char sep = s.charAt(pos++);
                if (sep == ']') return out;
                if (sep != ',') throw new IllegalArgumentException("expected ',' or ']' at " + (pos - 1));
            }
        }

        String parseString() {
            if (pos >= s.length() || s.charAt(pos) != '"') throw new IllegalArgumentException("expected '\"' at " + pos);
            pos++;
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') return sb.toString();
                if (c == '\\') {
                    if (pos >= s.length()) throw new IllegalArgumentException("unterminated escape sequence");
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > s.length()) throw new IllegalArgumentException("truncated unicode escape");
                            String hex = s.substring(pos, pos + 4);
                            for (int i = 0; i < 4; i++) {
                                if (Character.digit(hex.charAt(i), 16) < 0) {
                                    throw new IllegalArgumentException("invalid unicode escape \\u" + hex);
                                }
                            }
                            int code = Integer.parseInt(hex, 16);
                            pos += 4;
                            sb.append((char) code);
                        }
                        default -> throw new IllegalArgumentException("invalid escape \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("unterminated string");
        }

        Number parseNumber() {
            int start = pos;
            if (s.charAt(pos) == '-') pos++;
            boolean isFloat = false;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c >= '0' && c <= '9') pos++;
                else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') { isFloat = true; pos++; }
                else break;
            }
            String num = s.substring(start, pos);
            if (!isFloat) {
                try { return Long.parseLong(num); } catch (NumberFormatException ignored) {}
                return new BigInteger(num);
            }
            return Double.parseDouble(num);
        }
    }
}
