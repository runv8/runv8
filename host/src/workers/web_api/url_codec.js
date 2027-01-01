(function (kit) {
  "use strict";

  const { charCodeAt, codePointAt, freeze, fromCharCode, fromCodePoint, indexOf, slice } = kit;

  // ASCII additions to the URL Standard's C0 control percent-encode set.
  const asciiSets = freeze({
    __proto__: null,
    c0: "",
    fragment: " \"<>`",
    query: " \"#<>",
    "special-query": " \"#<>'",
    path: " \"#<>?^`{}",
    userinfo: " \"#<>?^`{}/:;=@[\\]|",
  });
  const hex = "0123456789ABCDEF";

  function escapeByte(byte) {
    return "%" + hex[byte >> 4] + hex[byte & 0xf];
  }

  // UTF-8 leading and continuation bytes for one Unicode scalar value.
  function escapeScalar(point) {
    if (point < 0x80) return escapeByte(point);
    const last = escapeByte(0x80 | (point & 0x3f));
    if (point < 0x800) return escapeByte(0xc0 | (point >> 6)) + last;
    const third = escapeByte(0x80 | ((point >> 6) & 0x3f));
    if (point < 0x10000) return escapeByte(0xe0 | (point >> 12)) + third + last;
    return escapeByte(0xf0 | (point >> 18)) + escapeByte(0x80 | ((point >> 12) & 0x3f)) + third + last;
  }

  function isFormLiteral(point) {
    return (point >= 0x30 && point <= 0x39) || (point >= 0x41 && point <= 0x5a) ||
      (point >= 0x61 && point <= 0x7a) || point === 0x2a || point === 0x2d ||
      point === 0x2e || point === 0x5f;
  }

  function encode(text, kind) {
    const form = kind === "form";
    const asciiSet = asciiSets[kind];
    let output = "";
    let start = 0;
    for (let i = 0; i < text.length; i++) {
      const point = codePointAt(text, i);
      const literal = form
        ? isFormLiteral(point)
        : point >= 0x20 && point <= 0x7e && indexOf(asciiSet, text[i]) === -1;
      if (literal) continue;

      if (start < i) output += slice(text, start, i);
      output += form && point === 0x20 ? "+" : escapeScalar(point);
      if (point >= 0x10000) i++;
      start = i + 1;
    }
    return start === 0 ? text : output + slice(text, start);
  }

  function hexDigit(unit) {
    if (unit >= 0x30 && unit <= 0x39) return unit - 0x30;
    const lower = unit | 0x20;
    if (lower >= 0x61 && lower <= 0x66) return lower - 0x61 + 10;
    return -1;
  }

  function decode(text, plus = false) {
    let output = "";
    let start = 0;
    let remaining = 0;
    let point = 0;
    let lower = 0x80;
    let upper = 0xbf;
    for (let i = 0; i < text.length; i++) {
      const unit = charCodeAt(text, i);
      let byte = -1;
      let end = i + 1;
      if (unit === 0x25 && i + 2 < text.length) {
        const hi = hexDigit(charCodeAt(text, i + 1));
        const lo = hexDigit(charCodeAt(text, i + 2));
        if (hi >= 0 && lo >= 0) {
          byte = (hi << 4) | lo;
          end = i + 3;
        }
      } else if (plus && unit === 0x2b) {
        byte = 0x20;
      }
      if (byte < 0) {
        // An unescaped scalar starts with ASCII or a UTF-8 leading byte.
        // It cannot finish an incomplete UTF-8 sequence and can be copied as text.
        if (remaining !== 0) {
          output += "\ufffd";
          remaining = 0;
        }
        continue;
      }

      if (start < i) output += slice(text, start, i);
      start = end;
      i = end - 1;

      // The Encoding Standard replaces an invalid prefix, then reconsumes the byte.
      if (remaining !== 0) {
        if (byte >= lower && byte <= upper) {
          point = (point << 6) | (byte & 0x3f);
          lower = 0x80;
          upper = 0xbf;
          if (--remaining === 0) output += fromCodePoint(point);
          continue;
        }
        output += "\ufffd";
        remaining = 0;
      }

      lower = 0x80;
      upper = 0xbf;
      if (byte < 0x80) {
        output += fromCharCode(byte);
      } else if (byte >= 0xc2 && byte <= 0xdf) {
        point = byte & 0x1f;
        remaining = 1;
      } else if (byte >= 0xe0 && byte <= 0xef) {
        point = byte & 0xf;
        remaining = 2;
        if (byte === 0xe0) lower = 0xa0;
        if (byte === 0xed) upper = 0x9f;
      } else if (byte >= 0xf0 && byte <= 0xf4) {
        point = byte & 0x7;
        remaining = 3;
        if (byte === 0xf0) lower = 0x90;
        if (byte === 0xf4) upper = 0x8f;
      } else {
        output += "\ufffd";
      }
    }
    if (remaining !== 0) output += "\ufffd";
    return start === 0 ? text : output + slice(text, start);
  }

  return freeze({ __proto__: null, encode, decode });
});
