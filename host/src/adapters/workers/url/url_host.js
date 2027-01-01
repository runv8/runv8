(function (kit) {
  "use strict";
  const { charCodeAt, freeze, group, indexOf, list, numberToString, toLowerCase } = kit;
  const { decode, encode } = group("urlCodec");

  // Address sizes and numeric syntax are fixed by the WHATWG URL Standard.
  const ipv4Octets = 4;
  const octetBase = 256;
  const ipv4Limit = octetBase ** ipv4Octets;
  const ipv6Pieces = 8;
  const ipv6HexDigits = 4;

  function forbiddenHost(character) {
    return indexOf("\0\t\n\r #/:<>?@[\\]^|", character) !== -1;
  }

  function hexDigit(code) {
    if (code >= 0x30 && code <= 0x39) return code - 0x30;
    const lower = code | 0x20;
    return lower >= 0x61 && lower <= 0x66 ? lower - 0x61 + 10 : -1;
  }

  function hexPrefix(text, start, end) {
    return start + 1 < end && text[start] === "0" &&
      (text[start + 1] === "x" || text[start + 1] === "X");
  }

  function ipv4Number(text, start, end) {
    if (start === end) return -1;
    let radix = 10;
    if (hexPrefix(text, start, end)) {
      radix = 16;
      start += 2;
    } else if (start + 1 < end && text[start] === "0") {
      radix = 8;
      start += 1;
    }

    let value = 0;
    for (let i = start; i < end; i += 1) {
      const digit = hexDigit(charCodeAt(text, i));
      if (digit < 0 || digit >= radix) return -1;
      // Keep checking syntax after overflow for the ends-in-a-number decision.
      if (value < ipv4Limit) value = value * radix + digit;
    }
    return value;
  }

  function endsInNumber(text, end) {
    let start = end;
    while (start > 0 && text[start - 1] !== ".") start -= 1;
    if (start === end) return false;
    if (hexPrefix(text, start, end)) return ipv4Number(text, start, end) >= 0;
    for (let i = start; i < end; i += 1) {
      const code = charCodeAt(text, i);
      if (code < 0x30 || code > 0x39) return false;
    }
    return true;
  }

  function serializeIPv4(address) {
    return `${address >>> 24}.${(address >>> 16) & 255}.${(address >>> 8) & 255}.${address & 255}`;
  }

  function parseIPv4(text, end) {
    let start = 0;
    let address = 0;
    for (let i = 0; i < ipv4Octets; i += 1) {
      const dot = indexOf(text, ".", start);
      const last = dot === -1 || dot === end;
      const value = ipv4Number(text, start, last ? end : dot);
      if (value < 0) return null;

      const remaining = ipv4Octets - i;
      if (last) return value < octetBase ** remaining ? serializeIPv4(address + value) : null;
      if (value >= octetBase) return null;
      address += value * octetBase ** (remaining - 1);
      start = dot + 1;
    }
    return null;
  }

  // An IPv4 tail inside IPv6 requires four decimal octets without leading zeros.
  function embeddedIPv4(text, start, end) {
    let i = start;
    let address = 0;
    for (let octet = 0; octet < ipv4Octets; octet += 1) {
      if (octet > 0) {
        if (i === end || text[i] !== ".") return null;
        i += 1;
      }
      const first = i;
      let value = 0;
      while (i < end) {
        const digit = charCodeAt(text, i) - 0x30;
        if (digit < 0 || digit > 9) break;
        if (i > first && value === 0) return null;
        value = value * 10 + digit;
        if (value >= octetBase) return null;
        i += 1;
      }
      if (i === first) return null;
      address = address * octetBase + value;
    }
    return i === end ? address : null;
  }

  function serializeIPv6(pieces) {
    // Compress the first longest run of two or more zero pieces.
    let compressionStart = -1;
    let compressionLength = 1;
    let runStart = 0;
    for (let i = 0; i < ipv6Pieces; i += 1) {
      if (pieces[i] !== 0) {
        runStart = i + 1;
        continue;
      }
      const runLength = i - runStart + 1;
      if (runLength > compressionLength) {
        compressionStart = runStart;
        compressionLength = runLength;
      }
    }

    let output = "[";
    const compressionEnd = compressionStart + compressionLength;
    for (let i = 0; i < ipv6Pieces; i += 1) {
      if (i === compressionStart) {
        output += "::";
        i = compressionEnd - 1;
      } else {
        if (i > 0 && i !== compressionEnd) output += ":";
        output += numberToString(pieces[i], 16);
      }
    }
    return output + "]";
  }

  function parseIPv6(text) {
    const end = text.length - 1;
    const pieces = list();
    let i = 1;
    let compression = -1;
    if (i < end && text[i] === ":") {
      if (i + 1 >= end || text[i + 1] !== ":") return null;
      compression = 0;
      i += 2;
    }

    while (i < end) {
      if (pieces.length === ipv6Pieces) return null;
      const first = i;
      let word = 0;
      while (i < end && i - first < ipv6HexDigits) {
        const digit = hexDigit(charCodeAt(text, i));
        if (digit < 0) break;
        word = word * 16 + digit;
        i += 1;
      }
      if (i === first) return null;
      if (i < end && text[i] === ".") {
        if (pieces.length > ipv6Pieces - 2) return null;
        const address = embeddedIPv4(text, first, end);
        if (address === null) return null;
        pieces[pieces.length] = address >>> 16;
        pieces[pieces.length] = address & 0xffff;
        break;
      }
      pieces[pieces.length] = word;

      if (i === end) break;
      if (text[i] !== ":") return null;
      i += 1;
      if (i === end) return null;
      if (text[i] === ":") {
        if (compression !== -1) return null;
        compression = pieces.length;
        i += 1;
      }
    }

    if (compression === -1) {
      if (pieces.length !== ipv6Pieces) return null;
    } else {
      const missing = ipv6Pieces - pieces.length;
      if (missing === 0) return null;
      for (let p = pieces.length - 1; p >= compression; p -= 1) {
        pieces[p + missing] = pieces[p];
      }
      for (let p = compression; p < compression + missing; p += 1) pieces[p] = 0;
    }
    return serializeIPv6(pieces);
  }

  function asciiDomain(domain) {
    for (let i = 0; i < domain.length; i += 1) {
      if (charCodeAt(domain, i) > 0x7f) return group("urlIdna").toASCII(domain);
    }
    // All-ASCII domains, including ACE labels, use the web compatibility path.
    return toLowerCase(domain);
  }

  function parseHost(text, special) {
    if (text.length === 0) return "";
    if (text[0] === "[") return text[text.length - 1] === "]" ? parseIPv6(text) : null;
    if (!special) {
      for (let i = 0; i < text.length; i += 1) {
        if (forbiddenHost(text[i])) return null;
      }
      return encode(text, "c0");
    }

    const domain = asciiDomain(decode(text));
    if (domain === null || domain.length === 0) return null;
    for (let i = 0; i < domain.length; i += 1) {
      const code = charCodeAt(domain, i);
      if (code <= 0x1f || code === 0x7f || domain[i] === "%" || forbiddenHost(domain[i])) return null;
    }

    const end = domain[domain.length - 1] === "." ? domain.length - 1 : domain.length;
    return endsInNumber(domain, end) ? parseIPv4(domain, end) : domain;
  }

  return freeze({ __proto__: null, parseHost });
});
