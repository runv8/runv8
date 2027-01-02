(function (kit) {
  "use strict";

  const { freeze, group, indexOf, join, list, slice, toLowerCase } = kit;
  const { encode } = group("urlCodec");
  const { parseHost } = group("urlHost");

  // Special schemes and default ports are defined by the URL Standard.
  const defaultPort = freeze({ __proto__: null, ftp: "21", file: "", http: "80", https: "443", ws: "80", wss: "443" });
  const emptyPath = freeze(list());

  function newRecord(scheme) {
    return {
      __proto__: null,
      scheme, username: "", password: "", host: null, port: "", path: emptyPath, query: null, fragment: null,
    };
  }

  function copyRecord(url) {
    return {
      __proto__: null,
      scheme: url.scheme, username: url.username, password: url.password, host: url.host, port: url.port,
      path: url.path, query: url.query, fragment: url.fragment,
    };
  }

  function copyAuthority(url, base) {
    url.username = base.username;
    url.password = base.password;
    url.host = base.host;
    url.port = base.port;
  }

  const opaque = (url) => typeof url.path === "string";
  const special = (url) => defaultPort[url.scheme] !== undefined;
  const credentials = (url) => url.username !== "" || url.password !== "";
  const allowsCredentialsAndPort = (url) => url.host !== null && url.host !== "" && url.scheme !== "file";
  const at = (input, offset) => offset < input.length ? input[offset] : "";
  const alpha = (c) => (c >= "a" && c <= "z") || (c >= "A" && c <= "Z");
  const digit = (c) => c >= "0" && c <= "9";
  const slash = (c, isSpecial) => c === "/" || (isSpecial && c === "\\");
  const suffixStart = (c) => c === "?" || c === "#";
  const endOfAuthority = (c, isSpecial) => c === "" || slash(c, isSpecial) || suffixStart(c);

  function prepare(input, trim) {
    let start = 0;
    let end = input.length;
    if (trim) {
      while (start < end && input[start] <= " ") start++;
      while (end > start && input[end - 1] <= " ") end--;
    }
    let output = "";
    let segment = start;
    for (let i = start; i < end; i++) {
      const c = input[i];
      if (c === "\t" || c === "\n" || c === "\r") {
        output += slice(input, segment, i);
        segment = i + 1;
      }
    }
    return output + slice(input, segment, end);
  }

  function schemeEnd(input) {
    if (!alpha(at(input, 0))) return -1;
    for (let i = 1; i < input.length; i++) {
      const c = input[i];
      if (c === ":") return i;
      if (!alpha(c) && !digit(c) && c !== "+" && c !== "-" && c !== ".") break;
    }
    return -1;
  }

  function readPort(url, input, start, override) {
    let end = start;
    let port = 0;
    while (end < input.length && digit(input[end])) {
      // A URL port is a 16-bit unsigned integer in the URL Standard.
      const value = +input[end];
      port = port * 10 + value;
      if (port > 0xffff) return -1;
      end++;
    }
    if (!override && !endOfAuthority(at(input, end), special(url))) return -1;
    if (end !== start) {
      const value = `${port}`;
      url.port = value === defaultPort[url.scheme] ? "" : value;
    }
    return end;
  }

  function readHost(url, input, start, override = "") {
    const isSpecial = special(url);
    let end = start;
    let insideBrackets = false;
    let c = at(input, end);
    while (!endOfAuthority(c, isSpecial) && (c !== ":" || insideBrackets)) {
      if (c === "[") insideBrackets = true;
      if (c === "]") insideBrackets = false;
      c = at(input, ++end);
    }
    const hasPort = c === ":";
    if (hasPort && override === "hostname") return -1;
    if (end === start && (isSpecial || hasPort || credentials(url) || url.port !== "")) return -1;
    const host = parseHost(slice(input, start, end), isSpecial);
    if (host === null) return -1;
    // Host assignment precedes port validation, including in the host setter.
    url.host = host;
    return hasPort ? readPort(url, input, end + 1, override !== "") : end;
  }

  function readAuthority(url, input, start) {
    const isSpecial = special(url);
    let lastAt = -1;
    let end = start;
    while (!endOfAuthority(at(input, end), isSpecial)) {
      if (input[end] === "@") lastAt = end;
      end++;
    }
    if (lastAt !== -1) {
      if (lastAt + 1 === end) return -1;
      // Earlier at signs are userinfo. The first colon alone separates its fields.
      const userinfo = slice(input, start, lastAt);
      const colon = indexOf(userinfo, ":");
      if (colon === -1) {
        url.username = encode(userinfo, "userinfo");
      } else {
        url.username = encode(slice(userinfo, 0, colon), "userinfo");
        url.password = encode(slice(userinfo, colon + 1), "userinfo");
      }
      start = lastAt + 1;
    }
    return readHost(url, input, start);
  }

  function skipSpecialSlashes(input, start) {
    while (slash(at(input, start), true)) start++;
    return start;
  }

  function readSuffix(url, input, start) {
    if (at(input, start) === "?") {
      const hash = indexOf(input, "#", start + 1);
      const end = hash === -1 ? input.length : hash;
      url.query = encode(slice(input, start + 1, end), special(url) ? "special-query" : "query");
      start = end;
    }
    if (at(input, start) === "#") url.fragment = encode(slice(input, start + 1), "fragment");
    return url;
  }

  const drive = (first, second) => alpha(first) && (second === ":" || second === "|");
  const startsWithDrive = (input, start) =>
    drive(at(input, start), at(input, start + 1)) && endOfAuthority(at(input, start + 2), true);
  const normalizedDrive = (segment) => segment.length === 2 && alpha(segment[0]) && segment[1] === ":";

  function shortenedLength(url, path) {
    const length = path.length;
    if (length === 0 || (url.scheme === "file" && length === 1 && normalizedDrive(path[0]))) return length;
    return length - 1;
  }

  function readPath(url, input, start, override = false, prefix = emptyPath, length = prefix.length) {
    const path = list();
    for (let i = 0; i < length; i++) path[i] = prefix[i];
    const isSpecial = special(url);
    let begin = start;
    for (let end = start; end <= input.length; end++) {
      const c = at(input, end);
      const separator = slash(c, isSpecial);
      if (!separator && c !== "" && (override || !suffixStart(c))) continue;
      const raw = slice(input, begin, end);
      // The encoded dot spellings already consist entirely of path-safe characters.
      const dot = raw.length <= "%2e%2e".length ? toLowerCase(raw) : raw;
      if (dot === ".." || dot === ".%2e" || dot === "%2e." || dot === "%2e%2e") {
        path.length = shortenedLength(url, path);
        if (!separator) path[path.length] = "";
      } else if (dot === "." || dot === "%2e") {
        if (!separator) path[path.length] = "";
      } else if (url.scheme === "file" && path.length === 0 && raw.length === 2 && drive(raw[0], raw[1])) {
        path[0] = `${raw[0]}:`;
      } else {
        path[path.length] = encode(raw, "path");
      }
      if (!separator) {
        url.path = path;
        return readSuffix(url, input, end);
      }
      begin = end + 1;
    }
  }

  function startPath(url, input, start, override = false) {
    const c = at(input, start);
    const isSpecial = special(url);
    if (slash(c, isSpecial)) return readPath(url, input, start + 1, override);
    if (isSpecial || (c !== "" && (override || !suffixStart(c))) || (override && url.host === null)) {
      return readPath(url, input, start, override);
    }
    return readSuffix(url, input, start);
  }

  function readOpaquePath(url, input, start) {
    let end = start;
    while (end < input.length && !suffixStart(input[end])) end++;
    if (end > start && end < input.length && input[end - 1] === " ") {
      url.path = encode(slice(input, start, end - 1), "c0") + "%20";
    } else {
      url.path = encode(slice(input, start, end), "c0");
    }
    return readSuffix(url, input, end);
  }

  function readFileHost(url, input, start, end) {
    const host = parseHost(slice(input, start, end), true);
    if (host === null) return false;
    url.host = host === "localhost" ? "" : host;
    return true;
  }

  function fileHostEnd(input, start) {
    while (!endOfAuthority(at(input, start), true)) start++;
    return start;
  }

  function readFile(url, input, start, base) {
    url.host = "";
    const fileBase = base !== null && base.scheme === "file" ? base : null;
    const c = at(input, start);
    if (slash(c, true)) {
      start++;
      if (slash(at(input, start), true)) {
        start++;
        const end = fileHostEnd(input, start);
        // A drive in the file host state becomes the first path segment.
        if (end - start === 2 && drive(input[start], input[start + 1])) return readPath(url, input, start);
        return readFileHost(url, input, start, end) ? startPath(url, input, end) : null;
      }
      if (fileBase !== null) {
        url.host = fileBase.host;
        const path = fileBase.path;
        if (!startsWithDrive(input, start) && path.length !== 0 && normalizedDrive(path[0])) {
          return readPath(url, input, start, false, path, 1);
        }
      }
      return readPath(url, input, start);
    }
    if (fileBase === null) return readPath(url, input, start);
    url.host = fileBase.host;
    if (c === "" || suffixStart(c)) {
      url.path = fileBase.path;
      url.query = fileBase.query;
      return readSuffix(url, input, start);
    }
    const path = fileBase.path;
    const length = startsWithDrive(input, start) ? 0 : shortenedLength(url, path);
    return readPath(url, input, start, false, path, length);
  }

  function readNetworkPath(url, input, start) {
    const end = readAuthority(url, input, start);
    return end === -1 ? null : startPath(url, input, end);
  }

  function readRelative(url, input, start, base) {
    const isSpecial = special(url);
    const c = at(input, start);
    if (opaque(base)) {
      if (c !== "#") return null;
      url.path = base.path;
      url.query = base.query;
      return readSuffix(url, input, start);
    }
    if (slash(c, isSpecial)) {
      start++;
      if (slash(at(input, start), isSpecial)) {
        return readNetworkPath(url, input, isSpecial ? skipSpecialSlashes(input, start) : start + 1);
      }
      copyAuthority(url, base);
      return readPath(url, input, start);
    }
    copyAuthority(url, base);
    if (c === "" || suffixStart(c)) {
      url.path = base.path;
      url.query = base.query;
      return readSuffix(url, input, start);
    }
    return readPath(url, input, start, false, base.path, shortenedLength(url, base.path));
  }

  function parse(input, base = null) {
    input = prepare(input, true);
    const end = schemeEnd(input);
    if (end === -1 && base === null) return null;
    const scheme = end === -1 ? base.scheme : toLowerCase(slice(input, 0, end));
    const url = newRecord(scheme);
    const start = end + 1;
    if (scheme === "file") return readFile(url, input, start, base);
    if (end === -1 || (special(url) && base !== null && scheme === base.scheme)) {
      return readRelative(url, input, start, base);
    }
    if (special(url)) return readNetworkPath(url, input, skipSpecialSlashes(input, start));
    if (at(input, start) !== "/") return readOpaquePath(url, input, start);
    if (at(input, start + 1) === "/") return readNetworkPath(url, input, start + 2);
    return readPath(url, input, start + 1);
  }

  function setScheme(url, input) {
    const end = schemeEnd(input);
    if (end === -1) return;
    const scheme = toLowerCase(slice(input, 0, end));
    if (special(url) !== (defaultPort[scheme] !== undefined)) return;
    if (scheme === "file" && (credentials(url) || url.port !== "")) return;
    if (url.scheme === "file" && url.host === "") return;
    url.scheme = scheme;
    if (url.port === defaultPort[scheme]) url.port = "";
  }

  function setQuery(record, query) {
    // The opaque parser escapes a final space before a delimiter, so removing the
    // query or fragment cannot expose a trailing literal space in the path.
    const url = copyRecord(record);
    url.query = query;
    return url;
  }

  function update(record, key, value) {
    const url = copyRecord(record);
    switch (key) {
      case "protocol":
        setScheme(url, prepare(value + ":", false));
        break;
      case "username":
      case "password":
        if (allowsCredentialsAndPort(url)) url[key] = encode(value, "userinfo");
        break;
      case "host":
      case "hostname": {
        if (opaque(url)) break;
        const input = prepare(value, false);
        if (url.scheme === "file") readFileHost(url, input, 0, fileHostEnd(input, 0));
        else readHost(url, input, 0, key);
        break;
      }
      case "port":
        if (!allowsCredentialsAndPort(url)) break;
        if (value === "") url.port = "";
        else readPort(url, prepare(value, false), 0, true);
        break;
      case "pathname":
        if (opaque(url)) break;
        url.path = emptyPath;
        startPath(url, prepare(value, false), 0, true);
        break;
      case "search":
        url.query = value === "" ? null : encode(
          prepare(at(value, 0) === "?" ? slice(value, 1) : value, false),
          special(url) ? "special-query" : "query",
        );
        break;
      case "hash":
        url.fragment = value === "" ? null : encode(
          prepare(at(value, 0) === "#" ? slice(value, 1) : value, false), "fragment",
        );
        break;
    }
    return url;
  }

  function pathText(url) {
    if (opaque(url)) return url.path;
    return url.path.length === 0 ? "" : "/" + join(url.path, "/");
  }

  function hostAndPort(url) {
    return url.port === "" ? url.host : `${url.host}:${url.port}`;
  }

  function serialize(url) {
    let output = `${url.scheme}:`;
    if (url.host !== null) {
      output += "//";
      if (credentials(url)) {
        output += url.username;
        if (url.password !== "") output += `:${url.password}`;
        output += "@";
      }
      output += hostAndPort(url);
    } else if (!opaque(url) && url.path.length > 1 && url.path[0] === "") {
      output += "/.";
    }
    output += pathText(url);
    if (url.query !== null) output += `?${url.query}`;
    if (url.fragment !== null) output += `#${url.fragment}`;
    return output;
  }

  function origin(url) {
    if (url.scheme === "blob") {
      url = parse(pathText(url));
      if (url === null || (url.scheme !== "http" && url.scheme !== "https")) return "null";
    }
    if (!special(url) || url.scheme === "file") return "null";
    return `${url.scheme}://${hostAndPort(url)}`;
  }

  return freeze({ __proto__: null, parse, update, serialize, origin, pathText, setQuery });
});
