(function (kit) {
  "use strict";
  const {
    Proxy, TypeError, WeakMap, create, defineProperty, freeze, group, interfacePrototype,
    ownKeys, toStringTag, toWellFormed, weakGet, weakSet,
  } = kit;
  const { URLSearchParams, linkedParams, replaceQuery } = group("urlParams");
  const parser = () => group("urlParser");
  const urls = new WeakMap();
  const usv = (input) => toWellFormed(`${input}`);
  const optionalBase = (input) => input === undefined ? undefined : usv(input);

  const urlOf = (receiver) => {
    const url = weakGet(urls, receiver);
    if (url === undefined) throw new TypeError("invalid URL receiver");
    return url;
  };

  const parseInput = (input, base) => {
    const { parse } = parser();
    if (base === undefined) return parse(input);
    const parsedBase = parse(base);
    return parsedBase === null ? null : parse(input, parsedBase);
  };

  const checkInput = (count) => {
    if (count === 0) throw new TypeError("URL requires an input");
  };

  const makeURL = (prototype, record) => {
    const object = create(prototype);
    weakSet(urls, object, { __proto__: null, record, params: null });
    return object;
  };

  const replaceURL = (url, record) => {
    // Parse the new list before publishing either change in a URL and params pair.
    if (url.params !== null) replaceQuery(url.params, record.query);
    url.record = record;
  };

  const setAttribute = (receiver, key, value) => {
    const url = urlOf(receiver);
    const text = usv(value);
    // String conversion can reenter this URL, so read the record after conversion.
    const record = parser().update(url.record, key, text);
    if (key === "search") replaceURL(url, record);
    else url.record = record;
  };

  const hrefOf = (receiver) => {
    const { record } = urlOf(receiver);
    return parser().serialize(record);
  };

  const target = class URL {
    static canParse(input, base = undefined) {
      checkInput(arguments.length);
      return parseInput(usv(input), optionalBase(base)) !== null;
    }
    static parse(input, base = undefined) {
      checkInput(arguments.length);
      const record = parseInput(usv(input), optionalBase(base));
      return record === null ? null : makeURL(prototype, record);
    }

    get href() { return hrefOf(this); }
    set href(value) {
      const url = urlOf(this);
      const record = parseInput(usv(value));
      if (record === null) throw new TypeError("invalid URL");
      replaceURL(url, record);
    }
    get origin() {
      const { record } = urlOf(this);
      return parser().origin(record);
    }
    get protocol() { return `${urlOf(this).record.scheme}:`; }
    set protocol(value) { setAttribute(this, "protocol", value); }
    get username() { return urlOf(this).record.username; }
    set username(value) { setAttribute(this, "username", value); }
    get password() { return urlOf(this).record.password; }
    set password(value) { setAttribute(this, "password", value); }
    get host() {
      const { host, port } = urlOf(this).record;
      return host === null ? "" : port === "" ? host : `${host}:${port}`;
    }
    set host(value) { setAttribute(this, "host", value); }
    get hostname() { return urlOf(this).record.host ?? ""; }
    set hostname(value) { setAttribute(this, "hostname", value); }
    get port() { return urlOf(this).record.port; }
    set port(value) { setAttribute(this, "port", value); }
    get pathname() {
      const { record } = urlOf(this);
      return parser().pathText(record);
    }
    set pathname(value) { setAttribute(this, "pathname", value); }
    get search() {
      const { query } = urlOf(this).record;
      return query ? `?${query}` : "";
    }
    set search(value) { setAttribute(this, "search", value); }
    get searchParams() {
      const url = urlOf(this);
      if (url.params === null) {
        url.params = linkedParams(url.record.query, (query) => {
          url.record = parser().setQuery(url.record, query);
        });
      }
      return url.params;
    }
    get hash() {
      const { fragment } = urlOf(this).record;
      return fragment ? `#${fragment}` : "";
    }
    set hash(value) { setAttribute(this, "hash", value); }
    toJSON() { return hrefOf(this); }
    toString() { return hrefOf(this); }
  };

  const prototype = target.prototype;
  defineProperty(target, "length", { __proto__: null, value: 1 });
  defineProperty(target, "canParse", { __proto__: null, enumerable: true });
  defineProperty(target, "parse", { __proto__: null, enumerable: true });
  const URL = new Proxy(target, {
    __proto__: null,
    construct(_target, args, newTarget) {
      checkInput(args.length);
      const input = usv(args[0]);
      const base = args.length > 1 ? optionalBase(args[1]) : undefined;
      const instancePrototype = interfacePrototype(newTarget, prototype);
      const record = parseInput(input, base);
      if (record === null) throw new TypeError("invalid URL");
      return makeURL(instancePrototype, record);
    },
  });
  defineProperty(prototype, "constructor", { __proto__: null, value: URL });
  const keys = ownKeys(prototype);
  for (let i = 0; i < keys.length; i++) {
    if (keys[i] !== "constructor") {
      defineProperty(prototype, keys[i], { __proto__: null, enumerable: true });
    }
  }
  defineProperty(prototype, toStringTag, { __proto__: null, value: "URL", configurable: true });

  return freeze({ __proto__: null, URL, URLSearchParams });
});
