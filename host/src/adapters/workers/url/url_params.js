(function (kit) {
  "use strict";
  const {
    Proxy, TypeError, WeakMap, apply, arrayPrototype, charCodeAt, create, defineProperty, freeze,
    getOwnPropertyDescriptor, group, interfacePrototype, isObject, iterator, iteratorPrototype, list,
    ownKeys, push, setPrototypeOf, slice, sort, toStringTag, toWellFormed, weakGet, weakSet,
  } = kit;

  const slots = new WeakMap();
  const iteratorSlots = new WeakMap();
  const pair = (name, value) => ({ __proto__: null, name, value });
  const scalar = (value) => toWellFormed(`${value}`);
  const stateOf = (receiver) => {
    const state = weakGet(slots, receiver);
    if (state === undefined) throw new TypeError("invalid URLSearchParams receiver");
    return state;
  };
  const requireArguments = (count, required, method) => {
    if (count < required) throw new TypeError(`URLSearchParams.${method} requires ${required} argument(s)`);
  };

  // The form parser splits on ampersands and uses only the first equals sign in each field.
  const parseForm = (query, start = 0) => {
    const pairs = list();
    if (query === null || start === query.length) return pairs;
    const { decode } = group("urlCodec");
    let equals = -1;
    for (let end = start; end <= query.length; end++) {
      const unit = end === query.length ? 0x26 : charCodeAt(query, end);
      if (unit === 0x26) {
        if (start !== end) {
          const name = decode(slice(query, start, equals === -1 ? end : equals), true);
          const value = equals === -1 ? "" : decode(slice(query, equals + 1, end), true);
          push(pairs, pair(name, value));
        }
        start = end + 1;
        equals = -1;
      } else if (unit === 0x3d && equals === -1) {
        equals = end;
      }
    }
    return pairs;
  };

  const serializePair = (encode, { name, value }) => encode(name, "form") + "=" + encode(value, "form");

  const serialize = (pairs) => {
    if (pairs.length === 0) return "";
    const { encode } = group("urlCodec");
    let query = "";
    for (let i = 0; i < pairs.length; i++) {
      if (i !== 0) query += "&";
      query += serializePair(encode, pairs[i]);
    }
    return query;
  };

  const iteratorMethod = (object) => {
    const method = object[iterator];
    if (method === null || method === undefined) return undefined;
    if (typeof method !== "function") throw new TypeError("iterator method must be callable");
    return method;
  };

  // Web IDL sequence conversion gets each iterator method and next only once.
  // Abrupt completion propagates without closing the iterator.
  const readSequence = (input, method, consume) => {
    const source = apply(method, input, []);
    if (!isObject(source)) throw new TypeError("iterator must be an object");
    const next = source.next;
    for (;;) {
      const step = apply(next, source, []);
      if (!isObject(step)) throw new TypeError("iterator result must be an object");
      if (step.done) return;
      consume(step.value);
    }
  };

  const sequenceInit = (input, method) => {
    const pairs = list();
    let invalid = false;
    readSequence(input, method, (item) => {
      const inner = isObject(item) ? iteratorMethod(item) : undefined;
      if (inner === undefined) throw new TypeError("URLSearchParams entries must be iterable objects");
      let width = 0;
      let name;
      let value;
      readSequence(item, inner, (element) => {
        const text = scalar(element);
        if (width === 0) name = text;
        else if (width === 1) value = text;
        width++;
      });
      // Check pair widths in the URLSearchParams constructor after converting all sequences.
      if (width !== 2) invalid = true;
      else push(pairs, pair(name, value));
    });
    return { __proto__: null, pairs, invalid };
  };

  const objectInit = (input) => {
    const method = iteratorMethod(input);
    if (method !== undefined) return sequenceInit(input, method);
    const pairs = list();
    const byName = { __proto__: null };
    const keys = ownKeys(input);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      if (!getOwnPropertyDescriptor(input, key)?.enumerable) continue;
      const name = scalar(key);
      const value = scalar(input[key]);
      const previous = byName[name];
      if (previous === undefined) {
        const entry = pair(name, value);
        byName[name] = entry;
        push(pairs, entry);
      } else {
        // Distinct original keys can convert to the same USVString. Keep the first position.
        previous.value = value;
      }
    }
    return { __proto__: null, pairs, invalid: false };
  };

  const commitQuery = (state, query) => {
    const { commit } = state;
    commit(query || null);
    state.formQuery = query;
  };
  const finishUpdate = (state, pairs) => {
    if (state.commit !== null) commitQuery(state, serialize(pairs));
    state.pairs = pairs;
  };
  const copyPairs = (pairs) => {
    const copy = list();
    for (let i = 0; i < pairs.length; i++) push(copy, pairs[i]);
    return copy;
  };
  const matches = (entry, name, value) => entry.name === name && (value === undefined || entry.value === value);
  const compareNames = (a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0;

  const paramsIteratorPrototype = {
    next() {
      const cursor = weakGet(iteratorSlots, this);
      if (cursor === undefined) throw new TypeError("invalid URLSearchParams Iterator receiver");
      const { pairs } = stateOf(cursor.target);
      if (cursor.index >= pairs.length) return { value: undefined, done: true };
      const { name, value } = pairs[cursor.index++];
      return { value: cursor.kind === "key" ? name : cursor.kind === "value" ? value : [name, value], done: false };
    },
    [toStringTag]: "URLSearchParams Iterator",
  };
  setPrototypeOf(paramsIteratorPrototype, iteratorPrototype);
  defineProperty(paramsIteratorPrototype, toStringTag, {
    __proto__: null, enumerable: false, writable: false,
  });

  const iterate = (target, kind) => {
    stateOf(target);
    const object = create(paramsIteratorPrototype);
    weakSet(iteratorSlots, object, { __proto__: null, target, kind, index: 0 });
    return object;
  };

  const prototype = {
    constructor: undefined,
    get size() { return stateOf(this).pairs.length; },
    append(name, value) {
      const state = stateOf(this);
      requireArguments(arguments.length, 2, "append");
      const entry = pair(scalar(name), scalar(value));
      // Conversion can reenter through user code. Read the current list only after it finishes.
      const { pairs, commit, formQuery } = state;
      if (commit === null) {
        push(pairs, entry);
        return;
      }
      const prefix = formQuery ?? serialize(pairs);
      const { encode } = group("urlCodec");
      const suffix = serializePair(encode, entry);
      // Concatenation lets V8 share the serialized prefix.
      const query = prefix.length === 0 ? suffix : prefix + ("&" + suffix);
      // The URL callback publishes its new record after building it. Restore the list on failure.
      const length = pairs.length;
      try {
        push(pairs, entry);
        commitQuery(state, query);
      } catch (error) {
        pairs.length = length;
        throw error;
      }
    },
    delete(name, value = undefined) {
      const state = stateOf(this);
      requireArguments(arguments.length, 1, "delete");
      name = scalar(name);
      if (value !== undefined) value = scalar(value);
      const { pairs } = state;
      const remaining = list();
      for (let i = 0; i < pairs.length; i++) {
        const entry = pairs[i];
        if (!matches(entry, name, value)) push(remaining, entry);
      }
      finishUpdate(state, remaining);
    },
    get(name) {
      const state = stateOf(this);
      requireArguments(arguments.length, 1, "get");
      name = scalar(name);
      const { pairs } = state;
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i].name === name) return pairs[i].value;
      }
      return null;
    },
    getAll(name) {
      const state = stateOf(this);
      requireArguments(arguments.length, 1, "getAll");
      name = scalar(name);
      const { pairs } = state;
      const values = list();
      for (let i = 0; i < pairs.length; i++) {
        const entry = pairs[i];
        if (entry.name === name) push(values, entry.value);
      }
      setPrototypeOf(values, arrayPrototype);
      return values;
    },
    has(name, value = undefined) {
      const state = stateOf(this);
      requireArguments(arguments.length, 1, "has");
      name = scalar(name);
      if (value !== undefined) value = scalar(value);
      const { pairs } = state;
      for (let i = 0; i < pairs.length; i++) {
        if (matches(pairs[i], name, value)) return true;
      }
      return false;
    },
    set(name, value) {
      const state = stateOf(this);
      requireArguments(arguments.length, 2, "set");
      name = scalar(name);
      const replacement = pair(name, scalar(value));
      const { pairs } = state;
      const updated = list();
      let found = false;
      for (let i = 0; i < pairs.length; i++) {
        const entry = pairs[i];
        if (entry.name !== name) {
          push(updated, entry);
        } else if (!found) {
          push(updated, replacement);
          found = true;
        }
      }
      if (!found) push(updated, replacement);
      finishUpdate(state, updated);
    },
    sort() {
      const state = stateOf(this);
      const pairs = state.commit === null ? state.pairs : copyPairs(state.pairs);
      sort(pairs, compareNames);
      finishUpdate(state, pairs);
    },
    entries() { return iterate(this, "entry"); },
    keys() { return iterate(this, "key"); },
    values() { return iterate(this, "value"); },
    forEach(callback, thisArg = undefined) {
      const state = stateOf(this);
      if (typeof callback !== "function") throw new TypeError("URLSearchParams.forEach requires a callable argument");
      for (let i = 0; i < state.pairs.length; i++) {
        const { name, value } = state.pairs[i];
        apply(callback, thisArg, [value, name, this]);
      }
    },
    toString() {
      const { pairs, formQuery } = stateOf(this);
      return formQuery ?? serialize(pairs);
    },
  };

  const makeParams = (proto, pairs, commit) => {
    const object = create(proto);
    // A linked mutation stores its canonical form query here, including the empty string.
    weakSet(slots, object, { __proto__: null, pairs, commit, formQuery: undefined });
    return object;
  };

  const URLSearchParams = new Proxy(function URLSearchParams() {}, {
    __proto__: null,
    apply() { throw new TypeError("URLSearchParams must be constructed with new"); },
    construct(_target, args, newTarget) {
      const input = args.length === 0 ? undefined : args[0];
      const init = isObject(input) ? objectInit(input) : input === undefined ? "" : scalar(input);
      const proto = interfacePrototype(newTarget, prototype);
      if (typeof init === "string") {
        const start = init.length !== 0 && charCodeAt(init, 0) === 0x3f ? 1 : 0;
        return makeParams(proto, parseForm(init, start), null);
      }
      if (init.invalid) throw new TypeError("URLSearchParams entries must contain exactly two items");
      return makeParams(proto, init.pairs, null);
    },
  });
  defineProperty(URLSearchParams, "prototype", { __proto__: null, value: prototype, writable: false });
  defineProperty(prototype, "constructor", {
    __proto__: null, value: URLSearchParams, writable: true, enumerable: false, configurable: true,
  });
  defineProperty(prototype, iterator, {
    __proto__: null, value: prototype.entries, writable: true, configurable: true,
  });
  defineProperty(prototype, toStringTag, { __proto__: null, value: "URLSearchParams", configurable: true });

  const linkedParams = (query, commit) => makeParams(prototype, parseForm(query), commit);
  const replaceQuery = (params, query) => {
    const state = stateOf(params);
    state.pairs = parseForm(query);
    state.formQuery = undefined;
  };

  return freeze({ __proto__: null, URLSearchParams, linkedParams, replaceQuery });
});
