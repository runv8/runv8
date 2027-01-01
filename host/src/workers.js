// What a module whose default export has a fetch method sees of the Workers API: Headers,
// Request and Response, after the WHATWG Fetch standard, setTimeout, setInterval, clearTimeout,
// clearInterval, queueMicrotask, fetch, lazy Web APIs and the bindings in env. The Host runs
// this before the module, in the module's context, gives it native functions and limits for a call,
// and keeps the functions it returns. Everything it takes from the built-ins it
// takes here, so that a module that changes them later does not change what the Host does.
(function (timerTime, enter, current, report, bytesOf, textOf, copyOf, start, read, maxTotal, maxActive, maxTimers, maxKey, load, validate, cancel, callOpen, rememberDOMException, unitCapacity, readUnits, writeUnits, maxStringLength, cryptoDigest, cryptoKey, cryptoSign, cryptoVerify, cryptoRandom, bodyReady, appendBodyChunk) {
  "use strict";
  const { ArrayBuffer, Array, JSON, Math, Object, Reflect, RegExp, String, Symbol } = globalThis;
  const { Error, Number, Promise, Proxy, TypeError, RangeError, SharedArrayBuffer, WeakMap, WeakRef } = globalThis;
  const { DataView, Uint8Array, Uint16Array } = globalThis;
  const { apply, defineProperty, getOwnPropertyDescriptor, getPrototypeOf, ownKeys, setPrototypeOf } = Reflect;
  const { create, freeze, isFrozen } = Object;
  const { parse, stringify } = JSON;
  const { ceil, floor, min, trunc } = Math;
  const { isFinite, isSafeInteger } = Number;
  const { isView } = ArrayBuffer;
  const global = globalThis;
  const { iterator, asyncIterator, toStringTag } = Symbol;
  const arrayPrototype = Array.prototype;
  const iteratorPrototype = getPrototypeOf(getPrototypeOf(arrayPrototype[iterator]()));
  const asyncIteratorPrototype = getPrototypeOf(getPrototypeOf(getPrototypeOf((async function* () {})())));
  const uncurry = Function.prototype.bind.bind(Function.prototype.call);
  const sort = uncurry(Array.prototype.sort);
  const arraySlice = uncurry(Array.prototype.slice);
  const exec = uncurry(RegExp.prototype.exec);
  const charCodeAt = uncurry(String.prototype.charCodeAt);
  const slice = uncurry(String.prototype.slice);
  const toLowerCase = uncurry(String.prototype.toLowerCase);
  const toUpperCase = uncurry(String.prototype.toUpperCase);
  const toWellFormed = uncurry(String.prototype.toWellFormed);
  const then = uncurry(Promise.prototype.then);

  // Only the bootstrap and its group factories can see these records. An absent entry is
  // unread, null is loading, and a frozen record holds all of a group's exports.
  const groups = { __proto__: null };
  const group = (name, initialize = true) => {
    const value = groups[name];
    if (!initialize) return value ?? undefined;
    if (value === null) throw new TypeError("recursive initialization of a built-in Web API group");
    if (value !== undefined) return value;
    groups[name] = null;
    try {
      const exports = load(name, kit);
      groups[name] = exports;
      return exports;
    } catch (error) {
      delete groups[name];
      throw error;
    }
  };
  // What queueMicrotask() chains to. `then` asks a promise for its constructor, so this one
  // answers for itself and never asks what a module may have changed.
  const settled = Promise.resolve();
  defineProperty(settled, "constructor", { __proto__: null, value: undefined });
  const getter = (prototype, key) => uncurry(getOwnPropertyDescriptor(prototype, key).get);
  const bufferLength = getter(ArrayBuffer.prototype, "byteLength");
  const sharedLength = getter(SharedArrayBuffer.prototype, "byteLength");
  const typedArrayPrototype = getPrototypeOf(Uint8Array.prototype);
  const setBytes = uncurry(typedArrayPrototype.set);

  // An array that neither reads nor writes anything through Array.prototype.
  const list = () => {
    const array = [];
    setPrototypeOf(array, null);
    return array;
  };

  const isObject = (value) => value !== null &&
    (typeof value === "object" || typeof value === "function");

  const realmResolved = { __proto__: null };
  const speciesHandler = { __proto__: null, get() { throw realmResolved; } };
  const interfacePrototype = (newTarget, fallback) => {
    const prototype = newTarget.prototype;
    if (isObject(prototype)) return prototype;
    // ArraySpeciesCreate resolves the realm of a constructor before reading its species.
    // Workers have one realm. A private proxy stops the species read without calling user code.
    const holder = { __proto__: null };
    defineProperty(holder, "constructor", {
      __proto__: null, value: new Proxy(newTarget, speciesHandler),
    });
    const array = [];
    setPrototypeOf(array, holder);
    try {
      arraySlice(array, 0, 0);
    } catch (error) {
      if (error !== realmResolved) throw error;
    }
    return fallback;
  };

  const kit = freeze({
    __proto__: null,
    Error, errorPrototype: Error.prototype, Promise, Proxy, TypeError, WeakMap, WeakRef,
    apply, create, defineProperty, freeze, getOwnPropertyDescriptor, isFrozen, list, ownKeys,
    setPrototypeOf, trunc, isFinite, isSafeInteger, iterator, toStringTag,
    deref: uncurry(WeakRef.prototype.deref),
    weakGet: uncurry(WeakMap.prototype.get),
    weakSet: uncurry(WeakMap.prototype.set),
    asyncIterator, asyncIteratorPrototype, react: load.react, markPromiseHandled: load.markPromiseHandled,
    reserve(callback) {
      then(settled, callback);
    },
    reportListener: (error) => report(error, true),
    scheduleAbortTimeout: (ms, callback) => scheduleAbortTimeout(ms, callback),
    cancelFetch: (handle, reason) => cancelFetch(handle, reason),
    rememberDOMException,
    global, RangeError, Uint8Array, Uint16Array, min, isObject, interfacePrototype, isView,
    unitCapacity, readUnits, writeUnits, maxStringLength, ceil,
    cryptoDigest, cryptoKey, cryptoSign, cryptoVerify, cryptoRandom,
    charCodeAt, fromCharCode: String.fromCharCode,
    bufferLength, sharedLength,
    bufferDetached: getter(ArrayBuffer.prototype, "detached"),
    bufferResizable: getter(ArrayBuffer.prototype, "resizable"),
    bufferGrowable: getter(SharedArrayBuffer.prototype, "growable"),
    typedArrayName: getter(typedArrayPrototype, toStringTag),
    typedArrayBuffer: getter(typedArrayPrototype, "buffer"),
    typedArrayLength: getter(typedArrayPrototype, "length"),
    typedArrayByteLength: getter(typedArrayPrototype, "byteLength"),
    typedArrayByteOffset: getter(typedArrayPrototype, "byteOffset"),
    dataViewBuffer: getter(DataView.prototype, "buffer"),
    dataViewByteLength: getter(DataView.prototype, "byteLength"),
    dataViewByteOffset: getter(DataView.prototype, "byteOffset"),
    arrayPrototype, iteratorPrototype, sort, floor, slice, toLowerCase, toWellFormed,
    codePointAt: uncurry(String.prototype.codePointAt),
    fromCodePoint: String.fromCodePoint,
    indexOf: uncurry(String.prototype.indexOf),
    join: uncurry(Array.prototype.join),
    numberToString: uncurry(Number.prototype.toString),
    push: uncurry(Array.prototype.push),
    bodyOwnerOpen: (cell) => bodyOwnerOpen(cell),
    bodyDemand: (cell) => bodyDemand(cell),
    bodyReadReady: (cell) => bodyReadReady(cell),
    bodyChunk: (cell, chunk) => bodyChunk(cell, chunk),
    bodySnapshot: (cell, snapshot) => bodySnapshot(cell, snapshot),
    bodyTextChunk: (cell, text) => bodyTextChunk(cell, text),
    bodyEnd: (cell, end, error) => bodyEnd(cell, end, error),
    snapshotBytes: (chunk) => snapshotBytes(chunk),
    bytesFromSnapshot: (snapshot) => bytesFromSnapshot(snapshot),
    bufferFromFixed: (chunk) => bufferFromFixed(chunk),
    bytesFromText: (text) => new Uint8Array(bytesOf(text, false)),
    watchBody: (signal, target, abort) => groups.events.watchBody(signal, target, abort),
    abortReason: (signal) => abortReason(signal),
    group,
  });

  const token = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

  const headerName = (name) => {
    const text = `${name}`;
    if (exec(token, text) === null) throw new TypeError(`invalid header name: ${text}`);
    return toLowerCase(text);
  };

  const isHttpSpace = (unit) => unit === 9 || unit === 10 || unit === 13 || unit === 32;

  const headerValue = (value) => {
    const text = `${value}`;
    let start = 0;
    let end = text.length;
    while (start < end && isHttpSpace(charCodeAt(text, start))) start++;
    while (end > start && isHttpSpace(charCodeAt(text, end - 1))) end--;
    for (let i = start; i < end; i++) {
      const unit = charCodeAt(text, i);
      if (unit === 0 || unit === 10 || unit === 13) throw new TypeError("invalid header value");
    }
    return slice(text, start, end);
  };

  const byName = (a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0);

  // The headers that are for one connection, or frame a message on it: fetch() sends none of the
  // module's, and shows none of a response's.
  const connectionOnly = {
    __proto__: null,
    connection: true,
    "keep-alive": true,
    "proxy-connection": true,
    te: true,
    trailer: true,
    "transfer-encoding": true,
    upgrade: true,
  };

  // The names of a response's fields, true for one that a Connection line of it gives: the fields
  // of that name are for the connection too (RFC 9110, 7.6.1). `pairs` holds names, in lower case,
  // and values in turn. A name that no field has is not kept, so that what the lines say takes no
  // room of the module's heap. What is not a token names no field, and is not lowered: a character
  // outside ASCII can lower to one inside it.
  const namedByConnection = (pairs) => {
    const named = { __proto__: null };
    for (let i = 0; i < pairs.length; i += 2) named[pairs[i]] = false;
    for (let i = 0; i < pairs.length; i += 2) {
      if (pairs[i] !== "connection") continue;
      const value = pairs[i + 1];
      let start = 0;
      for (let end = 0; end <= value.length; end++) {
        if (end < value.length && charCodeAt(value, end) !== 44) continue;
        const given = headerValue(slice(value, start, end));
        start = end + 1;
        if (exec(token, given) === null) continue;
        const name = toLowerCase(given);
        if (named[name] === false) named[name] = true;
      }
    }
    return named;
  };

  let incomingHeaders;
  let fieldsOf;
  let hasField;
  let addField;
  let freezeHeaders;
  let cloneHeaders;

  class Headers {
    // [name in lower case, value], in the order they were added.
    #fields = list();
    // What iteration reads: the fields by name, those of one name joined.
    #view = null;
    // Why they cannot be changed, when they cannot.
    #immutable = null;

    static {
      incomingHeaders = (record) => {
        const headers = new Headers();
        headers.#addRecord(record);
        headers.#immutable = "the headers of an incoming request cannot be changed";
        return headers;
      };
      freezeHeaders = (headers) => {
        headers.#immutable = "the headers of a fetched response cannot be changed";
      };
      cloneHeaders = (headers) => {
        const copy = new Headers();
        const fields = headers.#fields;
        for (let i = 0; i < fields.length; i++) copy.#fields[i] = fields[i];
        copy.#immutable = headers.#immutable;
        return copy;
      };
      fieldsOf = (headers) => headers.#fields;
      hasField = (headers, name) => headers.#find(name) !== null;
      addField = (headers, name, value) => headers.#add(name, value);
    }

    constructor(init) {
      if (init === undefined) return;
      if (init === null || (typeof init !== "object" && typeof init !== "function")) {
        throw new TypeError("Headers must be initialized with an object");
      }
      if (#fields in init) {
        const fields = init.#fields;
        for (let i = 0; i < fields.length; i++) this.#add(fields[i][0], fields[i][1]);
      } else if (init[iterator] !== undefined && init[iterator] !== null) {
        for (const pair of init) {
          const items = list();
          if (typeof pair === "object" && pair !== null) {
            for (const item of pair) items[items.length] = item;
          }
          if (items.length !== 2) {
            throw new TypeError("each entry of a Headers sequence must hold a name and a value");
          }
          this.#add(items[0], items[1]);
        }
      } else {
        this.#addRecord(init);
      }
    }

    #addRecord(record) {
      const keys = ownKeys(record);
      for (let i = 0; i < keys.length; i++) {
        const descriptor = getOwnPropertyDescriptor(record, keys[i]);
        if (descriptor !== undefined && descriptor.enumerable) this.#add(keys[i], record[keys[i]]);
      }
    }

    #add(name, value) {
      const field = [headerName(name), headerValue(value)];
      this.#fields[this.#fields.length] = field;
      this.#view = null;
    }

    #find(name) {
      const wanted = headerName(name);
      const fields = this.#fields;
      let value = null;
      for (let i = 0; i < fields.length; i++) {
        if (fields[i][0] !== wanted) continue;
        value = value === null ? fields[i][1] : `${value}, ${fields[i][1]}`;
      }
      return value;
    }

    // Keeps the other names, and puts `field`, if any, where the first of `name` was.
    #replace(name, field) {
      const fields = this.#fields;
      const kept = list();
      let pending = field;
      for (let i = 0; i < fields.length; i++) {
        if (fields[i][0] !== name) {
          kept[kept.length] = fields[i];
        } else if (pending !== null) {
          kept[kept.length] = pending;
          pending = null;
        }
      }
      if (pending !== null) kept[kept.length] = pending;
      this.#fields = kept;
      this.#view = null;
    }

    #mutate() {
      if (this.#immutable !== null) throw new TypeError(this.#immutable);
    }

    append(name, value) {
      this.#mutate();
      this.#add(name, value);
    }

    set(name, value) {
      this.#mutate();
      const wanted = headerName(name);
      this.#replace(wanted, [wanted, headerValue(value)]);
    }

    delete(name) {
      this.#mutate();
      this.#replace(headerName(name), null);
    }

    get(name) {
      return this.#find(name);
    }

    has(name) {
      return this.#find(name) !== null;
    }

    getSetCookie() {
      const fields = this.#fields;
      const values = list();
      for (let i = 0; i < fields.length; i++) {
        if (fields[i][0] === "set-cookie") values[values.length] = fields[i][1];
      }
      setPrototypeOf(values, arrayPrototype);
      return values;
    }

    #sorted() {
      if (this.#view !== null) return this.#view;
      const fields = this.#fields;
      const sorted = list();
      for (let i = 0; i < fields.length; i++) sorted[i] = fields[i];
      sort(sorted, byName);
      const view = list();
      for (let i = 0; i < sorted.length; i++) {
        const name = sorted[i][0];
        const value = sorted[i][1];
        const last = view[view.length - 1];
        if (last !== undefined && last[0] === name && name !== "set-cookie") {
          last[1] = `${last[1]}, ${value}`;
        } else {
          view[view.length] = [name, value];
        }
      }
      this.#view = view;
      return view;
    }

    *entries() {
      for (let i = 0; i < this.#sorted().length; i++) {
        const field = this.#sorted()[i];
        yield [field[0], field[1]];
      }
    }

    *keys() {
      for (let i = 0; i < this.#sorted().length; i++) yield this.#sorted()[i][0];
    }

    *values() {
      for (let i = 0; i < this.#sorted().length; i++) yield this.#sorted()[i][1];
    }

    forEach(callback, thisArg) {
      for (let i = 0; i < this.#sorted().length; i++) {
        const field = this.#sorted()[i];
        apply(callback, thisArg, [field[1], field[0], this]);
      }
    }
  }
  defineProperty(Headers.prototype, iterator, {
    value: Headers.prototype.entries,
    writable: true,
    configurable: true,
  });

  const usedUp = () => new TypeError("the body has already been used");
  const lostBytes = () => new TypeError(
    "the bytes of the request body are not available: the body and the headers together " +
      "are too large (text() and json() still work)",
  );
  const invalidChunk = () => new TypeError("a body stream must produce Uint8Array chunks");
  const streams = () => group("streams").bodyStreams;

  // UTF-8 decoding replaces invalid input and consumes only the first BOM.
  const decoded = (body) => {
    if (body === null) return "";
    const text = toWellFormed(body);
    return charCodeAt(text, 0) === 0xfeff ? slice(text, 1) : text;
  };
  const textFrom = (content) =>
    decoded(content === null || typeof content === "string" ? content : textOf(content));
  const newTextDecoder = () => group("encoding").bodyTextDecoder();
  const decodeBuffer = (buffer) => {
    const decoder = newTextDecoder();
    decoder.bytes(new Uint8Array(buffer));
    return decoder.finish();
  };

  const isBuffer = (value, length) => {
    try {
      length(value);
      return true;
    } catch {
      return false;
    }
  };
  const byteView = (value, view) => {
    const dataView = view && kit.typedArrayName(value) === undefined;
    const buffer = !view ? value : dataView ? kit.dataViewBuffer(value) : kit.typedArrayBuffer(value);
    if (isBuffer(buffer, sharedLength) || kit.bufferDetached(buffer) || kit.bufferResizable(buffer)) {
      throw new TypeError("a Response body must use a fixed, non-shared buffer");
    }
    if (!view) return new Uint8Array(buffer);
    const offset = dataView ? kit.dataViewByteOffset(value) : kit.typedArrayByteOffset(value);
    const length = dataView ? kit.dataViewByteLength(value) : kit.typedArrayByteLength(value);
    return new Uint8Array(buffer, offset, length);
  };

  // Snapshot on the V8 heap. Immutable string pieces can cross several clone
  // branches without retaining a mutable view or multiplying native buffers.
  const snapshotBytes = (chunk) => {
    if (kit.typedArrayName(chunk) !== "Uint8Array") return null;
    const length = kit.typedArrayLength(chunk);
    if (length === 0) return { __proto__: null, length, pieces: null };
    const pieces = list();
    const units = new Uint16Array(min(unitCapacity, length));
    for (let offset = 0; offset < length;) {
      const count = min(unitCapacity, length - offset);
      for (let i = 0; i < count; i++) units[i] = chunk[offset + i];
      const piece = writeUnits(units, count);
      if (typeof piece !== "string") throw new RangeError("could not copy a body chunk");
      pieces[pieces.length] = piece;
      offset += count;
    }
    return { __proto__: null, length, pieces };
  };

  const putSnapshot = (into, offset, snapshot) => {
    const pieces = snapshot.pieces;
    if (pieces === null) return offset;
    for (let n = 0; n < pieces.length; n++) {
      const piece = pieces[n];
      for (let i = 0; i < piece.length; i++) into[offset++] = charCodeAt(piece, i);
    }
    return offset;
  };
  const bytesFromSnapshot = (snapshot) => {
    const bytes = new Uint8Array(snapshot.length);
    putSnapshot(bytes, 0, snapshot);
    return bytes;
  };

  // Fixed sources own the entire buffer. An unshared delivery can move it to
  // the consumer. Clone siblings share it only while it remains private.
  const bufferFromFixed = (chunk) => chunk.shared
    ? kit.typedArrayBuffer(new Uint8Array(new Uint8Array(chunk.buffer)))
    : chunk.buffer;

  const fixedBody = (kind, value, signal) => ({
    __proto__: null, kind, value, signal, stream: null, source: null,
    used: false, failure: undefined, network: null,
  });
  const streamBody = (stream) => {
    const body = fixedBody("stream", null);
    body.stream = stream;
    return body;
  };
  const bodyUsed = (body) =>
    body !== null && (body.stream === null ? body.used : streams().disturbed(body.stream));
  const checkBody = (body) => {
    if (body === null) return;
    if (body.stream !== null) streams().check(body.stream);
    else if (body.used) throw usedUp();
  };

  const fixedBuffer = (body) => body.kind === "buffer" || body.kind === "fetched"
    ? body.value : bytesOf(body.value, body.kind === "base64");
  const releaseFixed = (body) => {
    body.value = null;
    body.source = null;
  };
  const fillSource = (body) => {
    const source = body.source;
    const reason = body.failure;
    if (reason !== undefined || body.kind === "lost") {
      source.error(reason === undefined ? lostBytes() : reason);
      releaseFixed(body);
      body.failure = undefined;
      return;
    }
    if (body.kind === "string") {
      const text = body.value;
      releaseFixed(body);
      source.enqueueText(text);
    } else {
      const chunk = { __proto__: null, buffer: fixedBuffer(body), shared: false, fetched: body.kind === "fetched" };
      releaseFixed(body);
      source.enqueueFixed(chunk);
    }
    source.close();
  };

  const bodyStream = (body) => {
    if (body === null) return null;
    if (body.stream !== null) return body.stream;
    const api = streams();
    const signal = body.failure === undefined ? body.signal : undefined;
    const source = api.makeSource(
      () => {
        if (body.network === null && body.source !== null) {
          try {
            fillSource(body);
          } catch (error) {
            releaseFixed(body);
            source.error(error);
          }
        }
      },
      () => {
        try { cancelBodyFetch(body); }
        finally { releaseFixed(body); }
      },
      () => releaseFixed(body),
    );
    body.signal = undefined;
    body.stream = source.object;
    body.source = source;
    source.watch(signal);
    if (body.used) {
      releaseFixed(body);
      api.disturb(body.stream);
      source.close();
    } else if (body.failure !== undefined && body.source !== null) {
      fillSource(body);
    }
    return body.stream;
  };

  // Known Request bodies and unexposed Response bodies never run source callbacks.
  const consumeFixed = (body, text) => {
    const kind = body.kind;
    if (kind === "lost" && !text) throw lostBytes();
    const value = body.value;
    const reason = body.failure === undefined ? abortReason(body.signal) : body.failure;
    body.used = true;
    body.failure = undefined;
    body.signal = undefined;
    const source = body.source;
    releaseFixed(body);
    if (source !== null) {
      streams().disturb(source.object);
      if (kind === "lost") source.error(lostBytes());
      else source.close();
    }
    if (reason !== undefined) throw reason;
    if (!text) return kind === "buffer" || kind === "fetched" ? value : bytesOf(value, kind === "base64");
    if (kind === "base64") return decoded(textOf(value));
    if (kind === "fetched") return textFrom(value);
    return kind === "buffer" ? decodeBuffer(value) : decoded(value);
  };

  const consumeStream = (body, text) => {
    const promise = new Promise((resolve, reject) => {
      const api = streams();
      const reader = api.acquire(bodyStream(body));
      const pieces = list();
      let length = 0;
      let decoder = null;
      let fixed = null;
      let string = null;
      let pending = false;
      let wake = null;
      let finished = false;
      const finish = () => {
        finished = true;
        wake = null;
        api.release(reader);
      };
      const cancelRead = (reason) => {
        if (finished) return;
        finished = true;
        wake = null;
        try {
          api.cancel(reader, reason);
        } catch {
          // Preserve the error that caused the cancellation.
        } finally {
          try { api.release(reader); }
          finally { reject(reason); }
        }
      };
      const badChunk = (reason) => {
        const resume = wake;
        if (resume === null) {
          cancelRead(reason);
          return;
        }
        wake = null;
        resume({ __proto__: null, reason });
      };
      const recordPiece = (piece) => {
        if (piece === null) throw invalidChunk();
        if (piece.length !== 0) {
          length += piece.length;
          if (!isSafeInteger(length)) throw new TypeError("the body is too large");
          pieces[pieces.length] = piece;
        }
      };
      const received = () => {
        pending = false;
        const resume = wake;
        if (resume !== null) {
          decoder?.releaseScratch();
          wake = null;
          resume(undefined);
        }
      };
      const request = {
        __proto__: null,
        chunk(value) {
          try {
            if (text) {
              if (kit.typedArrayName(value) !== "Uint8Array") throw invalidChunk();
              decoder ??= newTextDecoder();
              decoder.bytes(value);
            } else {
              recordPiece(snapshotBytes(value));
            }
            received();
          } catch (reason) {
            badChunk(reason);
          }
        },
        snapshot(snapshot) {
          try {
            if (!text) {
              recordPiece(snapshot);
            } else if (snapshot.pieces !== null) {
              decoder ??= newTextDecoder();
              for (let i = 0; i < snapshot.pieces.length; i++) decoder.piece(snapshot.pieces[i]);
            }
            received();
          } catch (reason) {
            badChunk(reason);
          }
        },
        fixed(chunk) {
          fixed = chunk;
          received();
        },
        text(value) {
          string = value;
          received();
        },
        close() {
          if (finished) return;
          try {
            finish();
            let value;
            if (string !== null) {
              value = text ? decoded(string) : bytesOf(string, false);
            } else if (fixed !== null) {
              if (!text) value = bufferFromFixed(fixed);
              else value = fixed.fetched && !fixed.shared ? textFrom(fixed.buffer) : decodeBuffer(fixed.buffer);
            } else if (text) {
              value = decoder === null ? "" : decoder.finish();
            } else {
              const bytes = new Uint8Array(length);
              let offset = 0;
              for (let i = 0; i < pieces.length; i++) offset = putSnapshot(bytes, offset, pieces[i]);
              value = kit.typedArrayBuffer(bytes);
            }
            resolve({ __proto__: null, value });
          } catch (error) {
            reject(error);
          }
        },
        error(reason) {
          if (finished) return;
          try { finish(); }
          finally { reject(reason); }
        },
      };
      const drive = () => {
        try {
          while (!finished && !pending) {
            pending = true;
            api.read(reader, request);
          }
          if (!finished) {
            decoder?.releaseScratch();
            // Register in the consuming continuation. A different call may
            // supply the chunk, but only resolves this private wakeup.
            const ready = new Promise((resume) => { wake = resume; });
            kit.markPromiseHandled(kit.react(ready, resumeRead));
          }
        } catch (reason) {
          cancelRead(reason);
        }
      };
      const resumeRead = (fault) => {
        if (fault === undefined) drive();
        else cancelRead(fault.reason);
      };
      drive();
    });
    defineProperty(promise, "constructor", { __proto__: null, value: Promise });
    return promise;
  };

  const consume = (body, text) => {
    if (body === null) return { __proto__: null, value: text ? "" : bytesOf("", false), pending: false };
    checkBody(body);
    if (body.kind === "lost" || (body.stream === null && body.network === null)) {
      return { __proto__: null, value: consumeFixed(body, text), pending: false };
    }
    return { __proto__: null, value: consumeStream(body, text), pending: true };
  };

  const incoming = { __proto__: null };
  let isRequest;
  let urlOf;
  let methodOf;
  let requestHeadersOf;
  let bytesToSend;

  class Request {
    #method;
    #url;
    #headers;
    #body;

    static {
      isRequest = (value) => typeof value === "object" && value !== null && #method in value;
      urlOf = (request) => request.#url;
      methodOf = (request) => request.#method;
      requestHeadersOf = (request) => request.#headers;
      bytesToSend = (request) => request.#take(false, false);
    }

    constructor(key, input) {
      if (key !== incoming) throw new TypeError("new Request() is not supported yet");
      const base64 = getOwnPropertyDescriptor(input, "bodyBase64");
      const lost = getOwnPropertyDescriptor(input, "lost");
      const content = base64 !== undefined ? base64.value : lost !== undefined ? lost.value : input.body;
      this.#method = input.method;
      this.#url = input.url;
      this.#headers = incomingHeaders(input.headers ?? { __proto__: null });
      this.#body = typeof content === "string" && content !== ""
        ? fixedBody(base64 !== undefined ? "base64" : lost !== undefined ? "lost" : "string", content)
        : null;
    }

    get method() { return this.#method; }
    get url() { return this.#url; }
    get headers() { return this.#headers; }
    get body() { return bodyStream(this.#body); }
    get bodyUsed() { return bodyUsed(this.#body); }

    #take(text, needed) {
      const body = this.#body;
      if (body === null) return !needed ? null : text ? "" : bytesOf("", false);
      checkBody(body);
      return consumeFixed(body, text);
    }

    async arrayBuffer() { return this.#take(false, true); }
    async bytes() { return new Uint8Array(this.#take(false, true)); }
    async text() { return this.#take(true, true); }
    async json() { return parse(this.#take(true, true)); }
  }

  const bodyText = (body, kind) => {
    if (body === undefined || body === null) return null;
    if (typeof body === "object") {
      if (isBuffer(body, sharedLength)) {
        throw new TypeError(`a SharedArrayBuffer cannot be a ${kind} body`);
      }
      if (group("streams", false)?.bodyStreams.has(body) ||
          body.getReader !== undefined || body[asyncIterator] !== undefined) {
        throw new TypeError(`streaming ${kind} bodies are not supported yet`);
      }
    }
    // Coerce synchronously. The Host bounds the string before encoding it as UTF-8.
    return `${body}`;
  };

  const extractBody = (body) => {
    if (body == null) return null;
    if (group("streams", false)?.bodyStreams.has(body)) {
      streams().check(body);
      return streamBody(body);
    }
    if (isView(body) || isBuffer(body, bufferLength)) {
      const view = byteView(body, isView(body));
      const copy = new Uint8Array(kit.typedArrayLength(view));
      setBytes(copy, view);
      return fixedBody("buffer", kit.typedArrayBuffer(copy));
    }
    if (isBuffer(body, sharedLength)) throw new TypeError("a SharedArrayBuffer cannot be a Response body");
    // Byte and text consumers normalize the stored string when they use it.
    return fixedBody("string", `${body}`);
  };

  const reasonPhrase = (value) => {
    const text = `${value}`;
    for (let i = 0; i < text.length; i++) {
      const unit = charCodeAt(text, i);
      if (unit > 0xff || unit === 0x7f || (unit < 0x20 && unit !== 9)) {
        throw new TypeError("invalid statusText");
      }
    }
    return text;
  };

  const isNullBodyStatus = (status) => status === 204 || status === 205 || status === 304;

  const noBodyFor = (status) => new TypeError(`a Response with status ${status} cannot have a body`);

  let isResponse;
  let statusOf;
  let headersOf;
  let responseBodyOf;
  let fetched;

  class Response {
    #status;
    #statusText;
    #headers;
    #body;

    static {
      isResponse = (value) => typeof value === "object" && value !== null && #status in value;
      statusOf = (response) => response.#status;
      headersOf = (response) => response.#headers;
      responseBodyOf = (response) => response.#body;
      fetched = (status, statusText, pairs, body) => {
        const response = new Response();
        response.#status = status;
        response.#statusText = statusText;
        const headers = new Headers();
        const named = namedByConnection(pairs);
        for (let i = 0; i < pairs.length; i += 2) {
          const name = pairs[i];
          if (connectionOnly[name] === undefined && !named[name]) {
            addField(headers, name, pairs[i + 1]);
          }
        }
        freezeHeaders(headers);
        response.#headers = headers;
        response.#body = body;
        return response;
      };
    }

    constructor(body, init) {
      let content = extractBody(body);
      let status = 200;
      let statusText = "";
      let headersInit;
      if (init !== undefined && init !== null) {
        if (typeof init !== "object" && typeof init !== "function") {
          throw new TypeError("the options of a Response must be an object");
        }
        const givenStatus = init.status;
        if (givenStatus !== undefined) status = trunc(+givenStatus);
        const givenText = init.statusText;
        if (givenText !== undefined) statusText = reasonPhrase(givenText);
        headersInit = init.headers;
        if (init.webSocket) throw new TypeError("WebSocket responses are not supported yet");
      }
      if (!(status >= 200 && status <= 599)) {
        throw new RangeError("a Response status must be from 200 to 599");
      }
      const headers = new Headers(headersInit);
      if (isNullBodyStatus(status)) {
        // Workers treats an empty string as no body for these statuses.
        if (content !== null && !(content.kind === "string" && content.value === "")) {
          throw noBodyFor(status);
        }
        content = null;
      }
      if (content?.kind === "string" && !hasField(headers, "content-type")) {
        addField(headers, "content-type", "text/plain;charset=UTF-8");
      }
      if (content?.stream != null) streams().check(content.stream);
      this.#status = status;
      this.#statusText = statusText;
      this.#headers = headers;
      this.#body = content;
    }

    static json(data, init) {
      const text = stringify(data);
      if (text === undefined) throw new TypeError("Response.json() got a value with no JSON form");
      const response = new Response(null, init);
      if (isNullBodyStatus(response.#status)) throw noBodyFor(response.#status);
      if (!hasField(response.#headers, "content-type")) {
        addField(response.#headers, "content-type", "application/json");
      }
      response.#body = fixedBody("string", text);
      return response;
    }

    get status() { return this.#status; }
    get statusText() { return this.#statusText; }
    get ok() { return this.#status >= 200 && this.#status <= 299; }
    get headers() { return this.#headers; }
    get body() { return bodyStream(this.#body); }
    get bodyUsed() { return bodyUsed(this.#body); }

    clone() {
      const body = this.#body;
      checkBody(body);
      const cloned = new Response();
      cloned.#status = this.#status;
      cloned.#statusText = this.#statusText;
      cloned.#headers = cloneHeaders(this.#headers);
      if (body !== null) {
        const branches = streams().tee(bodyStream(body));
        this.#body = streamBody(branches[0]);
        cloned.#body = streamBody(branches[1]);
      }
      return cloned;
    }

    async arrayBuffer() {
      const { value, pending } = consume(this.#body, false);
      return pending ? (await value).value : value;
    }
    async bytes() {
      const { value, pending } = consume(this.#body, false);
      return new Uint8Array(pending ? (await value).value : value);
    }
    async text() {
      const { value, pending } = consume(this.#body, true);
      return pending ? (await value).value : value;
    }
    async json() {
      const { value, pending } = consume(this.#body, true);
      return parse(pending ? (await value).value : value);
    }
  }

  class ExecutionContext {
    waitUntil() {
      throw new TypeError("ctx.waitUntil() is not supported yet");
    }

    passThroughOnException() {
      throw new TypeError("ctx.passThroughOnException() is not supported yet");
    }
  }

  // Timers, as workerd runs them. Each call has a record of its own, which the Host makes the
  // data V8 keeps with what is queued, so that `await`, `then`, a microtask and a timer's
  // callback go on in the call that queued them. A call's timers end with it. The module sees
  // none of the records.
  let lastTimeoutId = 0;
  let lastOrder = 0;

  class Record {
    // Timer times are BigInt nanoseconds on the Host clock, or Infinity if absent.
    next = Infinity; // when its earliest timer is due, by the Host's clock
    nextOrder = 0; // the order in which that timer was scheduled
    nextAbort = Infinity; // when its earliest AbortSignal timeout is due
    timers = null; // made by its first timer registration
    done = false; // the call has its answer
    imported = false; // set by the Host: the call's code used import()
    number; // the Host's number for the call
    fetches = null; // by their number, the requests started without their whole response
    active = 0; // those that have no response yet
    queue = null; // requests awaiting start or their own abort algorithm
    tried = 0; // all attempts charged to this call
    started = 0; // the next reservation to consider, including any holes left by removals
    cancelSeen = false; // an abort procedure reached this call
    responseBody = null; // the detachable reader and ownership of the returned body
    answerBy; // by the Host's clock: from then on it gets no answer of its module's

    constructor(number, answerBy) {
      this.number = number;
      this.answerBy = answerBy;
    }
  }

  // A binary heap of timers, the earliest first, those due together in the order they were
  // scheduled: an interval is scheduled again after each run of its callback. Each knows its
  // place, so that clearing one takes it out.
  const earlierKey = (when, order, otherWhen, otherOrder) =>
    when < otherWhen || (when === otherWhen && order < otherOrder);
  const earlier = (a, b) => earlierKey(a.when, a.order, b.when, b.order);

  // Split the Host's unsigned 32-bit heap indices into two 16-bit words so no V8
  // elements table has to cover the whole range. Grow each page only as it is used.
  const wordBits = 16;
  const wordMask = (1 << wordBits) - 1;
  const timerAt = (heap, at) => heap.pages[at >>> wordBits][at & wordMask];
  const newHeap = () => ({ __proto__: null, pages: list(), length: 0 });
  const firstTimer = (heap) => heap?.length > 0 ? timerAt(heap, 0) : undefined;

  const firstOfBoth = (timer, timeout) =>
    timeout !== undefined && (timer === undefined || earlier(timeout, timer)) ? timeout : timer;

  // The depth is bounded by the height of the heap of u32 indices. Follow the path before
  // writing so a stack overflow leaves it intact. Unwind with direct writes only: even a
  // loop back edge can check V8's stack limit.
  const rise = (heap, timer, when, order, at, page) => {
    if (at > 0) {
      const above = (at - 1) >>> 1;
      const parentPage = heap.pages[above >>> wordBits];
      const parent = parentPage[above & wordMask];
      if (earlierKey(when, order, parent.when, parent.order)) {
        rise(heap, timer, when, order, above, parentPage);
        page[at & wordMask] = parent;
        parent.at = at;
        return;
      }
    }
    page[at & wordMask] = timer;
    timer.at = at;
  };

  const sink = (heap, timer, at, length) => {
    const page = heap.pages[at >>> wordBits];
    let below = 2 * at + 1;
    if (below < length) {
      let child = timerAt(heap, below);
      if (below + 1 < length) {
        const right = timerAt(heap, below + 1);
        if (earlier(right, child)) {
          below += 1;
          child = right;
        }
      }
      if (earlier(child, timer)) {
        sink(heap, timer, below, length);
        page[at & wordMask] = child;
        child.at = at;
        return;
      }
    }
    page[at & wordMask] = timer;
    timer.at = at;
  };

  const headAfterRemoval = (heap, at, length, last) => {
    if (length === 0) return undefined;
    if (at !== 0) return timerAt(heap, 0);
    const left = length > 1 ? timerAt(heap, 1) : undefined;
    const right = length > 2 ? timerAt(heap, 2) : undefined;
    return firstOfBoth(firstOfBoth(last, left), right);
  };

  // A public id is a positive JS safe integer. Its low 32 bits use the same two
  // words as the heap. Split off the remaining bits to keep each of V8's numeric
  // property tables within range even when ids grow across calls.
  const idHigh = (id) => trunc(id / 2 ** (2 * wordBits));

  // A delay schedules a timer, and an absent delay takes it out of the heap. A supplied id
  // addresses its public registration. An absent id leaves that table alone, as when firing.
  // A new registration takes a slot. Releasing it returns one, possibly in a later edit.
  const editTimer = (record, timers, timer, id, delay, slotChange) => {
    let high, middle, low, idGroup, idPage;
    if (id !== undefined) {
      high = idHigh(id);
      middle = id >>> wordBits;
      low = id & wordMask;
      idGroup = timers.byId[high];
      idPage = idGroup?.[middle];
      if (slotChange > 0) {
        idGroup ??= { __proto__: null, size: 0 };
        idPage ??= { __proto__: null, size: 0 };
      } else {
        const registered = idPage?.[low];
        if (registered === undefined || (timer !== undefined && timer !== registered)) return;
        timer = registered;
      }
    }

    const scheduling = delay !== undefined;
    const when = scheduling ? timerTime(record.number, delay) : timer.when;
    const order = scheduling ? ++lastOrder : timer.order;
    // Only a registration due before the answer deadline enters the heap.
    const add = scheduling && when !== Infinity;
    const remove = !scheduling && timer.at >= 0;
    if (add || remove) {
      const internal = timer.id === undefined;
      const heap = internal ? timers.abort ?? newHeap() : timers.heap;
      const at = add ? heap.length : timer.at;
      const length = add ? heap.length + 1 : heap.length - 1;
      const last = add ? undefined : timerAt(heap, length);
      const head = add ? firstTimer(heap) : headAfterRemoval(heap, at, length, last);
      const newHead = add && (head === undefined || earlierKey(when, order, head.when, head.order));
      const headWhen = newHead ? when : head?.when ?? Infinity;
      const headOrder = newHead ? order : head?.order ?? 0;
      const other = firstTimer(internal ? timers.heap : timers.abort);
      const otherWhen = other?.when ?? Infinity;
      const otherOrder = other?.order ?? 0;
      const useOther = internal
        ? !earlierKey(headWhen, headOrder, otherWhen, otherOrder)
        : earlierKey(otherWhen, otherOrder, headWhen, headOrder);

      if (add) {
        const pageIndex = at >>> wordBits;
        const newPage = (at & wordMask) === 0;
        const page = newPage ? list() : heap.pages[pageIndex];
        rise(heap, timer, when, order, at, page);
        if (newPage) heap.pages[pageIndex] = page;
      } else {
        const pageIndex = length >>> wordBits;
        const offset = length & wordMask;
        if (at < length) {
          if (at > 0 && earlier(last, timerAt(heap, (at - 1) >>> 1))) {
            rise(heap, last, last.when, last.order, at, heap.pages[at >>> wordBits]);
          } else {
            sink(heap, last, at, length);
          }
        }
        if (offset === 0) heap.pages.length = pageIndex;
        else heap.pages[pageIndex].length = offset;
        timer.at = -1;
      }
      // From the first write in the path above, publish the remaining state with data writes
      // only. In particular, there is no call between releasing an id and returning its slot.
      heap.length = length;
      if (internal) timers.abort = heap;
      record.next = useOther ? otherWhen : headWhen;
      record.nextOrder = useOther ? otherOrder : headOrder;
      record.nextAbort = internal ? headWhen : otherWhen;
    }

    if (scheduling) {
      timer.when = when;
      timer.order = order;
    }
    if (id !== undefined) {
      if (slotChange > 0) {
        timers.byId[high] = idGroup;
        if (idGroup[middle] === undefined) {
          idGroup[middle] = idPage;
          idGroup.size += 1;
        }
        idPage[low] = timer;
        idPage.size += 1;
      } else if (slotChange < 0) {
        delete idPage[low];
        if (--idPage.size === 0) {
          delete idGroup[middle];
          if (--idGroup.size === 0) delete timers.byId[high];
        }
      }
    }
    timers.count += slotChange;
    record.timers = timers;
  };

  const recordFor = (name) => {
    const record = current();
    if (record === undefined) {
      throw new Error(`${name}() is not allowed while the module loads`);
    }
    return record;
  };

  const tooMany = (count) => {
    const error = new Error(
      "You have exceeded the number of active timeouts you may set. " +
        `max active timeouts: ${maxTimers}, current active timeouts: ${count}`,
    );
    defineProperty(error, "name", {
      __proto__: null,
      value: "QuotaExceededError",
      writable: true,
      configurable: true,
    });
    return error;
  };

  const timersFor = (record) => {
    const timers = record.timers ?? {
      __proto__: null,
      heap: newHeap(),
      abort: null,
      byId: { __proto__: null },
      count: 0,
    };
    if (timers.count >= maxTimers) throw tooMany(timers.count);
    return timers;
  };

  // setTimeout() and setInterval(), which share their ids and their limit.
  const startTimer = (name, callback, delay, args, repeats) => {
    if (typeof callback !== "function") {
      throw new TypeError(`${name}() needs a function to call`);
    }
    let wait = delay === undefined ? 0 : +delay;
    wait = wait > 0 ? trunc(wait) : 0;
    const record = recordFor(name);
    // An answered call's timer would never run.
    if (record.done) return ++lastTimeoutId;
    const timers = timersFor(record);
    const id = ++lastTimeoutId;
    // `every` is the delay of an interval, null for a timeout.
    const every = repeats ? wait : null;
    const timer = { __proto__: null, id, every, callback, args, when: Infinity, order: 0, at: -1 };
    editTimer(record, timers, timer, id, wait, 1);
    return id;
  };

  const scheduleAbortTimeout = (delay, callback) => {
    const record = recordFor("AbortSignal.timeout");
    if (record.done) return;
    const timers = timersFor(record);
    const timer = { __proto__: null, callback, when: Infinity, order: 0, at: -1 };
    editTimer(record, timers, timer, undefined, delay, 1);
  };

  // clearTimeout() and clearInterval(), which clear either kind.
  const stopTimer = (name, id) => {
    if (id === undefined || id === null) return;
    const number = +id;
    if (!isSafeInteger(number) || number <= 0) return;
    const record = recordFor(name);
    const timers = record.timers;
    if (timers === null) return;
    editTimer(record, timers, undefined, number, undefined, -1);
  };

  // Methods, so that they have their names and cannot be used with new.
  const timing = {
    setTimeout(callback, delay, ...args) {
      return startTimer("setTimeout", callback, delay, args, false);
    },

    setInterval(callback, delay, ...args) {
      return startTimer("setInterval", callback, delay, args, true);
    },

    clearTimeout(id) {
      stopTimer("clearTimeout", id);
    },

    clearInterval(id) {
      stopTimer("clearInterval", id);
    },

    // A microtask is a `then` callback, so it goes on in the call that queued it. What it throws
    // fails no call: it goes to the task's log.
    queueMicrotask(callback) {
      if (typeof callback !== "function") {
        throw new TypeError("queueMicrotask() needs a function to call");
      }
      then(settled, () => {
        try {
          apply(callback, global, []);
        } catch (error) {
          report(error);
        }
      });
    },
  };

  // Runs the record's earliest timer. Public timers count toward the limit through the end of
  // the callback or until cleared. An AbortSignal timeout frees its slot before notifying listeners.
  const fire = (record) => {
    group("events", false)?.sweepAlgorithms();
    const timers = record.timers;
    if (timers === null) return;
    const timer = firstOfBoth(firstTimer(timers.heap), firstTimer(timers.abort));
    if (timer === undefined) return;
    const id = timer.id;
    if (id === undefined) {
      editTimer(record, timers, timer, undefined, undefined, -1);
      const callback = timer.callback;
      callback();
      return;
    }
    editTimer(record, timers, timer, undefined, undefined, 0);
    try {
      apply(timer.callback, global, timer.args);
    } finally {
      // Unless the callback cleared it. As in workerd, an interval goes on after a callback
      // that threw, and counts its delay from the end of the callback.
      const once = timer.every === null;
      editTimer(record, timers, timer, id, once ? undefined : timer.every, once ? -1 : 0);
    }
  };

  const abortReason = (signal) => signal === undefined ? undefined : groups.events.reasonOf(signal);

  const detachSignal = (entry) => {
    if (entry?.signal !== undefined) groups.events.removeAlgorithm(entry.signal, entry.handle);
  };

  const close = (record) => {
    const first = record.queue?.first ?? null;
    const fetches = record.fetches;
    record.done = true;
    if (record.responseBody !== null) {
      record.responseBody.cell.state = null;
      record.responseBody = null;
    }
    record.timers = null;
    record.fetches = null;
    record.queue = null;
    record.next = Infinity;
    record.nextOrder = 0;
    record.nextAbort = Infinity;
    if (groups.events === undefined) return;
    for (let entry = first; entry !== null; entry = entry.next) {
      detachSignal(entry);
      if (entry.handle !== undefined) entry.handle.waiting = null;
    }
    if (fetches !== null) {
      const ids = ownKeys(fetches);
      for (let i = 0; i < ids.length; i++) detachSignal(fetches[ids[i]]);
    }
  };

  // fetch(), for http:// and https:// URLs with a body that is not a stream. `start` hands the
  // request to the Host, which calls head(), body() or failed() in a later turn of the call.
  // Whether env has a binding, and so get() is among the requests that maxTotal counts.
  let bound = false;
  // What frames the message, or is for the connection, is not the module's to set. Nor is
  // accept-encoding: fetch() does not decompress, so it always sends `identity`, for a peer may
  // use any encoding for a request without the header.
  const unsent = {
    __proto__: null,
    ...connectionOnly,
    "accept-encoding": true,
    "content-length": true,
    expect: true,
    host: true,
  };
  const knownMethod = /^(?:delete|get|head|options|post|put)$/i;
  const refusedMethod = /^(?:connect|trace|track)$/i;

  // Starts the requests that wait, the first made first, while fewer than maxActive are without a
  // response, as Workers do. A request is one of fetch() or a get() of a binding. One that fails
  // as it is started fails alone. Only a call that is not over is given one: close() lets go of
  // the queue with the rest.
  const advance = (record) => {
    const queue = record.queue;
    if (record.done) return;
    while (record.active < maxActive) {
      const next = queue?.cursor ?? null;
      // Consider holes only when a slot is available, as for a reservation that still has a request.
      record.started = next === null ? record.tried : next.seat;
      if (next === null) return;
      // A marked request stays linked until its own abort algorithm runs.
      if (next.signal !== undefined && abortReason(next.signal) !== undefined) {
        queue.cursor = next.next;
        record.started += 1;
        continue;
      }
      if (next.startError === undefined) {
        const guard = record.cancelSeen;
        if (guard && !callOpen(record.number)) return;
        if (record.fetches === null) record.fetches = { __proto__: null };
        let id;
        try {
          id = next.binding === undefined
            ? start(record.number, next.method, next.url, next.pairs, next.body, record.answerBy, guard)
            : read(record.number, next.binding, next.key, record.answerBy, guard);
        } catch (error) {
          next.startError = error;
        }
        if (next.startError === undefined) {
          if (id === undefined) return;
          record.fetches[id] = next;
          record.active += 1;
          if (next.handle !== undefined) next.handle.id = id;
          next.pairs = null;
          next.body = null;
          next.url = undefined;
          next.key = undefined;
        }
      }
      if (next.startError !== undefined) {
        next.reject(next.startError);
        detachSignal(next);
      }
      // Unlink inline so a deep stack cannot leave a started request in the queue.
      const { prev, next: following } = next;
      if (prev === null) queue.first = following;
      else prev.next = following;
      if (following === null) queue.last = prev;
      else following.prev = prev;
      queue.cursor = following;
      next.prev = next.next = null;
      if (next.handle !== undefined) next.handle.waiting = null;
      if (queue.first === null) record.queue = null;
      record.started += 1;
    }
  };

  const cancelFetch = (handle, reason) => {
    const { record, id } = handle;
    record.cancelSeen = true;
    if (record.done) return;
    // A deep stack can interrupt advance after this request has already returned its slot.
    if (handle.advance) {
      advance(record);
      return;
    }
    const queue = record.queue;
    let entry;
    if (id === undefined) {
      if (queue === null || handle.waiting === null) return;
      entry = kit.weakGet(handle.waiting, queue);
    } else {
      entry = record.fetches?.[id];
    }
    if (entry === undefined) return;
    if (!handle.admitted) handle.admitted = callOpen(record.number);
    if (entry.response !== null && handle.admitted) {
      // Abort delivery can resume after an interruption. Keep the entry until
      // its stream has been notified, and submit the native cancel only once.
      if (!handle.bodyCanceled) {
        cancel(record.number, id);
        handle.bodyCanceled = true;
      }
      failFetchBody(entry.response, reason);
      detachSignal(entry);
      delete record.fetches[id];
      return;
    }
    if (handle.admitted) {
      if (id !== undefined) cancel(record.number, id);
      entry.reject(reason);
    }
    detachSignal(entry);
    if (id === undefined) {
      const { prev, next } = entry;
      if (prev === null) queue.first = next;
      else prev.next = next;
      if (next === null) queue.last = prev;
      else next.prev = prev;
      if (queue.cursor === entry) queue.cursor = next;
      entry.prev = entry.next = null;
      handle.waiting = null;
      if (queue.first === null) record.queue = null;
    } else if (handle.admitted) {
      delete record.fetches[id];
      record.active -= 1;
      handle.advance = true;
      advance(record);
    }
  };

  // Charge an attempt before validating it. A queued fetch will be checked again at start.
  const enqueue = (record, entry, signal) => {
    const seat = record.tried;
    if (seat >= maxTotal) {
      const called = bound ? "fetch() and get() were" : "fetch() was";
      throw new TypeError(`${called} called ${maxTotal} times in this call already`);
    }
    record.tried += 1;
    let linked = false;
    try {
      const reason = abortReason(signal);
      if (
        entry.binding === undefined && (reason !== undefined || record.started !== seat || record.active >= maxActive)
      ) {
        validate(entry.method, entry.url, entry.pairs, entry.body);
      }
      if (reason !== undefined) {
        entry.reject(reason);
        return;
      }
      const queue = record.queue ?? { __proto__: null, first: null, last: null, cursor: null };
      entry.seat = seat;
      entry.prev = queue.last;
      entry.next = null;
      if (signal !== undefined) {
        const events = groups.events;
        entry.signal = events.depend(signal);
        // A handle kept by abort delivery cannot hold the queue alive after the call closes.
        const waiting = new WeakMap();
        kit.weakSet(waiting, queue, entry);
        entry.handle = {
          __proto__: null, record, waiting, id: undefined, admitted: false, advance: false, bodyCanceled: false,
        };
        events.addAlgorithm(entry.signal, entry.handle);
      }
      if (entry.prev === null) queue.first = entry;
      else entry.prev.next = entry;
      queue.last = entry;
      if (queue.cursor === null) queue.cursor = entry;
      record.queue = queue;
      linked = true;
    } finally {
      if (!linked && record.started === seat) record.started += 1;
    }
    advance(record);
  };

  const request = (input, init, resolve, reject) => {
    const record = current();
    if (record === undefined) throw new Error("fetch() is not allowed while the module loads");
    // An answered call's request would never be answered.
    if (record.done) return;
    let method;
    let headersInit;
    let source;
    let signal;
    // A Request given for the options supplies its method, headers and body from private fields.
    const whole = isRequest(init);
    if (!whole && init !== undefined && init !== null) {
      if (typeof init !== "object" && typeof init !== "function") {
        throw new TypeError("the options of fetch() must be an object");
      }
      const keys = ownKeys(init);
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        if (key === "method" || key === "headers" || key === "body" || key === "signal") continue;
        if (init[key] !== undefined) {
          throw new TypeError(`fetch() does not support the option ${String(key)} yet`);
        }
      }
      const given = init.method;
      if (given !== undefined) method = `${given}`;
      headersInit = init.headers;
      source = init.body;
    }
    const givenSignal = init?.signal;
    if (givenSignal !== null && givenSignal !== undefined) {
      if (!group("events").isSignal(givenSignal)) throw new TypeError("fetch() needs an AbortSignal");
      signal = givenSignal;
    }
    // What the options do not give comes from a Request: the one given for them, or else the one
    // given for the URL.
    const requested = isRequest(input);
    const from = whole ? init : requested ? input : null;
    if (from !== null) {
      method ??= methodOf(from);
      if (headersInit === undefined) headersInit = requestHeadersOf(from);
      if (source === undefined) source = bytesToSend(from);
    }
    method ??= "GET";
    // Bytes are copied now, as Fetch copies them: the module may write into them again.
    const binary =
      typeof source === "object" &&
      source !== null &&
      (isView(source) || isBuffer(source, bufferLength));
    const body = binary ? copyOf(source) : bodyText(source, "request");
    if (exec(token, method) === null || exec(refusedMethod, method) !== null) {
      throw new TypeError(`fetch() does not take the method ${method}`);
    }
    if (exec(knownMethod, method) !== null) method = toUpperCase(method);
    if (body !== null && (method === "GET" || method === "HEAD")) {
      throw new TypeError(`a ${method} request cannot have a body`);
    }
    const headers = new Headers(headersInit);
    // As Fetch does, a type is given to a string body only.
    if (typeof body === "string" && !hasField(headers, "content-type")) {
      addField(headers, "content-type", "text/plain;charset=UTF-8");
    }
    const fields = fieldsOf(headers);
    const sent = list();
    sent[0] = ["accept-encoding", "identity"];
    for (let i = 0; i < fields.length; i++) {
      if (unsent[fields[i][0]] === undefined) sent[sent.length] = fields[i];
    }
    sort(sent, byName);
    const pairs = list();
    for (let i = 0; i < sent.length; i++) {
      pairs[pairs.length] = sent[i][0];
      pairs[pairs.length] = sent[i][1];
    }
    // The last of the module's code this runs: what is queued does not change after it.
    const url = `${requested ? urlOf(input) : input}`;
    enqueue(record, { __proto__: null, method, url, pairs, body, resolve, reject, response: null }, signal);
  };

  const fetching = {
    fetch(input, init) {
      return new Promise((resolve, reject) => {
        request(input, init, resolve, reject);
      });
    },
  };

  // A binding is a volume the Pod mounts, and get(key) reads the file at that path in it, each
  // time as it is then. A key is a relative path of at most maxKey bytes of UTF-8, none of its
  // components empty, `.` or beginning with `..`, and without NUL.
  const keyPath = /^(?!\.\.|\.(?:\/|$))[^\/\0]+(?:\/(?!\.\.|\.(?:\/|$))[^\/\0]+)*$/;

  const checkKey = (key) => {
    if (typeof key !== "string") throw new TypeError("get() takes a key that is a string");
    // Each code unit is at least a byte, and each of a surrogate pair is two.
    let bytes = key.length;
    for (let i = 0; i < key.length && bytes <= maxKey; i++) {
      const unit = charCodeAt(key, i);
      if (unit >= 0x800 && (unit < 0xd800 || unit > 0xdfff)) bytes += 2;
      else if (unit >= 0x80) bytes += 1;
    }
    if (bytes > maxKey) throw new TypeError(`get() got a key that is longer than ${maxKey} bytes`);
    if (toWellFormed(key) !== key || exec(keyPath, key) === null) {
      throw new TypeError("get() got a key that is not a relative path to a file of the binding");
    }
  };

  // The object `env` has for the binding `name`.
  const binding = (name) => {
    bound = true;
    return freeze({
      __proto__: null,
      get(key, options) {
        return new Promise((resolve, reject) => {
          if (options !== undefined) throw new TypeError("get() does not take options yet");
          checkKey(key);
          const record = current();
          if (record === undefined) throw new Error("get() is not allowed while the module loads");
          // As for fetch(): an answered call's request would never be answered.
          if (record.done) return;
          enqueue(record, { __proto__: null, binding: name, key, resolve, reject, response: null });
        });
      },
    });
  };

  const pending = (record, id) => {
    group("events", false)?.sweepAlgorithms();
    const entry = record.fetches?.[id];
    if (entry?.signal === undefined || abortReason(entry.signal) === undefined) return entry;
  };

  // What get() resolves with: the text of the file, decoded as Response.text() decodes, or null
  // when there is no such file.
  const file = (record, id, content) => {
    const entry = pending(record, id);
    if (entry === undefined) return;
    delete record.fetches[id];
    record.active -= 1;
    try {
      entry.resolve(content === null ? null : textFrom(content));
    } catch (error) {
      entry.reject(error);
    }
    advance(record);
  };

  const head = (record, id, status, statusText, pairs) => {
    const entry = pending(record, id);
    if (entry === undefined) return;
    // A response to HEAD, or of one of these statuses, has no body: its head ends the request.
    const bodiless = entry.method === "HEAD" || isNullBodyStatus(status);
    const payload = bodiless ? null : fixedBody("fetched", null, entry.signal);
    const response = fetched(status, statusText, pairs, payload);
    if (bodiless) {
      detachSignal(entry);
      delete record.fetches[id];
    } else {
      payload.network = { __proto__: null, owner: new WeakRef(record), id };
      entry.response = payload;
    }
    record.active -= 1;
    // Resolving with an object can run a `then` getter provided by the module.
    const resolve = entry.resolve;
    entry.resolve = entry.reject = null;
    resolve(response);
    advance(record);
  };

  const body = (record, id, bytes) => {
    const entry = pending(record, id);
    if (entry === undefined || entry.response === null) return;
    detachSignal(entry);
    delete record.fetches[id];
    const payload = entry.response;
    payload.network = null;
    payload.value = bytes;
    if (payload.source !== null) fillSource(payload);
  };

  // After the head only the network entry owns the communication. A stream
  // can outlive that entry and its call, so it keeps just a weak owner and ID.
  const cancelBodyFetch = (payload) => {
    const network = payload.network;
    if (network === null) return;
    const record = kit.deref(network.owner);
    if (record !== undefined && !record.done) {
      const entry = record.fetches?.[network.id];
      if (entry?.response === payload) {
        const handle = entry.handle;
        if (!handle?.bodyCanceled && callOpen(record.number)) {
          cancel(record.number, network.id);
          if (handle !== undefined) handle.bodyCanceled = true;
        }
        delete record.fetches[network.id];
        detachSignal(entry);
      }
    }
    payload.network = null;
  };

  const failFetchBody = (payload, error) => {
    payload.network = null;
    if (payload.stream === null) {
      payload.failure = error;
    } else if (payload.source !== null) {
      payload.source.error(error);
      releaseFixed(payload);
    }
  };

  const failed = (record, id, message) => {
    const entry = pending(record, id);
    if (entry === undefined) return;
    const error = new TypeError(message);
    if (entry.response === null) {
      entry.reject(error);
      detachSignal(entry);
      delete record.fetches[id];
      record.active -= 1;
      advance(record);
    } else {
      detachSignal(entry);
      delete record.fetches[id];
      failFetchBody(entry.response, error);
    }
  };

  const call = (number, answerBy, fetch, receiver, input, env) => {
    group("events", false)?.sweepAlgorithms();
    enter(new Record(number, answerBy));
    return apply(fetch, receiver, [new Request(incoming, input), env, new ExecutionContext()]);
  };

  // Its own data properties let the Host serialize the metadata without running
  // module code. Framing and body length are decided by the HTTP sender.
  const responseMetadata = (response) => {
    const fields = fieldsOf(headersOf(response));
    const headers = { __proto__: null };
    for (let i = 0; i < fields.length; i++) {
      const name = fields[i][0];
      const value = fields[i][1];
      // The length of the message and its framing are for what sends it to decide.
      if (name === "content-length" || name === "transfer-encoding") continue;
      const held = headers[name];
      if (held === undefined) {
        headers[name] = value;
      } else if (typeof held === "string") {
        const values = list();
        values[0] = held;
        values[1] = value;
        headers[name] = values;
      } else {
        held[held.length] = value;
      }
    }
    return { __proto__: null, status: statusOf(response), headers };
  };

  const bodyDemand = (cell) => {
    const state = cell.state;
    return state !== null && state.step === "pending" && callOpen(state.number);
  };

  const bodyOwnerOpen = (cell) => {
    const state = cell.state;
    return state !== null && callOpen(state.number);
  };

  const bodyReadReady = (cell) => {
    if (bodyDemand(cell)) bodyReady(cell.state.number);
  };

  const bodyEnd = (cell, step, reason) => {
    if (!bodyDemand(cell)) return;
    const state = cell.state;
    state.step = step;
    state.reason = reason;
    if (!state.driving) bodyReady(state.number);
  };

  const bodyChunk = (cell, chunk) => {
    if (!bodyDemand(cell)) return;
    const state = cell.state;
    const copied = appendBodyChunk(state.number, chunk);
    if (copied === undefined) return;
    bodyEnd(cell, copied === true ? "read" : "cancel", copied);
  };

  const bodySnapshot = (cell, snapshot) => {
    if (!bodyDemand(cell)) return;
    const number = cell.state.number;
    const pieces = snapshot.pieces;
    if (pieces !== null) {
      for (let i = 0; i < pieces.length; i++) {
        const copied = appendBodyChunk(number, pieces[i], true);
        if (copied === undefined) return;
        if (copied !== true) {
          bodyEnd(cell, "cancel", copied);
          return;
        }
      }
    }
    bodyEnd(cell, "read");
  };

  const bodyTextChunk = (cell, text) => {
    if (!bodyDemand(cell)) return;
    const copied = appendBodyChunk(cell.state.number, text, false);
    if (copied === undefined) return;
    bodyEnd(cell, copied === true ? "read" : "cancel", copied);
  };

  const bodyTurn = (record) => {
    const state = record.responseBody;
    if (state === null || record.done || !callOpen(state.number)) return false;
    const api = streams();
    let completed = true;
    state.driving = true;
    try {
      if (state.reader === null) {
        const content = responseBodyOf(state.response);
        checkBody(content);
        state.reader = api.acquire(bodyStream(content), state.cell);
      }
      if (state.step === "pending") api.resumeBody(state.reader, state.cell);
      while (state.step === "read" && callOpen(state.number)) {
        state.step = "pending";
        api.readBody(state.reader, state.cell);
      }
      if (state.step === "pending" || state.step === "read" || !callOpen(state.number)) {
        completed = false;
        return false;
      }
      if (state.step === "end") return responseMetadata(state.response);
      if (state.step === "cancel") {
        try { api.cancel(state.reader, state.reason); }
        catch { /* Preserve the failure that caused cancellation. */ }
      }
      throw state.reason;
    } finally {
      state.driving = false;
      if (completed) {
        state.cell.state = null;
        if (state.reader !== null) api.release(state.reader);
        close(record);
      }
    }
  };

  const output = (record, response) => {
    group("events", false)?.sweepAlgorithms();
    if (!isResponse(response)) {
      close(record);
      return null;
    }
    const content = responseBodyOf(response);
    if (content !== null && content.stream === null && content.network !== null &&
        abortReason(content.signal) === undefined) return false;
    if (content?.stream != null) {
      const cell = { __proto__: null, state: null };
      const state = {
        __proto__: null, number: record.number, cell, response, reader: null,
        step: "read", reason: undefined, driving: false,
      };
      cell.state = record.responseBody = state;
      return true;
    }
    try {
      let body = null;
      if (content !== null) {
        checkBody(content);
        if (content.kind === "string") {
          body = content.value;
          content.used = true;
          releaseFixed(content);
        } else {
          body = new Uint8Array(consumeFixed(content, false));
        }
      }
      const metadata = responseMetadata(response);
      metadata.body = body;
      return metadata;
    } finally {
      close(record);
    }
  };

  const globals = [Headers, Request, Response];
  const functionNames = ownKeys(timing);
  for (let i = 0; i < functionNames.length; i++) globals[globals.length] = timing[functionNames[i]];
  globals[globals.length] = fetching.fetch;
  for (let i = 0; i < globals.length; i++) {
    defineProperty(globalThis, globals[i].name, {
      value: globals[i],
      writable: true,
      configurable: true,
    });
  }
  defineProperty(global, "crypto", getOwnPropertyDescriptor({
    get crypto() {
      // Web IDL gives global interface attributes a default receiver.
      if (this !== global && this !== null && this !== undefined) {
        throw new TypeError("invalid crypto receiver");
      }
      return group("crypto").crypto;
    },
  }, "crypto"));
  return { __proto__: null, call, output, bodyTurn, fire, head, body, failed, file, binding, group };
});
