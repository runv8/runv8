// What a module whose default export has a fetch method sees of the Workers API: Headers,
// Request and Response, after the WHATWG Fetch standard, setTimeout, setInterval, clearTimeout,
// clearInterval, queueMicrotask and fetch. The Host runs this before the module, in the module's
// context, gives it eight functions of its own and the number of requests fetch() may make in a
// call, and keeps the functions it returns. Everything it takes from the built-ins it takes here,
// so that a module that changes them later does not change what the Host does.
(function (now, enter, current, report, bytesOf, textOf, copyOf, start, maxTotal) {
  "use strict";
  const { ArrayBuffer, Array, JSON, Math, Object, Reflect, RegExp, String, Symbol } = globalThis;
  const { Error, Number, Promise, TypeError, RangeError, SharedArrayBuffer } = globalThis;
  const { Uint8Array } = globalThis;
  const { apply, defineProperty, getOwnPropertyDescriptor, ownKeys, setPrototypeOf } = Reflect;
  const { parse, stringify } = JSON;
  const { trunc } = Math;
  const { isSafeInteger } = Number;
  const { isView } = ArrayBuffer;
  const global = globalThis;
  const { iterator, asyncIterator } = Symbol;
  const arrayPrototype = Array.prototype;
  const uncurry = Function.prototype.bind.bind(Function.prototype.call);
  const sort = uncurry(Array.prototype.sort);
  const exec = uncurry(RegExp.prototype.exec);
  const charCodeAt = uncurry(String.prototype.charCodeAt);
  const slice = uncurry(String.prototype.slice);
  const toLowerCase = uncurry(String.prototype.toLowerCase);
  const toUpperCase = uncurry(String.prototype.toUpperCase);
  const toWellFormed = uncurry(String.prototype.toWellFormed);
  const then = uncurry(Promise.prototype.then);
  // What queueMicrotask() chains to. `then` asks a promise for its constructor, so this one
  // answers for itself and never asks what a module may have changed.
  const settled = Promise.resolve();
  defineProperty(settled, "constructor", { __proto__: null, value: undefined });
  const byteLengthOf = (type) =>
    uncurry(getOwnPropertyDescriptor(type.prototype, "byteLength").get);
  const bufferLength = byteLengthOf(ArrayBuffer);
  const sharedLength = byteLengthOf(SharedArrayBuffer);

  // An array that neither reads nor writes anything through Array.prototype.
  const list = () => {
    const array = [];
    setPrototypeOf(array, null);
    return array;
  };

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

  let incomingHeaders;
  let fieldsOf;
  let hasField;
  let addField;
  let freezeHeaders;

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

  // A Request and a Response each keep their body themselves, a string or null for none: with
  // a class of their own to inherit it from, a module could reach that class and replace it.
  const usedUp = () => new TypeError("the body has already been used");

  // A body as text, as UTF-8 decoding gives it: no lone surrogate and no byte order mark.
  const decoded = (body) => {
    if (body === null) return "";
    const text = toWellFormed(body);
    return charCodeAt(text, 0) === 0xfeff ? slice(text, 1) : text;
  };

  // What text() and arrayBuffer() give of the body of a Response: a string, the ArrayBuffer of a
  // fetched response, or null for none. The bytes of a fetched response are handed out as they
  // came, for the body is read once.
  const textFrom = (content) =>
    decoded(content === null || typeof content === "string" ? content : textOf(content));

  const bufferFrom = (content) => {
    if (content === null) return bytesOf("", false);
    return typeof content === "string" ? bytesOf(content, false) : content;
  };

  const incoming = { __proto__: null };

  // What fetch() reads of a Request it is given. `bytesToSend` reads the body, for the one time
  // it is read, and gives its bytes, or null for none.
  let isRequest;
  let urlOf;
  let methodOf;
  let requestHeadersOf;
  let bytesToSend;

  class Request {
    #method;
    #url;
    #headers;
    // The body: null for none, its text, or for one that is not UTF-8 the Base64 of its bytes.
    #content;
    #binary;
    // Its bytes did not come: the text is all there is of a body that is not UTF-8.
    #lost;
    #used = false;

    static {
      isRequest = (value) => typeof value === "object" && value !== null && #method in value;
      urlOf = (request) => request.#url;
      methodOf = (request) => request.#method;
      requestHeadersOf = (request) => request.#headers;
      bytesToSend = (request) => (request.#content === null ? null : request.#buffer());
    }

    constructor(key, input) {
      if (key !== incoming) throw new TypeError("new Request() is not supported yet");
      // Only own properties: a module can give every object one of these names.
      const base64 = getOwnPropertyDescriptor(input, "bodyBase64");
      const lost = getOwnPropertyDescriptor(input, "lost");
      this.#binary = base64 !== undefined;
      this.#lost = lost !== undefined;
      const content = this.#binary ? base64.value : this.#lost ? lost.value : input.body;
      this.#content = typeof content === "string" && content !== "" ? content : null;
      this.#method = input.method;
      this.#url = input.url;
      this.#headers = incomingHeaders(input.headers ?? { __proto__: null });
    }

    get method() {
      return this.#method;
    }

    get url() {
      return this.#url;
    }

    get headers() {
      return this.#headers;
    }

    get body() {
      throw new TypeError("request.body is not supported yet (use arrayBuffer(), text() or json())");
    }

    get bodyUsed() {
      return this.#used;
    }

    // The body, for the one time it is read.
    #take() {
      if (this.#used) throw usedUp();
      if (this.#content !== null) this.#used = true;
      return this.#content;
    }

    #read() {
      const content = this.#take();
      return decoded(this.#binary ? textOf(content) : content);
    }

    // A new ArrayBuffer each time: what the module writes into it is its own.
    #buffer() {
      if (this.#lost && !this.#used) {
        throw new TypeError(
          "the bytes of the request body are not available: the body and the headers together " +
            "are too large (text() and json() still work)",
        );
      }
      return bytesOf(this.#take() ?? "", this.#binary);
    }

    async arrayBuffer() {
      return this.#buffer();
    }

    async bytes() {
      return new Uint8Array(this.#buffer());
    }

    async text() {
      return this.#read();
    }

    async json() {
      return parse(this.#read());
    }
  }

  const isBuffer = (value, length) => {
    try {
      length(value);
      return true;
    } catch {
      return false;
    }
  };

  const bodyText = (body, kind) => {
    if (body === undefined || body === null) return null;
    if (typeof body === "object") {
      if (isBuffer(body, sharedLength)) {
        throw new TypeError(`a SharedArrayBuffer cannot be a ${kind} body`);
      }
      if (isView(body) || isBuffer(body, bufferLength)) {
        throw new TypeError(`binary ${kind} bodies are not supported yet`);
      }
      if (body.getReader !== undefined || body[asyncIterator] !== undefined) {
        throw new TypeError(`streaming ${kind} bodies are not supported yet`);
      }
    }
    return `${body}`;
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
  let contentOf;
  let takeBody;
  let fetched;
  let arrived;
  let broke;
  let isArriving;

  class Response {
    #status;
    #statusText;
    #headers;
    // The body: null for none, the text of one the module made, or the bytes of a fetched one.
    #content;
    #used = false;
    // For a response of fetch() whose body is on its way: the promise of it.
    #arriving = null;

    static {
      isResponse = (value) => typeof value === "object" && value !== null && #status in value;
      statusOf = (response) => response.#status;
      headersOf = (response) => response.#headers;
      contentOf = (response) => response.#content;
      // Takes the body, for the one time it is read or sent: the Promise to wait for before
      // reading it, or null when it is there. The Promise is settled with nothing, for an object
      // a Promise is settled with is asked for its `then`, which the module can give it.
      takeBody = (response) => {
        if (response.#used) throw usedUp();
        const arriving = response.#arriving;
        if (arriving !== null) {
          if (arriving.error !== null) throw arriving.error;
          response.#used = true;
          return arriving.promise;
        }
        if (response.#content !== null) response.#used = true;
        return null;
      };
      // What fetch() resolves with, from the head of a response.
      fetched = (status, statusText, pairs, bodiless) => {
        const response = new Response();
        response.#status = status;
        response.#statusText = statusText;
        const headers = new Headers();
        for (let i = 0; i < pairs.length; i += 2) {
          if (connectionOnly[pairs[i]] === undefined) addField(headers, pairs[i], pairs[i + 1]);
        }
        freezeHeaders(headers);
        response.#headers = headers;
        // Without a body there is nothing to wait for, and reading it uses nothing up.
        if (bodiless) return response;
        const arriving = { __proto__: null, promise: null, resolve: null, reject: null, error: null };
        arriving.promise = new Promise((resolve, reject) => {
          arriving.resolve = resolve;
          arriving.reject = reject;
        });
        // The reads `await` this, which asks it for its constructor: it answers for itself, so
        // that nothing a module changes makes a read go on before the body has come.
        defineProperty(arriving.promise, "constructor", { __proto__: null, value: Promise });
        response.#arriving = arriving;
        return response;
      };
      arrived = (response, content) => {
        const arriving = response.#arriving;
        response.#arriving = null;
        response.#content = content;
        arriving.resolve();
      };
      broke = (response, error) => {
        response.#arriving.error = error;
        response.#arriving.reject(error);
      };
      isArriving = (response) => response.#arriving !== null && response.#arriving.error === null;
    }

    constructor(body, init) {
      let text = bodyText(body, "Response");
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
        // An empty string is taken for no body, as Workers do.
        if (text !== null && text !== "") throw noBodyFor(status);
        text = null;
      }
      if (text !== null && !hasField(headers, "content-type")) {
        addField(headers, "content-type", "text/plain;charset=UTF-8");
      }
      this.#status = status;
      this.#statusText = statusText;
      this.#headers = headers;
      this.#content = text;
    }

    static json(data, init) {
      const text = stringify(data);
      if (text === undefined) throw new TypeError("Response.json() got a value with no JSON form");
      // Made without a body first, so that the options are read and checked as for any
      // Response.
      const response = new Response(null, init);
      if (isNullBodyStatus(response.#status)) throw noBodyFor(response.#status);
      if (!hasField(response.#headers, "content-type")) {
        addField(response.#headers, "content-type", "application/json");
      }
      response.#content = text;
      return response;
    }

    get status() {
      return this.#status;
    }

    get statusText() {
      return this.#statusText;
    }

    get ok() {
      return this.#status >= 200 && this.#status <= 299;
    }

    get headers() {
      return this.#headers;
    }

    get body() {
      throw new TypeError("response.body is not supported yet (use arrayBuffer(), text() or json())");
    }

    get bodyUsed() {
      return this.#used;
    }

    async arrayBuffer() {
      const coming = takeBody(this);
      if (coming !== null) await coming;
      return bufferFrom(this.#content);
    }

    async bytes() {
      const coming = takeBody(this);
      if (coming !== null) await coming;
      return new Uint8Array(bufferFrom(this.#content));
    }

    async text() {
      const coming = takeBody(this);
      if (coming !== null) await coming;
      return textFrom(this.#content);
    }

    async json() {
      const coming = takeBody(this);
      if (coming !== null) await coming;
      return parse(textFrom(this.#content));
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
  // Both limits are workerd's.
  const maxTimeouts = 10000;
  const maxDelay = 3153600000000; // 100 years in milliseconds
  let lastTimeoutId = 0;
  let lastOrder = 0;

  class Record {
    next = Infinity; // when its earliest timer is due, by the Host's clock
    timers = null; // made by its first setTimeout or setInterval
    done = false; // the call has its answer
    imported = false; // set by the Host: the call's code used import()
    number; // the Host's number for the call
    fetches = null; // by their number, the requests started without their whole response
    active = 0; // those that have no response yet
    queue = null; // made by its first fetch(): the requests in the order they were made
    started = 0; // of those in the queue, the ones started, which it lets go of
    answerBy; // by the Host's clock: from then on it gets no answer of its module's

    constructor(number, answerBy) {
      this.number = number;
      this.answerBy = answerBy;
    }
  }

  // A binary heap of timers, the earliest first, those due together in the order they were
  // scheduled: an interval is scheduled again after each run of its callback. Each knows its
  // place, so that clearing one takes it out.
  const earlier = (a, b) => a.when < b.when || (a.when === b.when && a.order < b.order);

  const put = (heap, timer, at) => {
    heap[at] = timer;
    timer.at = at;
  };

  const rise = (heap, timer, at) => {
    while (at > 0) {
      const above = (at - 1) >> 1;
      if (!earlier(timer, heap[above])) break;
      put(heap, heap[above], at);
      at = above;
    }
    put(heap, timer, at);
  };

  const sink = (heap, timer, at) => {
    for (;;) {
      let below = 2 * at + 1;
      if (below >= heap.length) break;
      if (below + 1 < heap.length && earlier(heap[below + 1], heap[below])) below += 1;
      if (!earlier(heap[below], timer)) break;
      put(heap, heap[below], at);
      at = below;
    }
    put(heap, timer, at);
  };

  const takeOut = (record, at) => {
    const heap = record.timers.heap;
    const last = heap[heap.length - 1];
    heap.length -= 1;
    if (at < heap.length) {
      if (at > 0 && earlier(last, heap[(at - 1) >> 1])) rise(heap, last, at);
      else sink(heap, last, at);
    }
    record.next = heap.length === 0 ? Infinity : heap[0].when;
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
        `max active timeouts: ${maxTimeouts}, current active timeouts: ${count}`,
    );
    defineProperty(error, "name", {
      __proto__: null,
      value: "QuotaExceededError",
      writable: true,
      configurable: true,
    });
    return error;
  };

  // Puts a timer in the heap, `delay` from now.
  const schedule = (record, timer, delay) => {
    const heap = record.timers.heap;
    timer.when = now() + delay;
    timer.order = ++lastOrder;
    rise(heap, timer, heap.length);
    record.next = heap[0].when;
  };

  // setTimeout() and setInterval(), which share their ids and their limit.
  const startTimer = (name, callback, delay, args, repeats) => {
    if (typeof callback !== "function") {
      throw new TypeError(`${name}() needs a function to call`);
    }
    let wait = delay === undefined ? 0 : +delay;
    wait = !(wait > 0) ? 0 : wait >= maxDelay ? maxDelay : trunc(wait);
    const record = recordFor(name);
    // An answered call's timer would never run.
    if (record.done) return ++lastTimeoutId;
    let timers = record.timers;
    if (timers === null) {
      timers = { __proto__: null, heap: list(), byId: { __proto__: null }, count: 0 };
      record.timers = timers;
    }
    if (timers.count >= maxTimeouts) throw tooMany(timers.count);
    const id = ++lastTimeoutId;
    // `every` is the delay of an interval, null for a timeout.
    const every = repeats ? wait : null;
    const timer = { __proto__: null, id, every, callback, args, when: 0, order: 0, at: 0 };
    timers.byId[id] = timer;
    timers.count += 1;
    schedule(record, timer, wait);
    return id;
  };

  // clearTimeout() and clearInterval(), which clear either kind.
  const stopTimer = (name, id) => {
    if (id === undefined || id === null) return;
    const number = +id;
    if (!isSafeInteger(number) || number <= 0) return;
    const record = recordFor(name);
    const timers = record.timers;
    if (timers === null) return;
    const timer = timers.byId[number];
    if (timer === undefined) return;
    delete timers.byId[number];
    timers.count -= 1;
    // One whose callback is running has left the heap already.
    if (timer.at >= 0) takeOut(record, timer.at);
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

  // Runs the record's earliest timer. It counts toward the limit until its callback returns, or,
  // for an interval, until it is cleared.
  const fire = (record) => {
    const timers = record.timers;
    if (timers === null || timers.heap.length === 0) return;
    const timer = timers.heap[0];
    takeOut(record, 0);
    timer.at = -1;
    try {
      apply(timer.callback, global, timer.args);
    } finally {
      // Unless the callback cleared it. As in workerd, an interval goes on after a callback
      // that threw, and counts its delay from the end of the callback.
      if (timers.byId[timer.id] === timer) {
        if (timer.every === null) {
          delete timers.byId[timer.id];
          timers.count -= 1;
        } else {
          schedule(record, timer, timer.every);
        }
      }
    }
  };

  const close = (record) => {
    record.done = true;
    record.timers = null;
    record.fetches = null;
    record.queue = null;
    record.next = Infinity;
  };

  // fetch(), for http:// and https:// URLs with a body that is not a stream. `start` hands the
  // request to the Host, which calls head(), body() or failed() in a later turn of the call.
  // Six as in Workers. maxTotal is the config file's, by default 50 as on Workers' Free plan.
  const maxActive = 6;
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
  // response, as Workers do. One that fails as it is started fails alone. Only a call that is not
  // over is given one: close() lets go of the queue with the rest.
  const advance = (record) => {
    while (record.active < maxActive && record.started < record.queue.length) {
      const next = record.queue[record.started];
      record.queue[record.started] = null;
      record.started += 1;
      let id;
      try {
        id = start(record.number, next.method, next.url, next.pairs, next.body, record.answerBy);
      } catch (error) {
        next.reject(error);
        continue;
      }
      record.active += 1;
      if (record.fetches === null) record.fetches = { __proto__: null };
      record.fetches[id] = {
        __proto__: null,
        method: next.method,
        resolve: next.resolve,
        reject: next.reject,
        response: null,
      };
    }
  };

  const request = (input, init, resolve, reject) => {
    const record = current();
    if (record === undefined) throw new Error("fetch() is not allowed while the module loads");
    // An answered call's request would never be answered.
    if (record.done) return;
    let method;
    let headersInit;
    let source;
    // A Request given for the options is read as a Request, not property by property.
    const whole = isRequest(init);
    if (!whole && init !== undefined && init !== null) {
      if (typeof init !== "object" && typeof init !== "function") {
        throw new TypeError("the options of fetch() must be an object");
      }
      const keys = ownKeys(init);
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        if (key === "method" || key === "headers" || key === "body") continue;
        if (init[key] !== undefined) {
          throw new TypeError(`fetch() does not support the option ${String(key)} yet`);
        }
      }
      const given = init.method;
      if (given !== undefined) method = `${given}`;
      headersInit = init.headers;
      source = init.body;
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
    if (record.queue === null) record.queue = list();
    const made = record.queue.length;
    if (made >= maxTotal) {
      throw new TypeError(`fetch() was called ${maxTotal} times in this call already`);
    }
    record.queue[made] = { __proto__: null, method, url, pairs, body, resolve, reject };
    advance(record);
  };

  const fetching = {
    fetch(input, init) {
      return new Promise((resolve, reject) => {
        request(input, init, resolve, reject);
      });
    },
  };

  const pending = (record, id) => record.fetches?.[id];

  const head = (record, id, status, statusText, pairs) => {
    const entry = pending(record, id);
    if (entry === undefined) return;
    record.active -= 1;
    // A response to HEAD, or of one of these statuses, has no body: its head ends the request.
    const bodiless = entry.method === "HEAD" || isNullBodyStatus(status);
    entry.response = fetched(status, statusText, pairs, bodiless);
    if (bodiless) delete record.fetches[id];
    entry.resolve(entry.response);
    advance(record);
  };

  const body = (record, id, bytes) => {
    const entry = pending(record, id);
    if (entry === undefined || entry.response === null) return;
    delete record.fetches[id];
    arrived(entry.response, bytes);
  };

  const failed = (record, id, message) => {
    const entry = pending(record, id);
    if (entry === undefined) return;
    delete record.fetches[id];
    const error = new TypeError(message);
    if (entry.response === null) {
      record.active -= 1;
      entry.reject(error);
      advance(record);
    } else {
      broke(entry.response, error);
    }
  };

  const call = (number, answerBy, fetch, receiver, input, env) => {
    enter(new Record(number, answerBy));
    return apply(fetch, receiver, [new Request(incoming, input), env, new ExecutionContext()]);
  };

  // What the Host sends for a Response, in the shape `handle` returns; null for anything else,
  // and false for a fetched response whose body has not come: the Host asks again in a later
  // turn. None of its objects inherits anything, so writing it as JSON runs none of the module's
  // code.
  const output = (record, response) => {
    if (isResponse(response) && isArriving(response)) return false;
    close(record);
    if (!isResponse(response)) return null;
    // Nothing to wait for: the body of a fetched response has come.
    takeBody(response);
    let body = contentOf(response);
    if (body !== null && typeof body !== "string") {
      // The bytes of a fetched response. The answer is text, so they go on only as they are.
      body = textOf(body, true);
      if (body === null) {
        throw new TypeError(
          "binary Response bodies are not supported yet (the body of this response of fetch() " +
            "is not UTF-8)",
        );
      }
    }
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
    return { __proto__: null, status: statusOf(response), headers, body };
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
  return { __proto__: null, call, output, fire, head, body, failed };
});
