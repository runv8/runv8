(function (kit) {
  "use strict";
  const {
    Error, errorPrototype, Proxy, RangeError, TypeError, WeakMap, WeakRef, apply, create, defineProperty,
    deref, freeze, getOwnPropertyDescriptor, isFinite, isSafeInteger, iterator, list, ownKeys, setPrototypeOf,
    toStringTag, trunc, weakGet, weakSet, reserve, reportListener, scheduleAbortTimeout, cancelFetch,
    rememberDOMException, interfacePrototype, isObject,
  } = kit;

  const slots = new WeakMap();
  const fieldsOf = (receiver) => {
    const fields = weakGet(slots, receiver);
    if (fields === undefined) throw new TypeError("invalid DOMException receiver");
    return fields;
  };

  const target = function DOMException() {};
  const prototype = target.prototype;
  setPrototypeOf(prototype, errorPrototype);
  defineProperty(target, "prototype", { __proto__: null, writable: false });

  const exception = (text, kind, base = prototype, fields = { __proto__: null }) => {
    // V8 formats the stack with the original Error message. The Web IDL getter exposes it
    // from the slot, so remove the own message that would shadow the getter.
    const error = new Error(text);
    delete error.message;
    setPrototypeOf(error, base);
    fields.name = kind;
    fields.message = text;
    weakSet(slots, error, fields);
    rememberDOMException(error, fields);
    return error;
  };

  // An ordinary constructor would read newTarget.prototype before entering its body.
  // Web IDL converts both arguments first.
  const DOMException = new Proxy(target, {
    __proto__: null,
    apply() {
      throw new TypeError("DOMException must be constructed with new");
    },
    construct(_target, args, newTarget) {
      const message = args.length > 0 ? args[0] : undefined;
      const text = message === undefined ? "" : `${message}`;
      const name = args.length > 1 ? args[1] : undefined;
      const kind = name === undefined ? "Error" : `${name}`;
      return exception(text, kind, interfacePrototype(newTarget, prototype));
    },
  });
  defineProperty(prototype, "constructor", { __proto__: null, value: DOMException });
  defineProperty(prototype, toStringTag, {
    __proto__: null, value: "DOMException", configurable: true,
  });

  // The constants are ordered by their Web IDL values, starting at one. The obsolete constants
  // without an error name appear in the interface but never supply a value of code.
  // https://webidl.spec.whatwg.org/#idl-DOMException and #dfn-error-names-table
  const definitions = [
    ["INDEX_SIZE_ERR", "IndexSizeError"],
    ["DOMSTRING_SIZE_ERR", null],
    ["HIERARCHY_REQUEST_ERR", "HierarchyRequestError"],
    ["WRONG_DOCUMENT_ERR", "WrongDocumentError"],
    ["INVALID_CHARACTER_ERR", "InvalidCharacterError"],
    ["NO_DATA_ALLOWED_ERR", null],
    ["NO_MODIFICATION_ALLOWED_ERR", "NoModificationAllowedError"],
    ["NOT_FOUND_ERR", "NotFoundError"],
    ["NOT_SUPPORTED_ERR", "NotSupportedError"],
    ["INUSE_ATTRIBUTE_ERR", "InUseAttributeError"],
    ["INVALID_STATE_ERR", "InvalidStateError"],
    ["SYNTAX_ERR", "SyntaxError"],
    ["INVALID_MODIFICATION_ERR", "InvalidModificationError"],
    ["NAMESPACE_ERR", "NamespaceError"],
    ["INVALID_ACCESS_ERR", "InvalidAccessError"],
    ["VALIDATION_ERR", null],
    ["TYPE_MISMATCH_ERR", "TypeMismatchError"],
    ["SECURITY_ERR", "SecurityError"],
    ["NETWORK_ERR", "NetworkError"],
    ["ABORT_ERR", "AbortError"],
    ["URL_MISMATCH_ERR", "URLMismatchError"],
    ["QUOTA_EXCEEDED_ERR", "QuotaExceededError"],
    ["TIMEOUT_ERR", "TimeoutError"],
    ["INVALID_NODE_TYPE_ERR", "InvalidNodeTypeError"],
    ["DATA_CLONE_ERR", "DataCloneError"],
  ];
  const codes = { __proto__: null };
  for (let i = 0; i < definitions.length; i++) {
    const pair = definitions[i];
    const value = i + 1;
    const descriptor = { __proto__: null, value, enumerable: true };
    defineProperty(DOMException, pair[0], descriptor);
    defineProperty(prototype, pair[0], descriptor);
    if (pair[1] !== null) codes[pair[1]] = value;
  }

  const attributes = {
    __proto__: null,
    get name() { return fieldsOf(this).name; },
    get message() { return fieldsOf(this).message; },
    get code() { return codes[fieldsOf(this).name] ?? 0; },
  };
  const keys = ownKeys(attributes);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const { get } = getOwnPropertyDescriptor(attributes, key);
    defineProperty(prototype, key, { __proto__: null, get, enumerable: true, configurable: true });
  }

  const quotaFieldsOf = (receiver) => {
    const fields = weakGet(slots, receiver);
    if (fields?.quota === undefined) throw new TypeError("invalid QuotaExceededError receiver");
    return fields;
  };
  const quotaOption = (value) => {
    if (value === undefined) return null;
    const number = +value;
    if (!isFinite(number)) throw new TypeError("quota options must be finite numbers");
    return number;
  };
  const quotaConstructor = class QuotaExceededError extends DOMException {
    get quota() { return quotaFieldsOf(this).quota; }
    get requested() { return quotaFieldsOf(this).requested; }
  };
  const quotaPrototype = quotaConstructor.prototype;
  const QuotaExceededError = new Proxy(quotaConstructor, {
    __proto__: null,
    construct(_target, args, newTarget) {
      const message = args.length > 0 ? args[0] : undefined;
      const text = message === undefined ? "" : `${message}`;
      const options = args.length > 1 ? args[1] : undefined;
      if (options != null && !isObject(options)) throw new TypeError("invalid quota options");
      const quota = quotaOption(options?.quota);
      const requested = quotaOption(options?.requested);
      const base = interfacePrototype(newTarget, quotaPrototype);
      if (quota !== null && quota < 0) throw new RangeError("quota must be nonnegative");
      if (requested !== null && (requested < 0 || (quota !== null && requested < quota))) {
        throw new RangeError("requested must be nonnegative and at least quota");
      }
      return exception(text, "QuotaExceededError", base, { __proto__: null, quota, requested });
    },
  });
  defineProperty(quotaPrototype, "constructor", { __proto__: null, value: QuotaExceededError });

  const events = new WeakMap();
  const targets = new WeakMap();
  const signals = new WeakMap();
  const controllers = new WeakMap();
  const fetchAlgorithms = new WeakMap();
  const owners = new WeakMap();
  let firstOwner = null;

  const slot = (table, receiver, name) => {
    const value = weakGet(table, receiver);
    if (value === undefined) throw new TypeError(`invalid ${name} receiver`);
    return value;
  };
  const eventOf = (value) => slot(events, value, "Event");
  const targetOf = (value) => slot(targets, value, "EventTarget");
  const signalOf = (value) => slot(signals, value, "AbortSignal");
  const isSignal = (value) => weakGet(signals, value) !== undefined;
  const reasonOf = (value) => signalOf(value).cell.reason;

  // Event phases are defined by the DOM standard.
  const none = 0;
  const capturing = 1;
  const atTarget = 2;
  const bubbling = 3;

  const trustedAttribute = getOwnPropertyDescriptor({
    get isTrusted() { return eventOf(this).trusted; },
  }, "isTrusted").get;
  const initializeEvent = (event, type, bubbles, cancelable, composed, trusted) => {
    weakSet(events, event, {
      __proto__: null, type, bubbles, cancelable, composed, trusted,
      target: null, currentTarget: null, phase: none, dispatching: false,
      stopped: false, immediate: false, canceled: false, passive: false,
    });
    defineProperty(event, "isTrusted", { __proto__: null, get: trustedAttribute, enumerable: true });
  };

  const eventConstructor = class Event {
    get type() { return eventOf(this).type; }
    get target() { return eventOf(this).target; }
    get currentTarget() { return eventOf(this).currentTarget; }
    get eventPhase() { return eventOf(this).phase; }
    get bubbles() { return eventOf(this).bubbles; }
    get cancelable() { return eventOf(this).cancelable; }
    get composed() { return eventOf(this).composed; }
    get defaultPrevented() { return eventOf(this).canceled; }
    get timeStamp() {
      eventOf(this);
      return 0;
    }
    composedPath() {
      const target = eventOf(this).currentTarget;
      return target === null ? [] : [target];
    }
    stopPropagation() { eventOf(this).stopped = true; }
    stopImmediatePropagation() {
      const event = eventOf(this);
      event.stopped = true;
      event.immediate = true;
    }
    preventDefault() {
      const event = eventOf(this);
      if (event.cancelable && !event.passive) event.canceled = true;
    }
  };
  const eventPrototype = eventConstructor.prototype;
  // Web IDL requires one argument and converts the dictionary before reading the prototype.
  defineProperty(eventConstructor, "length", { __proto__: null, value: 1 });
  const Event = new Proxy(eventConstructor, {
    __proto__: null,
    construct(_target, args, newTarget) {
      if (args.length === 0) throw new TypeError("Event requires a type");
      const text = `${args[0]}`;
      const init = args.length > 1 ? args[1] : undefined;
      if (init != null && !isObject(init)) throw new TypeError("invalid EventInit dictionary");
      const bubbles = !!init?.bubbles;
      const cancelable = !!init?.cancelable;
      const composed = !!init?.composed;
      const event = create(interfacePrototype(newTarget, eventPrototype));
      initializeEvent(event, text, bubbles, cancelable, composed, false);
      return event;
    },
  });
  defineProperty(eventPrototype, "constructor", { __proto__: null, value: Event });

  const initializeTarget = (object, signal = null) => weakSet(targets, object, {
    __proto__: null, signal, listeners: list(), limit: 0, onabort: null,
  });

  const unlinkOwner = (owner) => {
    if (owner.prev === null) firstOwner = owner.next;
    else owner.prev.next = owner.next;
    if (owner.next !== null) owner.next.prev = owner.prev;
    owner.prev = owner.next = null;
    owner.entries.length = 0;
    owner.limit = 0;
  };

  const detachAlgorithm = (node) => {
    const signal = node.signal;
    if (signal === null) return;
    const owner = node.owner;
    if (owner !== null && owner.count === 1) unlinkOwner(owner);
    signal.algorithmCount--;
    node.signal = null;
    node.handle = null;
    node.ticket = null;
    if (signal.monitor !== null && signal.listenerCount === 0 && signal.algorithmCount === 0) {
      signal.monitor.keep = null;
    }
    if (owner === null) return;
    owner.count--;
    node.entry.ref = null;
    node.entry = null;
    node.owner = null;
  };

  const sweepSignal = (signal) => {
    const kept = list();
    for (let i = 0; i < signal.algorithms.length; i++) {
      const node = signal.algorithms[i];
      if (node.signal === null) continue;
      if (node.ticket !== null ? deref(node.ticket.target) === undefined : node.handle.record.done) {
        detachAlgorithm(node);
      } else {
        kept[kept.length] = node;
      }
    }
    // Abort delivery may already be iterating this list.
    if (signal.cell.reason !== undefined) return;
    signal.algorithms = kept;
    signal.algorithmLimit = kept.length + kept.length;
  };

  const prepareAlgorithm = (signal, handle, ticket) => {
    if (signal.algorithms.length >= signal.algorithmLimit) sweepSignal(signal);
    return { __proto__: null, signal, handle, ticket, owner: null, entry: null };
  };

  const sweepOwner = (owner, closed) => {
    const kept = list();
    const entries = owner.entries;
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      if (entry.ref === null) continue;
      const node = deref(entry.ref);
      if (node === undefined) {
        if (owner.count === 1) unlinkOwner(owner);
        owner.count--;
        entry.ref = null;
      } else if (closed) {
        detachAlgorithm(node);
      } else {
        kept[kept.length] = entry;
      }
    }
    owner.entries = kept;
    owner.limit = kept.length + kept.length;
  };

  const sweepAlgorithms = () => {
    // Rust closes records without running JS. Only closed owners need a walk through their
    // registrations. The ledger holds weak references to both the record and its algorithms.
    let owner = firstOwner;
    while (owner !== null) {
      const next = owner.next;
      const record = deref(owner.record);
      if (record === undefined || record.done) sweepOwner(owner, true);
      owner = next;
    }
  };

  const addAlgorithm = (object, handle) => {
    const signal = signalOf(object);
    const node = prepareAlgorithm(signal, handle, null);
    const record = handle.record;
    let owner = weakGet(owners, record);
    if (owner === undefined) {
      owner = {
        __proto__: null, record: new WeakRef(record), entries: list(), count: 0, limit: 0,
        prev: null, next: null,
      };
      weakSet(owners, record, owner);
    } else if (owner.entries.length >= owner.limit) {
      sweepOwner(owner, false);
    }
    const entry = { __proto__: null, ref: new WeakRef(node) };
    weakSet(fetchAlgorithms, handle, node);

    // Allocate and perform all calls before publishing the registration.
    node.owner = owner;
    node.entry = entry;
    owner.entries[owner.entries.length] = entry;
    if (owner.count++ === 0) {
      if (firstOwner !== null) firstOwner.prev = owner;
      owner.next = firstOwner;
      firstOwner = owner;
    }
    signal.algorithms[signal.algorithms.length] = node;
    signal.algorithmCount++;
    if (signal.monitor !== null) signal.monitor.keep = object;
  };

  const removeAlgorithm = (object, handle) => {
    const node = weakGet(fetchAlgorithms, handle);
    if (node?.signal?.object === object) detachAlgorithm(node);
  };

  // An unread body or its exposed pending closed promise keeps the dependent
  // signal alive. The signal only keeps a weak reference back.
  const watchBody = (object, target, abort) => {
    const signal = signalOf(object);
    const reason = signal.cell.reason;
    if (reason !== undefined) {
      abort(target, reason);
      return null;
    }
    let observers = signal.bodyObservers;
    if (observers === null || observers.length >= signal.bodyObserverLimit) {
      const kept = list();
      for (let i = 0; observers !== null && i < observers.length; i++) {
        const observer = observers[i];
        if (observer.target !== null && deref(observer.target) !== undefined) kept[kept.length] = observer;
      }
      signal.bodyObservers = observers = kept;
      signal.bodyObserverLimit = kept.length + kept.length;
    }
    const observer = { __proto__: null, target: new WeakRef(target), abort };
    observers[observers.length] = observer;
    return observer;
  };

  const isAbortListener = (target, listener) => target.signal !== null && listener.type === "abort";

  const removeListener = (target, listener) => {
    if (listener.callback === null) return;
    const watched = isAbortListener(target, listener);
    if (listener.ticket !== null) detachAlgorithm(listener.ticket);
    const signal = target.signal;
    if (watched) {
      signal.listenerCount--;
      if (signal.monitor !== null && signal.listenerCount === 0 && signal.algorithmCount === 0) {
        signal.monitor.keep = null;
      }
    }
    if (target.onabort === listener) target.onabort = null;
    listener.callback = null;
    listener.ticket = null;
  };

  const prepareListener = (target, type, callback, capture, once, passive) => {
    if (target.listeners.length >= target.limit) {
      const kept = list();
      for (let i = 0; i < target.listeners.length; i++) {
        const listener = target.listeners[i];
        if (listener.callback !== null) kept[kept.length] = listener;
      }
      target.listeners = kept;
      target.limit = kept.length + kept.length;
    }
    return { __proto__: null, type, callback, capture, once, passive, ticket: null, token: null };
  };

  const attachListener = (target, listener, ticket) => {
    if (isAbortListener(target, listener)) {
      const signal = target.signal;
      signal.listenerCount++;
      if (signal.monitor !== null && signal.cell.reason === undefined) signal.monitor.keep = signal.object;
    }
    if (ticket !== null) {
      const signal = ticket.signal;
      signal.algorithms[signal.algorithms.length] = ticket;
      signal.algorithmCount++;
      if (signal.monitor !== null) signal.monitor.keep = signal.object;
      listener.ticket = ticket;
      listener.token = ticket.ticket.token;
    }
    target.listeners[target.listeners.length] = listener;
  };

  const callbackOf = (value) => {
    if (value == null) return null;
    if (!isObject(value)) throw new TypeError("invalid EventListener callback");
    return value;
  };
  const captureOf = (options) => isObject(options) ? !!options.capture : !!options;

  const deliveryFor = (object, event, target) => ({
    __proto__: null, object, event, target, fields: eventOf(event),
    capture: true, listeners: null, position: 0, done: false,
  });

  const deliver = (delivery) => {
    const { object, event, target, fields } = delivery;
    fields.dispatching = true;
    fields.target = object;
    fields.currentTarget = object;
    fields.phase = atTarget;
    for (;;) {
      if (delivery.listeners === null) {
        if (fields.stopped) break;
        const snapshot = list();
        for (let i = 0; i < target.listeners.length; i++) {
          const listener = target.listeners[i];
          if (listener.callback !== null && listener.type === fields.type &&
              listener.capture === delivery.capture) snapshot[snapshot.length] = listener;
        }
        delivery.listeners = snapshot;
      }
      const snapshot = delivery.listeners;
      while (!fields.immediate && delivery.position < snapshot.length) {
        const listener = snapshot[delivery.position];
        const callback = listener.callback;
        if (callback === null) {
          delivery.position++;
          continue;
        }
        if (listener.once) removeListener(target, listener);
        delivery.position++;
        fields.passive = listener.passive;
        try {
          if (typeof callback === "function") apply(callback, object, [event]);
          else if (listener !== target.onabort) apply(callback.handleEvent, callback, [event]);
        } catch (error) {
          try { reportListener(error); } catch {}
        } finally {
          fields.passive = false;
        }
      }
      if (!delivery.capture) break;
      delivery.capture = false;
      delivery.listeners = null;
      delivery.position = 0;
    }
    delivery.done = true;
  };

  const endDelivery = (fields) => {
    fields.currentTarget = null;
    fields.phase = none;
    fields.dispatching = fields.stopped = fields.immediate = fields.passive = false;
  };

  const eventTargetConstructor = class EventTarget {
    addEventListener(type, callback, options = undefined) {
      const target = targetOf(this);
      if (arguments.length < 2) throw new TypeError("addEventListener requires two arguments");
      const text = `${type}`;
      const action = callbackOf(callback);
      const capture = captureOf(options);
      const dictionary = isObject(options);
      const once = dictionary && !!options.once;
      const passive = dictionary && !!options.passive;
      const controller = dictionary ? options.signal : undefined;
      const signal = controller === undefined ? null : signalOf(controller);
      if (action === null || (signal !== null && signal.cell.reason !== undefined)) return;
      for (let i = 0; i < target.listeners.length; i++) {
        const listener = target.listeners[i];
        if (listener !== target.onabort && listener.type === text &&
            listener.callback === action && listener.capture === capture) return;
      }
      const listener = prepareListener(target, text, action, capture, once, passive);
      const ticket = signal === null ? null : prepareAlgorithm(signal, null, {
        __proto__: null, target: new WeakRef(this), type: text, token: { __proto__: null },
      });
      attachListener(target, listener, ticket);
    }

    removeEventListener(type, callback, options = undefined) {
      const target = targetOf(this);
      if (arguments.length < 2) throw new TypeError("removeEventListener requires two arguments");
      const text = `${type}`;
      const action = callbackOf(callback);
      const capture = captureOf(options);
      if (action === null) return;
      for (let i = 0; i < target.listeners.length; i++) {
        const listener = target.listeners[i];
        if (listener !== target.onabort && listener.type === text &&
            listener.callback === action && listener.capture === capture) {
          removeListener(target, listener);
          return;
        }
      }
    }

    dispatchEvent(event) {
      const target = targetOf(this);
      const delivery = deliveryFor(this, event, target);
      const { fields } = delivery;
      if (fields.dispatching) throw exception("The event is already being dispatched", "InvalidStateError");
      fields.trusted = false;
      try {
        deliver(delivery);
      } finally {
        fields.currentTarget = null;
        fields.phase = none;
        fields.dispatching = fields.stopped = fields.immediate = fields.passive = false;
      }
      return !fields.canceled;
    }
  };
  const eventTargetPrototype = eventTargetConstructor.prototype;
  const EventTarget = new Proxy(eventTargetConstructor, {
    __proto__: null,
    construct(_target, _args, newTarget) {
      const object = create(interfacePrototype(newTarget, eventTargetPrototype));
      initializeTarget(object);
      return object;
    },
  });
  defineProperty(eventTargetPrototype, "constructor", { __proto__: null, value: EventTarget });

  const makeSignal = (reason, dependent) => {
    const object = create(signalPrototype);
    const signal = {
      __proto__: null, object, cell: { __proto__: null, reason },
      sources: dependent ? list() : null, dependents: dependent ? null : list(), dependentLimit: 0,
      // All roots share this cell. One write pins or releases the dependent on every edge.
      monitor: dependent ? { __proto__: null, keep: null } : null,
      listenerCount: 0, algorithms: list(), algorithmCount: 0, algorithmLimit: 0,
      bodyObservers: null, bodyObserverLimit: 0,
    };
    weakSet(signals, object, signal);
    initializeTarget(object, signal);
    return object;
  };

  const prepareDependents = (root) => {
    if (root.dependents.length < root.dependentLimit) return;
    const kept = list();
    for (let i = 0; i < root.dependents.length; i++) {
      const edge = root.dependents[i];
      const object = deref(edge.child);
      if (object === undefined) continue;
      const signal = signalOf(object);
      if (signal.cell.reason !== undefined) continue;
      if (signal.algorithmCount !== 0) sweepSignal(signal);
      kept[kept.length] = edge;
    }
    root.dependents = kept;
    root.dependentLimit = kept.length + kept.length;
  };

  const dependentOf = (input) => {
    for (let i = 0; i < input.length; i++) {
      const reason = input[i].cell.reason;
      if (reason !== undefined) return makeSignal(reason, true);
    }
    const object = makeSignal(undefined, true);
    const signal = signalOf(object);
    const child = new WeakRef(object);
    const roots = list();
    const seen = new WeakMap();
    const collect = (root) => {
      if (weakGet(seen, root) !== undefined) return;
      weakSet(seen, root, true);
      const fields = signalOf(root);
      prepareDependents(fields);
      roots[roots.length] = fields;
      signal.sources[signal.sources.length] = {
        __proto__: null, root: new WeakRef(root), child, monitor: signal.monitor,
      };
    };
    for (let i = 0; i < input.length; i++) {
      const source = input[i];
      if (source.sources === null) {
        collect(source.object);
        continue;
      }
      for (let j = 0; j < source.sources.length; j++) {
        const root = deref(source.sources[j].root);
        if (root !== undefined) collect(root);
      }
    }
    for (let i = 0; i < roots.length; i++) {
      const edges = roots[i].dependents;
      edges[edges.length] = signal.sources[i];
    }
    return object;
  };

  const depend = (object) => dependentOf([signalOf(object)]);

  const abortEvent = (object) => {
    const event = create(eventPrototype);
    initializeEvent(event, "abort", false, false, false, true);
    return deliveryFor(object, event, targetOf(object));
  };

  const abortEntry = (signal) => ({
    __proto__: null, signal, delivery: abortEvent(signal.object), position: 0, step: null, bodyPosition: 0,
  });

  const removeTicket = (ticket) => {
    const object = deref(ticket.target);
    if (object === undefined) return;
    const target = targetOf(object);
    for (let i = 0; i < target.listeners.length; i++) {
      const listener = target.listeners[i];
      if (listener.type === ticket.type && listener.token === ticket.token) {
        removeListener(target, listener);
        return;
      }
    }
  };

  const finishAbort = (progress) => {
    while (progress.position < progress.entries.length) {
      const entry = progress.entries[progress.position];
      const { signal, delivery } = entry;
      if (signal.sources === null) {
        signal.dependents.length = 0;
      } else {
        signal.monitor.keep = null;
        signal.sources.length = 0;
      }
      while (entry.position < signal.algorithms.length) {
        const node = signal.algorithms[entry.position];
        if (entry.step === null) {
          if (node.signal === null) {
            entry.position++;
            continue;
          }
          entry.step = { __proto__: null, ticket: node.ticket, handle: node.handle, done: false };
        }
        const step = entry.step;
        if (!step.done) {
          if (step.ticket !== null) removeTicket(step.ticket);
          else cancelFetch(step.handle, progress.cell.reason);
          step.done = true;
        }
        detachAlgorithm(node);
        entry.step = null;
        entry.position++;
      }
      const bodies = signal.bodyObservers;
      while (bodies !== null && entry.bodyPosition < bodies.length) {
        const body = bodies[entry.bodyPosition];
        const target = body.target === null ? undefined : deref(body.target);
        if (target !== undefined) body.abort(target, progress.cell.reason);
        entry.bodyPosition++;
      }
      signal.bodyObservers = null;
      if (!delivery.done) deliver(delivery);
      endDelivery(delivery.fields);
      signal.algorithms.length = 0;
      progress.position++;
    }
  };

  const abortSignal = (signal, reason) => {
    if (signal.cell.reason !== undefined) return;
    const cell = { __proto__: null, reason: undefined };
    const entries = list();
    entries[0] = abortEntry(signal);
    for (let i = 0; i < signal.dependents.length; i++) {
      const object = deref(signal.dependents[i].child);
      if (object === undefined) continue;
      const dependent = signalOf(object);
      if (dependent.cell.reason === undefined) entries[entries.length] = abortEntry(dependent);
    }
    // Each slot receives an uncommitted cell. A single data write publishes every reason.
    for (let i = 0; i < entries.length; i++) entries[i].signal.cell = cell;
    let pending = { __proto__: null, cell, entries, position: 0 };
    // An internal call can hit the native stack limit after publication. Retry from the
    // held position at the checkpoint, where the user's original stack has unwound.
    reserve(() => {
      if (pending === null || pending.cell.reason === undefined) return;
      finishAbort(pending);
      pending = null;
    });
    cell.reason = reason;
    finishAbort(pending);
    pending = null;
  };

  const abortReason = (reason) => reason === undefined
    ? exception("The operation was aborted", "AbortError") : reason;

  class AbortSignal extends EventTarget {
    constructor() { throw new TypeError("Illegal constructor"); }

    static abort(reason = undefined) { return makeSignal(abortReason(reason), false); }

    static any(input) {
      if (!isObject(input)) throw new TypeError("AbortSignal.any requires an iterable");
      const cursor = apply(input[iterator], input, []);
      if (!isObject(cursor)) throw new TypeError("iterator must be an object");
      const next = cursor.next;
      const members = list();
      for (;;) {
        const result = apply(next, cursor, []);
        if (!isObject(result)) throw new TypeError("iterator result must be an object");
        if (result.done) break;
        const value = result.value;
        try {
          members[members.length] = signalOf(value);
        } catch (error) {
          // IteratorClose preserves the original conversion error, even if closing fails.
          try {
            const close = cursor.return;
            if (close != null) apply(close, cursor, []);
          } catch {}
          throw error;
        }
      }
      return dependentOf(members);
    }

    static timeout(milliseconds) {
      if (arguments.length === 0) throw new TypeError("AbortSignal.timeout requires a delay");
      const delay = trunc(+milliseconds);
      // Web IDL [EnforceRange] unsigned long long uses the safe-integer range.
      if (!isSafeInteger(delay) || delay < 0) throw new TypeError("AbortSignal timeout out of range");
      const object = makeSignal(undefined, false);
      const signal = signalOf(object);
      scheduleAbortTimeout(delay, () => {
        abortSignal(signal, exception("The operation timed out", "TimeoutError"));
      });
      return object;
    }

    get aborted() { return reasonOf(this) !== undefined; }
    get reason() { return reasonOf(this); }
    throwIfAborted() {
      const reason = reasonOf(this);
      if (reason !== undefined) throw reason;
    }
    get onabort() {
      signalOf(this);
      return targetOf(this).onabort?.callback ?? null;
    }
    set onabort(callback) {
      signalOf(this);
      const target = targetOf(this);
      const previous = target.onabort;
      if (!isObject(callback)) {
        if (previous !== null) removeListener(target, previous);
      } else if (previous !== null) {
        previous.callback = callback;
      } else {
        const listener = prepareListener(target, "abort", callback, false, false, false);
        attachListener(target, listener, null);
        target.onabort = listener;
      }
    }
  }
  const signalPrototype = AbortSignal.prototype;

  const abortControllerConstructor = class AbortController {
    get signal() { return slot(controllers, this, "AbortController"); }
    abort(reason = undefined) {
      const signal = signalOf(slot(controllers, this, "AbortController"));
      if (signal.cell.reason === undefined) abortSignal(signal, abortReason(reason));
    }
  };
  const abortControllerPrototype = abortControllerConstructor.prototype;
  const AbortController = new Proxy(abortControllerConstructor, {
    __proto__: null,
    construct(_target, _args, newTarget) {
      const object = create(interfacePrototype(newTarget, abortControllerPrototype));
      weakSet(controllers, object, makeSignal(undefined, false));
      return object;
    },
  });
  defineProperty(abortControllerPrototype, "constructor", { __proto__: null, value: AbortController });

  const expose = (constructor, name) => {
    const prototype = constructor.prototype;
    const keys = ownKeys(prototype);
    for (let i = 0; i < keys.length; i++) {
      if (keys[i] !== "constructor") {
        defineProperty(prototype, keys[i], { __proto__: null, enumerable: true });
      }
    }
    defineProperty(prototype, toStringTag, { __proto__: null, value: name, configurable: true });
  };
  expose(QuotaExceededError, "QuotaExceededError");
  expose(Event, "Event");
  expose(EventTarget, "EventTarget");
  expose(AbortSignal, "AbortSignal");
  expose(AbortController, "AbortController");
  const phases = [["NONE", none], ["CAPTURING_PHASE", capturing],
    ["AT_TARGET", atTarget], ["BUBBLING_PHASE", bubbling]];
  for (let i = 0; i < phases.length; i++) {
    const pair = phases[i];
    const descriptor = { __proto__: null, value: pair[1], enumerable: true };
    defineProperty(Event, pair[0], descriptor);
    defineProperty(eventPrototype, pair[0], descriptor);
  }
  defineProperty(AbortSignal, "abort", { __proto__: null, enumerable: true });
  defineProperty(AbortSignal, "any", { __proto__: null, enumerable: true });
  defineProperty(AbortSignal, "timeout", { __proto__: null, enumerable: true });
  return freeze({
    __proto__: null, DOMException, QuotaExceededError, Event, EventTarget, AbortController, AbortSignal,
    isSignal, depend, reasonOf, addAlgorithm, removeAlgorithm, sweepAlgorithms, watchBody,
  });
});
