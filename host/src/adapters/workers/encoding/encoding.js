(function (kit) {
  "use strict";
  const {
    Proxy, TypeError, RangeError, Uint8Array, Uint16Array, WeakMap, bufferDetached, bufferGrowable,
    bufferLength, bufferResizable, ceil, charCodeAt, create, dataViewBuffer, dataViewByteLength,
    dataViewByteOffset, defineProperty, freeze, fromCharCode, global, group, interfacePrototype,
    isObject, isView, maxStringLength, min, readUnits, sharedLength, toStringTag, typedArrayBuffer,
    typedArrayByteLength, typedArrayByteOffset, typedArrayLength, typedArrayName, unitCapacity,
    weakGet, weakSet, writeUnits,
  } = kit;

  // The callbacks operate on private page-sized buffers. Verify each return before consuming
  // the buffer or continuing a conversion, including when V8 is stopping execution.
  class CodeUnits {
    #text;
    #units;
    #offset = 0;
    #index = 0;
    #length = 0;

    constructor(text) { this.#text = text; }

    next() {
      if (this.#index === this.#length) {
        if (this.#offset === this.#text.length) return -1;
        const length = min(unitCapacity, this.#text.length - this.#offset);
        this.#units ??= new Uint16Array(unitCapacity);
        if (readUnits(this.#text, this.#offset, this.#units, length) !== length) {
          throw new TypeError("could not read text");
        }
        this.#offset += length;
        this.#index = 0;
        this.#length = length;
      }
      return this.#units[this.#index++];
    }

    rewind() {
      this.#offset = 0;
      this.#index = 0;
      this.#length = 0;
    }
  }

  class StringOutput {
    #units;
    #length = 0;
    #text = "";

    append(unit) {
      this.#units ??= new Uint16Array(unitCapacity);
      this.#units[this.#length++] = unit;
      if (this.#length === unitCapacity) this.#flush();
    }

    #flush() {
      const piece = writeUnits(this.#units, this.#length);
      if (typeof piece !== "string" || piece.length !== this.#length) {
        throw new TypeError("could not write text");
      }
      this.#text += piece;
      this.#length = 0;
    }

    releaseScratch() {
      try {
        if (this.#length !== 0) this.#flush();
      } finally {
        this.#units = undefined;
      }
    }

    finish() {
      this.releaseScratch();
      return this.#text;
    }
  }

  const asciiSpace = (unit) => unit === 9 || unit === 10 || unit === 12 || unit === 13 || unit === 32;

  const dictionary = (value) => {
    if (value === null || value === undefined) return null;
    if (!isObject(value)) throw new TypeError("options must be an object");
    return value;
  };

  const asSharedFixedBuffer = (buffer) => {
    let resizable;
    try {
      resizable = bufferResizable(buffer);
    } catch {
      // This getter also checks the SharedArrayBuffer brand.
      if (bufferGrowable(buffer)) throw new TypeError("growable buffers are not supported");
      return true;
    }
    if (resizable) throw new TypeError("resizable buffers are not supported");
    return false;
  };

  // Determine the BufferSource type before converting the options. Acquire the effective
  // range afterwards so detachment by an options getter is observed.
  const bufferSource = (input) => {
    if (input === undefined) return null;
    const view = isView(input);
    const dataView = view && typedArrayName(input) === undefined;
    const buffer = view ? (dataView ? dataViewBuffer(input) : typedArrayBuffer(input)) : input;
    const shared = asSharedFixedBuffer(buffer);
    return { __proto__: null, input, buffer, shared, view, dataView };
  };

  const bytesOf = (source) => {
    if (source === null) return null;
    const { input, buffer, shared, view, dataView } = source;
    if (!shared && bufferDetached(buffer)) return null;
    if (!view) return new Uint8Array(buffer, 0, shared ? sharedLength(buffer) : bufferLength(buffer));
    return dataView
      ? new Uint8Array(buffer, dataViewByteOffset(input), dataViewByteLength(input))
      : new Uint8Array(buffer, typedArrayByteOffset(input), typedArrayByteLength(input));
  };

  const interfaceObject = (target, prototype, construct) => {
    const name = target.name;
    defineProperty(target, "prototype", { __proto__: null, value: prototype, writable: false });
    const constructor = new Proxy(target, {
      __proto__: null,
      apply() { throw new TypeError(`${name} must be constructed with new`); },
      construct(_target, args, newTarget) { return construct(args, newTarget); },
    });
    defineProperty(prototype, "constructor", {
      __proto__: null, value: constructor, writable: true, enumerable: false, configurable: true,
    });
    defineProperty(prototype, toStringTag, { __proto__: null, value: name, configurable: true });
    return constructor;
  };

  // Encoding Standard, UTF-8 encoder. A three-byte scalar per UTF-16 unit is
  // the worst case; supplementary scalars use four bytes for two units.
  const utf8 = (units, destination, capacity) => {
    let read = 0;
    let written = 0;
    let unit = capacity === 0 ? -1 : units.next();
    while (unit !== -1) {
      let point = unit;
      let consumed = 1;
      let next;
      if (unit >= 0xd800 && unit <= 0xdbff) {
        const trail = units.next();
        if (trail >= 0xdc00 && trail <= 0xdfff) {
          point = 0x10000 + ((unit - 0xd800) << 10) + (trail - 0xdc00);
          consumed = 2;
        } else {
          point = 0xfffd;
          next = trail;
        }
      } else if (unit >= 0xdc00 && unit <= 0xdfff) {
        point = 0xfffd;
      }
      const count = point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;
      if (count > capacity - written) break;
      if (destination !== null) {
        let offset = written;
        if (count === 1) {
          destination[offset] = point;
        } else {
          if (count === 4) {
            destination[offset++] = 0xf0 | (point >> 18);
            destination[offset++] = 0x80 | ((point >> 12) & 0x3f);
          } else if (count === 3) {
            destination[offset++] = 0xe0 | (point >> 12);
          }
          destination[offset++] = (count === 2 ? 0xc0 : 0x80) | ((point >> 6) & 0x3f);
          destination[offset] = 0x80 | (point & 0x3f);
        }
      }
      read += consumed;
      written += count;
      if (written === capacity) break;
      unit = next === undefined ? units.next() : next;
    }
    return { read, written };
  };

  const encoders = new WeakMap();
  const decoders = new WeakMap();
  const slot = (slots, receiver, name) => {
    const value = weakGet(slots, receiver);
    if (value === undefined) throw new TypeError(`invalid ${name} receiver`);
    return value;
  };

  const encoderPrototype = {
    constructor: undefined,
    get encoding() {
      slot(encoders, this, "TextEncoder");
      return "utf-8";
    },
    encode(input = undefined) {
      slot(encoders, this, "TextEncoder");
      const text = input === undefined ? "" : `${input}`;
      const units = new CodeUnits(text);
      const { written } = utf8(units, null, text.length * 3);
      const bytes = new Uint8Array(written);
      units.rewind();
      utf8(units, bytes, written);
      return bytes;
    },
    encodeInto(source, destination) {
      slot(encoders, this, "TextEncoder");
      if (arguments.length < 2) throw new TypeError("TextEncoder.encodeInto requires two arguments");
      const text = `${source}`;
      if (typedArrayName(destination) !== "Uint8Array") {
        throw new TypeError("TextEncoder.encodeInto requires a Uint8Array destination");
      }
      asSharedFixedBuffer(typedArrayBuffer(destination));
      return utf8(new CodeUnits(text), destination, typedArrayLength(destination));
    },
  };
  const TextEncoder = interfaceObject(function TextEncoder() {}, encoderPrototype, (_args, newTarget) => {
    const object = create(interfacePrototype(newTarget, encoderPrototype));
    weakSet(encoders, object, true);
    return object;
  });

  // Encoding Standard, names and labels. Keep at most the longest known label.
  const longestLabel = "unicode-1-1-utf-8";
  const labels = {
    __proto__: null, [longestLabel]: true, unicode11utf8: true, unicode20utf8: true,
    "utf-8": true, utf8: true, "x-unicode20utf8": true,
  };
  const isUTF8Label = (label) => {
    const units = new CodeUnits(label);
    let normalized = "";
    let trailingSpace = false;
    for (let unit = units.next(); unit !== -1; unit = units.next()) {
      if (asciiSpace(unit)) {
        if (normalized.length !== 0) trailingSpace = true;
        continue;
      }
      if (trailingSpace || unit > 0x7f || normalized.length === longestLabel.length) return false;
      normalized += fromCharCode(unit >= 0x41 && unit <= 0x5a ? unit + 0x20 : unit);
    }
    return labels[normalized] === true;
  };

  const malformedUTF8 = (decoder) => {
    decoder.pending = null;
    throw new TypeError("input is not valid UTF-8");
  };

  // Encoding Standard, UTF-8 decoder and serialization. Preserve only the unfinished
  // scalar and the BOM decision between calls. Each input byte is loaded just once.
  const decodeUTF8 = (decoder, bytes, stream, output, latin1 = false) => {
    const pending = decoder.pending;
    let point = pending?.point ?? 0;
    let remaining = pending?.remaining ?? 0;
    let lower = pending?.lower ?? 0x80;
    let upper = pending?.upper ?? 0xbf;
    let bomSeen = pending?.bomSeen ?? false;
    const emit = (scalar) => {
      if (!bomSeen && !decoder.ignoreBOM) {
        bomSeen = true;
        if (scalar === 0xfeff) return;
      }
      if (scalar <= 0xffff) {
        output.append(scalar);
      } else {
        const pair = scalar - 0x10000;
        output.append(0xd800 | (pair >> 10));
        output.append(0xdc00 | (pair & 0x3ff));
      }
    };
    const length = bytes === null ? 0 : latin1 ? bytes.length : typedArrayLength(bytes);
    for (let index = 0; index < length; index++) {
      const byte = latin1 ? charCodeAt(bytes, index) : bytes[index];
      if (remaining !== 0) {
        if (byte >= lower && byte <= upper) {
          point = (point << 6) | (byte & 0x3f);
          lower = 0x80;
          upper = 0xbf;
          if (--remaining === 0) emit(point);
          continue;
        }
        if (decoder.fatal) malformedUTF8(decoder);
        emit(0xfffd);
        remaining = 0;
        lower = 0x80;
        upper = 0xbf;
      }
      if (byte <= 0x7f) {
        emit(byte);
      } else if (byte >= 0xc2 && byte <= 0xdf) {
        point = byte & 0x1f;
        remaining = 1;
      } else if (byte >= 0xe0 && byte <= 0xef) {
        point = byte & 0x0f;
        remaining = 2;
        if (byte === 0xe0) lower = 0xa0;
        if (byte === 0xed) upper = 0x9f;
      } else if (byte >= 0xf0 && byte <= 0xf4) {
        point = byte & 0x07;
        remaining = 3;
        if (byte === 0xf0) lower = 0x90;
        if (byte === 0xf4) upper = 0x8f;
      } else {
        if (decoder.fatal) malformedUTF8(decoder);
        emit(0xfffd);
      }
    }
    if (!stream && remaining !== 0) {
      if (decoder.fatal) malformedUTF8(decoder);
      emit(0xfffd);
    }
    return stream
      ? { __proto__: null, point: remaining === 0 ? 0 : point, remaining, lower, upper, bomSeen }
      : null;
  };

  // Fetch's body reader accumulates decoded text directly. It can feed a byte
  // view or a private immutable Latin-1 piece to the same UTF-8 decoder.
  const bodyTextDecoder = () => {
    const decoder = { __proto__: null, fatal: false, ignoreBOM: false, pending: null };
    const output = new StringOutput();
    return {
      __proto__: null,
      bytes(view) { decoder.pending = decodeUTF8(decoder, view, true, output); },
      piece(text) { decoder.pending = decodeUTF8(decoder, text, true, output, true); },
      releaseScratch() { output.releaseScratch(); },
      finish() {
        decodeUTF8(decoder, null, false, output);
        return output.finish();
      },
    };
  };

  const decoderPrototype = {
    constructor: undefined,
    get encoding() {
      slot(decoders, this, "TextDecoder");
      return "utf-8";
    },
    get fatal() { return slot(decoders, this, "TextDecoder").fatal; },
    get ignoreBOM() { return slot(decoders, this, "TextDecoder").ignoreBOM; },
    decode(input = undefined, options = undefined) {
      const decoder = slot(decoders, this, "TextDecoder");
      const source = bufferSource(input);
      const stream = !!dictionary(options)?.stream;
      const output = new StringOutput();
      const pending = decodeUTF8(decoder, bytesOf(source), stream, output);
      const text = output.finish();
      decoder.pending = pending;
      return text;
    },
  };
  const TextDecoder = interfaceObject(function TextDecoder() {}, decoderPrototype, (args, newTarget) => {
    const input = args.length === 0 ? undefined : args[0];
    const label = input === undefined ? "utf-8" : `${input}`;
    const options = dictionary(args.length > 1 ? args[1] : undefined);
    const fatal = !!options?.fatal;
    const ignoreBOM = !!options?.ignoreBOM;
    const prototype = interfacePrototype(newTarget, decoderPrototype);
    if (!isUTF8Label(label)) {
      const prefix = "unsupported encoding: ";
      throw new RangeError(prefix.length + label.length <= maxStringLength ? prefix + label : label);
    }
    const object = create(prototype);
    weakSet(decoders, object, { __proto__: null, fatal, ignoreBOM, pending: null });
    return object;
  });

  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const paddingUnit = 0x3d;
  const sextet = (unit) => {
    if (unit >= 0x41 && unit <= 0x5a) return unit - 0x41;
    if (unit >= 0x61 && unit <= 0x7a) return unit - 0x61 + 26;
    if (unit >= 0x30 && unit <= 0x39) return unit - 0x30 + 52;
    if (unit === 0x2b) return 62;
    if (unit === 0x2f) return 63;
    return -1;
  };
  const invalidBase64 = (message) => {
    const { DOMException } = group("events");
    return new DOMException(message, "InvalidCharacterError");
  };
  const checkOperation = (receiver, count, name) => {
    if (receiver !== null && receiver !== undefined && receiver !== global) {
      throw new TypeError(`invalid ${name} receiver`);
    }
    if (count === 0) throw new TypeError(`${name} requires an argument`);
  };

  // Infra Standard, forgiving-base64 decode. Validate before writing any result.
  const operations = {
    atob(data) {
      checkOperation(this, arguments.length, "atob");
      const units = new CodeUnits(`${data}`);
      let length = 0;
      let padding = 0;
      for (let unit = units.next(); unit !== -1; unit = units.next()) {
        if (asciiSpace(unit)) continue;
        if (unit === paddingUnit) {
          if (++padding <= 2) continue;
        } else if (padding === 0 && sextet(unit) >= 0) {
          length++;
          continue;
        }
        throw invalidBase64("input is not valid base64");
      }
      if (length % 4 === 1 || (padding !== 0 && (length + padding) % 4 !== 0)) {
        throw invalidBase64("input is not valid base64");
      }

      units.rewind();
      const output = new StringOutput();
      let bits = 0;
      let count = 0;
      for (let unit = units.next(); unit !== -1 && unit !== paddingUnit; unit = units.next()) {
        if (asciiSpace(unit)) continue;
        bits = (bits << 6) | sextet(unit);
        count += 6;
        if (count >= 8) {
          count -= 8;
          output.append((bits >> count) & 0xff);
        }
      }
      return output.finish();
    },
    btoa(data) {
      checkOperation(this, arguments.length, "btoa");
      const text = `${data}`;
      const units = new CodeUnits(text);
      for (let unit = units.next(); unit !== -1; unit = units.next()) {
        if (unit > 0xff) throw invalidBase64("input contains a character outside Latin-1");
      }
      const outputLength = 4 * ceil(text.length / 3);
      if (outputLength > maxStringLength) throw new RangeError("base64 output is too long");

      units.rewind();
      const output = new StringOutput();
      let bits = 0;
      let count = 0;
      for (let unit = units.next(); unit !== -1; unit = units.next()) {
        bits = (bits << 8) | unit;
        count += 8;
        while (count >= 6) {
          count -= 6;
          output.append(charCodeAt(alphabet, (bits >> count) & 0x3f));
        }
      }
      if (count !== 0) {
        output.append(charCodeAt(alphabet, (bits << (6 - count)) & 0x3f));
        output.append(paddingUnit);
        if (count === 2) output.append(paddingUnit);
      }
      return output.finish();
    },
  };

  return freeze({ __proto__: null, TextEncoder, TextDecoder, atob: operations.atob, btoa: operations.btoa, bodyTextDecoder });
});
