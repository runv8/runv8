(function (kit) {
  "use strict";
  const {
    Promise, Proxy, TypeError, Uint8Array, WeakMap, apply, arrayPrototype,
    bufferDetached, bufferLength, bufferResizable, charCodeAt, create,
    cryptoDigest, cryptoKey, cryptoSign, cryptoVerify, cryptoRandom,
    dataViewBuffer, dataViewByteLength, defineProperty, freeze, group, isObject, isView,
    iterator, list, ownKeys, reserve, setPrototypeOf, toLowerCase, toStringTag, trunc,
    typedArrayBuffer, typedArrayByteLength, typedArrayName, weakGet, weakSet,
  } = kit;
  const { DOMException, QuotaExceededError } = group("events");

  const hashes = {
    __proto__: null, "sha-1": "SHA-1", "sha-256": "SHA-256",
    "sha-384": "SHA-384", "sha-512": "SHA-512",
  };
  const macs = { __proto__: null, hmac: "HMAC" };
  const integers = {
    __proto__: null, Int8Array: true, Uint8Array: true, Uint8ClampedArray: true,
    Int16Array: true, Uint16Array: true, Int32Array: true, Uint32Array: true,
    BigInt64Array: true, BigUint64Array: true,
  };
  const formats = { __proto__: null, raw: true, spki: true, pkcs8: true, jwk: true };
  const keyUsages = {
    __proto__: null, encrypt: true, decrypt: true, sign: true, verify: true,
    deriveKey: true, deriveBits: true, wrapKey: true, unwrapKey: true,
  };

  const requireArguments = (count, required, operation) => {
    if (count < required) throw new TypeError(`${operation} requires ${required} argument(s)`);
  };
  const domString = (value) => `${value}`;
  const identifier = (value) => isObject(value) ? value : { __proto__: null, name: domString(value) };
  const nameOf = (algorithm) => {
    const name = algorithm.name;
    if (name === undefined) throw new TypeError("algorithm.name is required");
    return domString(name);
  };
  const canonicalName = (algorithm, names) => {
    const name = nameOf(algorithm);
    for (let i = 0; i < name.length; i++) {
      if (charCodeAt(name, i) > 0x7f) {
        throw new DOMException("unsupported cryptographic algorithm", "NotSupportedError");
      }
    }
    const canonical = names[toLowerCase(name)];
    if (canonical === undefined) {
      throw new DOMException("unsupported cryptographic algorithm", "NotSupportedError");
    }
    return canonical;
  };
  // The first dictionary conversion selects the algorithm, and the second reads its parameters.
  // Inherited dictionary members come first. A nested hash is normalized after the second pass.
  const normalize = (algorithm, names) => {
    const name = canonicalName(algorithm, names);
    nameOf(algorithm);
    return name;
  };
  const normalizeImport = (algorithm) => {
    const name = canonicalName(algorithm, macs);
    nameOf(algorithm);
    const hashValue = algorithm.hash;
    if (hashValue === undefined) throw new TypeError("algorithm.hash is required");
    const hash = identifier(hashValue);
    const requestedLength = algorithm.length;
    let length;
    if (requestedLength !== undefined) {
      // Web IDL [EnforceRange] unsigned long uses the truncated ToNumber value.
      length = trunc(+requestedLength);
      if (!(length >= 0 && length <= 0xffffffff)) throw new TypeError("invalid algorithm.length");
    }
    return { __proto__: null, name, hash: normalize(hash, hashes), length };
  };

  const requireFixed = (resizable) => {
    if (resizable) throw new TypeError("resizable buffers are not supported");
  };
  const viewBuffer = (source, dataView) => dataView ? dataViewBuffer(source) : typedArrayBuffer(source);
  const validateSource = (source) => {
    const buffer = isView(source) ? viewBuffer(source, typedArrayName(source) === undefined) : source;
    // The ArrayBuffer getter checks the non-shared brand without reading user properties.
    let resizable;
    try {
      resizable = bufferResizable(buffer);
    } catch {
      throw new TypeError("expected a non-shared BufferSource");
    }
    requireFixed(resizable);
  };
  const byteLength = (source) => {
    if (!isView(source)) return bufferLength(source);
    if (typedArrayName(source) !== undefined) return typedArrayByteLength(source);
    return bufferDetached(dataViewBuffer(source)) ? 0 : dataViewByteLength(source);
  };

  // Fetch the method and next once. Web IDL propagates conversion errors without IteratorClose.
  const readSequence = (value, consume) => {
    if (!isObject(value)) throw new TypeError("expected an iterable object");
    const method = value[iterator];
    if (typeof method !== "function") throw new TypeError("iterator method must be callable");
    const source = apply(method, value, []);
    if (!isObject(source)) throw new TypeError("iterator must be an object");
    const next = source.next;
    if (typeof next !== "function") throw new TypeError("iterator next must be callable");
    for (;;) {
      const step = apply(next, source, []);
      if (!isObject(step)) throw new TypeError("iterator result must be an object");
      if (step.done) return;
      consume(step.value);
    }
  };
  const readUsages = (input) => {
    const usages = { __proto__: null, sign: false, verify: false, unsupported: false };
    readSequence(input, (value) => {
      const usage = domString(value);
      if (keyUsages[usage] !== true) throw new TypeError("invalid key usage");
      if (usage === "sign" || usage === "verify") usages[usage] = true;
      else usages.unsupported = true;
    });
    return usages;
  };

  const jwkMembers = [
    "alg", "crv", "d", "dp", "dq", "e", "ext", "k", "key_ops", "kty",
    "n", "oth", "p", "q", "qi", "use", "x", "y",
  ];
  const otherPrimesMembers = ["d", "r", "t"];
  const readDictionary = (input, members) => {
    if (input === undefined || input === null) return;
    if (!isObject(input)) throw new TypeError("expected a key dictionary");
    for (let i = 0; i < members.length; i++) {
      const name = members[i];
      const value = input[name];
      // The ignored boolean member (ext) has no observable conversion.
      if (value === undefined || name === "ext") continue;
      if (name === "key_ops") readSequence(value, domString);
      else if (name === "oth") readSequence(value, (item) => readDictionary(item, otherPrimesMembers));
      else domString(value);
    }
  };
  const isKeyBuffer = (input) => {
    if (isView(input)) {
      validateSource(input);
      return true;
    }
    let resizable;
    try {
      resizable = bufferResizable(input);
    } catch {
      // The other branch of the union is JsonWebKey. Convert its members even when
      // the requested operation will reject the format.
      readDictionary(input, jwkMembers);
      return false;
    }
    requireFixed(resizable);
    return true;
  };

  const keys = new WeakMap();
  const keyOf = (value) => {
    const key = weakGet(keys, value);
    if (key === undefined) throw new TypeError("expected a CryptoKey");
    return key;
  };
  const authorize = (name, key, usage) => {
    if (name !== key.name || !key[usage]) {
      throw new DOMException("key does not allow this operation", "InvalidAccessError");
    }
  };
  const importHmac = (format, data, algorithm, extractable, usages) => {
    if (algorithm.length === 0) throw new DOMException("HMAC length is zero", "DataError");
    if (usages.unsupported) throw new DOMException("invalid HMAC key usage", "SyntaxError");
    if (format !== "raw") throw new DOMException("unsupported key format", "NotSupportedError");
    // Read the live range after the last user conversion, including reentrant detachment.
    const available = byteLength(data) * 8;
    const length = algorithm.length ?? available;
    if (available === 0 || length > available || length <= available - 8) {
      throw new DOMException("invalid HMAC key length", "DataError");
    }
    if (!usages.sign && !usages.verify) throw new DOMException("no HMAC key usages", "SyntaxError");
    const { name, hash } = algorithm;
    const material = resultOf(cryptoKey(hash, data, length));
    const publicUsages = list();
    if (usages.sign) publicUsages[publicUsages.length] = "sign";
    if (usages.verify) publicUsages[publicUsages.length] = "verify";
    setPrototypeOf(publicUsages, arrayPrototype);
    const key = create(CryptoKey.prototype);
    weakSet(keys, key, {
      __proto__: null, name, hash, material, extractable, sign: usages.sign, verify: usages.verify,
      algorithm: { name, hash: { name: hash }, length }, usages: publicUsages,
    });
    return key;
  };
  const resultOf = (value) => {
    if (value === undefined) throw new DOMException("cryptographic operation failed", "OperationError");
    return value;
  };
  const settleLater = (settle, value) => reserve(() => settle(value));
  const operation = (prepare) => new Promise((resolve, reject) => {
    // The executor rejects conversion and normalization errors immediately.
    const run = prepare();
    let result;
    try {
      result = run();
    } catch (error) {
      settleLater(reject, error);
      return;
    }
    // Read the byte ranges during the call and carry only the public result into the
    // microtask, where the resolver may look up its then property.
    settleLater(resolve, result);
  });
  const requireSubtle = (receiver) => {
    if (receiver !== subtle) throw new TypeError("invalid SubtleCrypto receiver");
  };
  const requireCrypto = (receiver) => {
    if (receiver !== crypto) throw new TypeError("invalid Crypto receiver");
  };

  const interfaceObject = (target) => {
    const name = target.name;
    const prototype = target.prototype;
    const constructor = new Proxy(target, {
      __proto__: null,
      construct() { throw new TypeError(`${name} is not constructible`); },
    });
    const properties = ownKeys(prototype);
    for (let i = 0; i < properties.length; i++) {
      const key = properties[i];
      if (key !== "constructor") defineProperty(prototype, key, { __proto__: null, enumerable: true });
    }
    defineProperty(prototype, "constructor", { __proto__: null, value: constructor });
    defineProperty(prototype, toStringTag, { __proto__: null, value: name, configurable: true });
    return constructor;
  };

  const CryptoKey = interfaceObject(class CryptoKey {
    get type() {
      keyOf(this);
      return "secret";
    }
    get extractable() { return keyOf(this).extractable; }
    get algorithm() { return keyOf(this).algorithm; }
    get usages() { return keyOf(this).usages; }
  });

  const SubtleCrypto = interfaceObject(class SubtleCrypto {
    sign(algorithm, key, data) {
      return operation(() => {
        requireSubtle(this);
        requireArguments(arguments.length, 3, "sign");
        const input = identifier(algorithm);
        const slot = keyOf(key);
        validateSource(data);
        const name = normalize(input, macs);
        return () => {
          authorize(name, slot, "sign");
          return resultOf(cryptoSign(slot.hash, slot.material, data));
        };
      });
    }

    verify(algorithm, key, signature, data) {
      return operation(() => {
        requireSubtle(this);
        requireArguments(arguments.length, 4, "verify");
        const input = identifier(algorithm);
        const slot = keyOf(key);
        validateSource(signature);
        validateSource(data);
        const name = normalize(input, macs);
        return () => {
          authorize(name, slot, "verify");
          return resultOf(cryptoVerify(slot.hash, slot.material, signature, data));
        };
      });
    }

    digest(algorithm, data) {
      return operation(() => {
        requireSubtle(this);
        requireArguments(arguments.length, 2, "digest");
        const input = identifier(algorithm);
        validateSource(data);
        const name = normalize(input, hashes);
        return () => resultOf(cryptoDigest(name, data));
      });
    }

    importKey(format, keyData, algorithm, extractable, usages) {
      return operation(() => {
        requireSubtle(this);
        requireArguments(arguments.length, 5, "importKey");
        const keyFormat = domString(format);
        if (formats[keyFormat] !== true) throw new TypeError("invalid key format");
        const fromBuffer = isKeyBuffer(keyData);
        const input = identifier(algorithm);
        const canExtract = !!extractable;
        const usage = readUsages(usages);
        const normalized = normalizeImport(input);
        if (fromBuffer === (keyFormat === "jwk")) throw new TypeError("key data does not match its format");
        return () => importHmac(keyFormat, keyData, normalized, canExtract, usage);
      });
    }
  });
  const subtle = create(SubtleCrypto.prototype);

  const hex = "0123456789abcdef";
  const Crypto = interfaceObject(class Crypto {
    get subtle() {
      requireCrypto(this);
      return subtle;
    }

    getRandomValues(array) {
      requireCrypto(this);
      requireArguments(arguments.length, 1, "getRandomValues");
      if (!isView(array)) throw new TypeError("expected an ArrayBufferView");
      const name = typedArrayName(array);
      requireFixed(bufferResizable(viewBuffer(array, name === undefined)));
      if (integers[name] !== true) {
        throw new DOMException("expected an integer typed array", "TypeMismatchError");
      }
      // Web Crypto limits this operation to 65,536 bytes.
      if (typedArrayByteLength(array) > 65536) {
        throw new QuotaExceededError("random value quota exceeded");
      }
      resultOf(cryptoRandom(array));
      return array;
    }

    randomUUID() {
      requireCrypto(this);
      // RFC 9562 version 4: 128 bits with the version and variant bits fixed.
      const bytes = new Uint8Array(16);
      resultOf(cryptoRandom(bytes));
      bytes[6] = (bytes[6] & 0x0f) | 0x40;
      bytes[8] = (bytes[8] & 0x3f) | 0x80;
      let uuid = "";
      for (let i = 0; i < 16; i++) {
        if (i === 4 || i === 6 || i === 8 || i === 10) uuid += "-";
        uuid += hex[bytes[i] >>> 4] + hex[bytes[i] & 0x0f];
      }
      return uuid;
    }
  });
  const crypto = create(Crypto.prototype);
  return freeze({ __proto__: null, crypto, Crypto, CryptoKey, SubtleCrypto });
});
