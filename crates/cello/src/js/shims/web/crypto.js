// Modified by Ryuz Corp (Cello): AES-KW import/generate/wrap/unwrap + symmetric JWK import/export (upstream #295); raw EC key import/export (upstream #271).
// Web Crypto implementation for the embedded runtime.
//
// The common WebCrypto paths use typed-array host ops.
// Cells keeps a second, JSON-shaped op for Workers-compatible algorithms that
// require structured arguments (RSA-OAEP, ECDSA, and Ed25519).
(function () {
  const _randomValues = $$randomValues;
  const _digest = $$digest;
  const _hmacSign = $$hmacSign;
  const _hmacVerify = $$hmacVerify;
  const _aesEncrypt = $$aesEncrypt;
  const _aesDecrypt = $$aesDecrypt;
  const _xofDigest = $$xofDigest;
  const _chachaEncrypt = $$chachaEncrypt;
  const _chachaDecrypt = $$chachaDecrypt;
  // The harness runs before compatibility flags were injected, and now runs
  // after them (bootstrap order), so the modern WebCrypto surface can be
  // shaped exactly like workerd's flag-gated interface.
  const _modern =
    globalThis.Cloudflare?.compatibilityFlags?.webcrypto_modern_algorithms === true;
  const _CHACHA_NAME = "ChaCha20-Poly1305";

  // MD5 is not in the Web Crypto spec; Cloudflare accepts it for `digest`
  // and DigestStream, and the host op has always implemented it.
  const _CRC_ALGS = new Set(["CRC32", "CRC32C", "CRC64NVME"]);
  const _DIGEST_ALGS = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512", "MD5",
  ]);
  const _SECRET_KEY_ALGS = new Set(
    ["HMAC", "AES-GCM", "AES-CBC", "AES-CTR", "AES-KW"],
  );
  if (_modern) _SECRET_KEY_ALGS.add("CHACHA20-POLY1305");
  const _MODERN_DIGEST_ALGS = new Set(
    _modern ? ["SHA3-256", "SHA3-384", "SHA3-512"] : [],
  );
  // Workerd's modern WebCrypto flag exposes only the 256-bit XOF pair.
  const _XOF_ALGS = new Map(_modern ? [
    ["CSHAKE256", "cSHAKE256"],
    ["TURBOSHAKE256", "TurboSHAKE256"],
  ] : []);
  const _MLKEM_ALGS = new Set(
    _modern ? ["ML-KEM-768", "ML-KEM-1024"] : [],
  );
  const _MLDSA_ALGS = new Set(
    _modern ? ["ML-DSA-44", "ML-DSA-65", "ML-DSA-87"] : [],
  );
  const _HYBRID_KEM = "MLKEM768-X25519";
  const _MODERN_KEM_ALGS = new Set(
    _modern ? ["ML-KEM-768", "ML-KEM-1024", _HYBRID_KEM] : [],
  );
  const _MODERN_ASYM_ALGS = new Set([..._MLKEM_ALGS, ..._MLDSA_ALGS]);
  const _KEM_SIZES = {
    "ML-KEM-768": { publicKey: 1184, ciphertext: 1088, seed: 64 },
    "ML-KEM-1024": { publicKey: 1568, ciphertext: 1568, seed: 64 },
    [_HYBRID_KEM]: { publicKey: 1216, ciphertext: 1120, seed: 32 },
  };
  // base64url without padding, the JWK encoding. `atob`/`btoa` are the
  // binary-string pair from the prelude; the alphabet swap keeps padding
  // out, because a padded `k` still decodes but no writer emits one. The
  // binary string builds in 32 KiB chunks: spreading a large key into one
  // `fromCharCode` call would blow the engine's argument-count limit.
  function _b64urlEncode(bytes) {
    let bin = "";
    for (let i = 0; i < bytes.length; i += 0x8000) {
      bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
    }
    return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
  }
  function _b64urlDecode(text) {
    const padded = String(text).replace(/-/g, "+").replace(/_/g, "/");
    const bin = atob(padded);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  }
  // The JWK `alg` for a symmetric key: HMAC by hash, AES by length. Any
  // other length has no JOSE name, so it exports without one rather than
  // with a wrong one.
  function _secretJwkAlg(name, bytes, hash) {
    if (name === "HMAC") {
      // Every hash has a JOSE name, SHA-1 included (W3C WebCrypto).
      return { "SHA-1": "HS1", "SHA-256": "HS256", "SHA-384": "HS384", "SHA-512": "HS512" }[hash];
    }
    const bits = bytes.byteLength * 8;
    if (name === "AES-GCM")
      return { 128: "A128GCM", 192: "A192GCM", 256: "A256GCM" }[bits];
    if (name === "AES-CBC")
      return { 128: "A128CBC", 192: "A192CBC", 256: "A256CBC" }[bits];
    if (name === "AES-CTR")
      return { 128: "A128CTR", 192: "A192CTR", 256: "A256CTR" }[bits];
    if (name === "AES-KW")
      return { 128: "A128KW", 192: "A192KW", 256: "A256KW" }[bits];
    return undefined;
  }
  // Cloudflare accepts its own pre-standard curve spellings beside the
  // standard ones.
  const _curveName = (curve) =>
    curve === "NODE-ED25519" ? "Ed25519" : String(curve ?? "");
  // The curves cello carries, under every spelling Web Crypto and Node use.
  const _EC_CURVES = {
    "P-256": "P-256", "prime256v1": "P-256", "secp256r1": "P-256",
    "P-384": "P-384", "secp384r1": "P-384",
    "P-521": "P-521", "secp521r1": "P-521",
  };
  const _canonicalEcCurve = (curve) => _EC_CURVES[_curveName(curve)];
  // The asymmetric algorithms, as the uppercased name `_algorithmName`
  // produces mapped to the spelling `key.algorithm.name` reports. The
  // uppercased form is for lookup only: echoing it back names an algorithm
  // no library recognizes, because `RSASSA-PKCS1-V1_5` is not the Web
  // Crypto spelling of `RSASSA-PKCS1-v1_5`.
  const _ASYM_NAMES = {
    "RSASSA-PKCS1-V1_5": "RSASSA-PKCS1-v1_5",
    "RSA-OAEP": "RSA-OAEP",
    "RSA-PSS": "RSA-PSS",
    "ECDSA": "ECDSA",
    "ECDH": "ECDH",
    "ED25519": "Ed25519",
    // Cloudflare's pre-standard spelling reports itself back, because a
    // caller that asked with it matches on what it asked for -- which is
    // what the upstream `eddsa_test` group pins.
    "NODE-ED25519": "NODE-ED25519",
    "X25519": "X25519",
  };
  // The one signature algorithm over Curve25519, under both spellings. Its
  // two names share every host op, so sign, verify and generate look the
  // algorithm up here rather than testing two strings each.
  const _ED25519_ALGS = new Set(["ED25519", "NODE-ED25519"]);
  // The Secure Curves, whose `raw` Web Crypto form is the bare 32-byte
  // public point rather than a DER document.
  const _OKP_CURVES = { "ED25519": "Ed25519", "NODE-ED25519": "Ed25519",
    "X25519": "X25519" };
  // Algorithms whose keys are asymmetric, whatever cello can then *do* with
  // them: import validates the key, and an unsupported operation throws
  // later at sign/verify/encrypt rather than here. Derived from the table
  // above, not written twice: an algorithm that imports but has no reported
  // spelling would report the uppercased lookup key.
  const _ASYM_ALGS = new Set(Object.keys(_ASYM_NAMES));

  function _toBuf(data) {
    if (data instanceof ArrayBuffer) return new Uint8Array(data);
    if (ArrayBuffer.isView(data)) {
      return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    }
    throw new TypeError("expected an ArrayBuffer or ArrayBufferView");
  }

  function _algorithmName(algorithm) {
    return String(
      typeof algorithm === "string" ? algorithm : algorithm?.name || "",
    ).toUpperCase();
  }

  // The caller's spelling of the algorithm, for the message Web Crypto raises
  // when it does not match the key. Web IDL keeps the string the caller wrote;
  // only the comparison is case-insensitive.
  function _requestedAlgorithmName(algorithm) {
    if (algorithm !== null && typeof algorithm === "object") {
      const name = algorithm.name;
      return name === undefined ? "" : String(name);
    }
    return String(algorithm);
  }

  // Web IDL argument errors, in workerd's exact text: a Worker that catches a
  // `TypeError` and matches the message keeps working. The type names are the
  // IDL ones (`CryptoKey`, `BufferSource`, `Array`), not the JS constructors.
  function _argumentTypeError(method, index, type) {
    return new TypeError(
      `Failed to execute '${method}' on 'SubtleCrypto': parameter ${index} ` +
        `is not of type '${type}'.`,
    );
  }

  function _requireAlgorithm(algorithm, interfaceName) {
    if (algorithm === undefined || algorithm === null) {
      throw new TypeError(
        `Cannot initialize ${interfaceName} with required members from an ` +
          "undefined or null value.",
      );
    }
  }

  function _requireCryptoKey(method, index, key) {
    // Internal-slot membership, not `instanceof`: a forged object with
    // `CryptoKey.prototype` in its chain has no slots and is refused.
    if (!_KEY_SLOTS_APPLY(_KEY_SLOTS_HAS, _KEY_SLOTS, [key])) {
      throw _argumentTypeError(method, index, "CryptoKey");
    }
    return key;
  }

  function _requireBufferSource(method, index, data) {
    if (!(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) {
      throw _argumentTypeError(method, index, "BufferSource");
    }
    return data;
  }

  function _requireUsages(method, index, usages) {
    if (!Array.isArray(usages)) {
      throw _argumentTypeError(method, index, "Array");
    }
    // Web IDL converts each entry to a KeyUsage string, and the key stores its
    // usages as a set: a duplicate is kept once, in first-seen order.
    return [...new Set(usages.map((usage) => String(usage)))];
  }

  // The usages Web Crypto lets each algorithm's key carry, split by the key's
  // type. A public key has no operation of its own for ECDH/X25519, so its
  // list is empty and only the private half derives. Measured against workerd
  // 1.20261121.1: importKey, generateKey and deriveKey reject anything else
  // with a SyntaxError.
  const _KEY_USAGES = {
    "HMAC": { secret: ["sign", "verify"] },
    "AES-GCM": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-CBC": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-CTR": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-KW": { secret: ["wrapKey", "unwrapKey"] },
    "HKDF": { secret: ["deriveKey", "deriveBits"] },
    "PBKDF2": { secret: ["deriveKey", "deriveBits"] },
    "RSASSA-PKCS1-V1_5": { public: ["verify"], private: ["sign"] },
    "RSA-PSS": { public: ["verify"], private: ["sign"] },
    "RSA-OAEP": { public: ["encrypt", "wrapKey"], private: ["decrypt", "unwrapKey"] },
    "ECDSA": { public: ["verify"], private: ["sign"] },
    "ECDH": { public: [], private: ["deriveKey", "deriveBits"] },
    "ED25519": { public: ["verify"], private: ["sign"] },
    "NODE-ED25519": { public: ["verify"], private: ["sign"] },
    "X25519": { public: [], private: ["deriveKey", "deriveBits"] },
  };
  if (_modern) {
    _KEY_USAGES["CHACHA20-POLY1305"] = {
      secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"],
    };
    for (const name of _MODERN_KEM_ALGS) {
      _KEY_USAGES[name] = {
        public: ["encapsulateKey", "encapsulateBits"],
        private: ["decapsulateKey", "decapsulateBits"],
      };
    }
    for (const name of _MLDSA_ALGS) {
      _KEY_USAGES[name] = { public: ["verify"], private: ["sign"] };
    }
  }

  // The name a key reports and the error messages use: `RSASSA-PKCS1-v1_5`,
  // not the uppercased lookup spelling.
  function _reportedAlgorithmName(name) {
    if (name === "CHACHA20-POLY1305") return _CHACHA_NAME;
    return _ASYM_NAMES[name] ?? name;
  }

  // Validates a key's requested usages for `type`, returning the deduplicated
  // list. `verb` is "import" or "generate"; workerd phrases both.
  function _checkedUsages(name, type, usages, verb, allowEmpty = false) {
    const reported = _reportedAlgorithmName(name);
    const allowed = (_KEY_USAGES[name] ?? {})[type] ?? [];
    for (const usage of usages) {
      if (!allowed.includes(usage)) {
        const subject = verb === "generate"
          ? reported
          : `${type} ${reported}`;
        throw new DOMException(
          `Attempt to ${verb} ${subject} key with invalid usage "${usage}".`,
          "SyntaxError",
        );
      }
    }
    // The stored list follows the algorithm's own usage order, not the
    // caller's: workerd reports `["encrypt", "decrypt", "wrapKey",
    // "unwrapKey"]` for any input ordering of those four.
    const kept = allowed.filter((usage) => usages.includes(usage));
    // A secret or private key with no usage could never be used, so Web Crypto
    // refuses to mint one; a public key may legitimately carry none.
    if (!allowEmpty && type !== "public" && kept.length === 0) {
      throw new DOMException(
        "Secret/private CryptoKeys must have at least one usage.",
        "SyntaxError",
      );
    }
    return kept;
  }

  // generateKey's asymmetric form: every usage must belong to one of the two
  // halves, and the private half must keep at least one (workerd's own error,
  // not the generic empty-usages one).
  function _generateAsymmetricUsages(name, usages) {
    const reported = _reportedAlgorithmName(name);
    const table = _KEY_USAGES[name] ?? {};
    const publicAllowed = table.public ?? [];
    const privateAllowed = table.private ?? [];
    for (const usage of usages) {
      if (!publicAllowed.includes(usage) && !privateAllowed.includes(usage)) {
        throw new DOMException(
          `Attempt to generate ${reported} key with invalid usage "${usage}".`,
          "SyntaxError",
        );
      }
    }
    if (!usages.some((usage) => privateAllowed.includes(usage))) {
      throw new DOMException(
        "Attempt to generate asymmetric keys with no valid private key usages.",
        "SyntaxError",
      );
    }
    return {
      publicUsages: publicAllowed.filter((usage) => usages.includes(usage)),
      privateUsages: privateAllowed.filter((usage) => usages.includes(usage)),
    };
  }

  // The two checks every keyed operation makes, in workerd's order: the
  // requested algorithm must name the key's own, then the key must list the
  // operation's usage. A key used beyond its declared usages is the security
  // bug this guards (issue #197).
  // `NODE-ED25519` is Cloudflare's pre-standard spelling of `Ed25519`; the
  // two name one algorithm for the key-match check (the reported name keeps
  // the caller's spelling).
  function _canonicalAlgorithmName(name) {
    const upper = String(name ?? "").toUpperCase();
    return upper === "NODE-ED25519" ? "ED25519" : upper;
  }

  function _checkKeyUsage(key, requestedName, usage) {
    const slots = _keySlots(key);
    const keyName = String(slots.algorithm?.name ?? "");
    if (
      _canonicalAlgorithmName(requestedName) !==
        _canonicalAlgorithmName(keyName)
    ) {
      throw new DOMException(
        `Requested algorithm "${requestedName}" does not match this ` +
          `CryptoKey's algorithm "${keyName}".`,
        "InvalidAccessError",
      );
    }
    if (!slots.usages.includes(usage)) {
      throw new DOMException(
        `Requested key usage "${usage}" does not match any usage listed in ` +
          "this CryptoKey.",
        "InvalidAccessError",
      );
    }
  }

  function _notExtractable(key) {
    return new DOMException(
      `Attempt to export non-extractable ` +
        `${String(_keySlots(key).algorithm?.name)} key.`,
      "InvalidAccessError",
    );
  }

  function _hashName(hash) {
    return _algorithmName(
      typeof hash === "string" ? hash : hash?.name || "SHA-256",
    );
  }

  // Web Crypto's HashAlgorithm is a required member of the algorithms that
  // take one. Missing is a TypeError, null fails Web IDL dictionary
  // conversion, and an unknown or empty name is NotSupportedError (#399).
  function _hashFieldName(hash, fieldName = "algorithm", missingMessage) {
    if (hash === undefined) {
      throw new TypeError(missingMessage ??
        `Missing field "hash" in "${fieldName}".`);
    }
    if (hash === null) {
      throw new TypeError(
        "Cannot initialize HashAlgorithm with required members from an " +
          "undefined or null value.");
    }
    return _algorithmName(
      typeof hash === "string" ? hash : `${hash?.name ?? ""}`);
  }

  function _hashField(hash, fieldName = "algorithm", missingMessage) {
    const name = _hashFieldName(hash, fieldName, missingMessage);
    if (!_DIGEST_ALGS.has(name)) {
      throw _notSupported(
        "Unrecognized or unimplemented digest algorithm requested.");
    }
    return name;
  }

  function _notSupported(message) {
    return new DOMException(message, "NotSupportedError");
  }

  function _operationError(message) {
    return new DOMException(message, "OperationError");
  }

  // Web IDL `unsigned long` conversion as workerd's JSG applies it: NaN and
  // Infinity are rejected as non-integers, fractional values truncate toward
  // zero first (issue #396), negative values report the missing operand's
  // error, and values above u32 report JSG's out-of-range TypeError.
  function _webIdlUnsignedLong(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) {
      throw new TypeError(
        "The value cannot be converted because it is not an integer.");
    }
    const truncated = Math.trunc(number);
    if (truncated < 0) {
      throw new TypeError(
        "The value cannot be converted because it is negative and this API " +
          "expects a positive number.");
    }
    if (truncated > 0xffffffff) {
      throw new TypeError(
        "Value out of range. Must be less than or equal to 4294967295.");
    }
    return truncated;
  }

  function _hmacKeyLength(raw, algorithm) {
    const keySize = raw.byteLength * 8;
    const requested = algorithm?.length;
    const length = requested === undefined
      ? keySize
      : Math.trunc(Number(requested));
    if (
      !Number.isFinite(length) || length === 0 || length > keySize ||
      length <= keySize - 8
    ) {
      throw new DOMException(
        `Imported HMAC key length (${length}) must be a non-zero value up ` +
          "to 7 bits less than, and no greater than, the bit length of the " +
          `raw key data (${keySize}).`,
        "DataError");
    }
    if (length < keySize) {
      raw[raw.byteLength - 1] &= (0xff << (keySize - length)) & 0xff;
    }
    return length;
  }

  function _rsaOaepLabel(algorithm) {
    const label = _toBuf(algorithm?.label ?? new Uint8Array());
    try {
      new TextDecoder("utf-8", { fatal: true }).decode(label);
    } catch {
      throw _notSupported("RSA-OAEP labels must contain UTF-8 bytes");
    }
    return Array.from(label);
  }

  function _mldsaContext(algorithm) {
    const context = algorithm?.context;
    if (context === undefined) return new Uint8Array();
    if (!(context instanceof ArrayBuffer) && !ArrayBuffer.isView(context)) {
      throw new TypeError("ML-DSA context must be a buffer source.");
    }
    const bytes = _toBuf(context);
    if (bytes.byteLength > 255) {
      throw _operationError("ML-DSA context must be at most 255 bytes.");
    }
    return bytes;
  }

  function _chachaValidate(algorithm) {
    if (algorithm === null || algorithm === undefined ||
        algorithm.iv === undefined) {
      throw new TypeError('Missing field "iv" in "algorithm".');
    }
    if (!(algorithm.iv instanceof ArrayBuffer) &&
        !ArrayBuffer.isView(algorithm.iv)) {
      throw new TypeError(
        "Incorrect type for the 'iv' field on 'EncryptAlgorithm': " +
          "the provided value is not of type 'BufferSource'.");
    }
    if (algorithm.additionalData !== undefined &&
        !(algorithm.additionalData instanceof ArrayBuffer) &&
        !ArrayBuffer.isView(algorithm.additionalData)) {
      throw new TypeError(
        "Incorrect type for the 'additionalData' field on " +
          "'EncryptAlgorithm': the provided value is not of type " +
          "'BufferSource'.");
    }
    const iv = _toBuf(algorithm.iv);
    if (iv.byteLength !== 12) {
      throw _operationError("ChaCha20-Poly1305 IV must be 12 bytes long.");
    }
    const rawTag = algorithm.tagLength === undefined
      ? 128
      : Number(algorithm.tagLength);
    if (!Number.isFinite(rawTag)) {
      throw new TypeError("ChaCha20-Poly1305 tagLength must be finite.");
    }
    const tagLength = Math.trunc(rawTag);
    if (tagLength < 0 || tagLength > 255) {
      throw new TypeError("ChaCha20-Poly1305 tagLength must be an octet.");
    }
    if (tagLength !== 128) {
      throw _operationError("ChaCha20-Poly1305 tag length must be 128 bits.");
    }
  }

  function _chacha(algorithm, key, data, encrypting) {
    const out = (encrypting ? _chachaEncrypt : _chachaDecrypt)(
      _keySlots(key).material.bytes,
      _toBuf(algorithm.iv),
      data,
      _toBuf(algorithm.additionalData ?? new Uint8Array()),
    );
    if (!out) {
      if (!encrypting && data.byteLength < 16) {
        throw _operationError(
          "ChaCha20-Poly1305 ciphertext is shorter than its " +
            "authentication tag.");
      }
      throw _operationError(
        encrypting
          ? "ChaCha20-Poly1305 encryption failed."
          : "ChaCha20-Poly1305 authentication failed.");
    }
    return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
  }

  // A key's state lives only in these internal slots. The JS properties are
  // fresh copies built from the slots on every read, so guest code can
  // neither see the material of a non-extractable key nor change what an
  // operation uses by mutating a returned dictionary (issue #197's review).
  const _KEY_SLOTS = new WeakMap();
  const _KEY_CONSTRUCTION = Symbol("CryptoKey construction");

  // Captured for the host storage predicate: a guest may patch the prototype
  // or `Reflect`, and the predicate runs while the graph may be poisoned.
  const _KEY_SLOTS_HAS = WeakMap.prototype.has;
  const _KEY_SLOTS_GET = WeakMap.prototype.get;
  const _KEY_SLOTS_SET = WeakMap.prototype.set;
  const _KEY_SLOTS_APPLY = Reflect.apply;
  __cello.$$isCryptoKey = (value) =>
    value !== null && typeof value === "object" &&
    _KEY_SLOTS_APPLY(_KEY_SLOTS_HAS, _KEY_SLOTS, [value]);
  function _keySlots(key) {
    const slots = _KEY_SLOTS_APPLY(_KEY_SLOTS_GET, _KEY_SLOTS, [key]);
    if (slots === undefined) throw new TypeError("Illegal invocation");
    return slots;
  }

  // A detached copy of a key algorithm dictionary. Workerd's own attribute
  // is a mutable decoy: `key.algorithm.name = "bogus"` takes effect on what
  // the object reports, while the operations keep reading the internal slots
  // (measured on 1.20261121.1). The copy is deep so a nested mutation cannot
  // alias the slots, but it is deliberately not frozen.
  function _copyKeyAlgorithm(value) {
    if (ArrayBuffer.isView(value)) return value.slice();
    if (Array.isArray(value)) return value.map(_copyKeyAlgorithm);
    if (value !== null && typeof value === "object") {
      const copy = {};
      for (const [name, member] of Object.entries(value)) {
        copy[name] = _copyKeyAlgorithm(member);
      }
      return copy;
    }
    return value;
  }

  // A plain function, not a class: workerd answers `CryptoKey.call()` with
  // `TypeError: Illegal constructor`, and a class would answer "Class
  // constructor cannot be invoked without 'new'". Only the private symbol
  // performs construction.
  function CryptoKey(token, type, algorithm, extractable, usages, material) {
    if (token !== _KEY_CONSTRUCTION) {
      throw new TypeError("Illegal constructor");
    }
    const slots = {
      type,
      algorithm,
      extractable: Boolean(extractable),
      usages: Object.freeze(Array.from(usages || [])),
      material,
    };
    _KEY_SLOTS_APPLY(_KEY_SLOTS_SET, _KEY_SLOTS, [this, slots]);
    // Workerd's own-property shape: four enumerable, non-writable data
    // members in the order usages, algorithm, extractable, type (#206).
    // The values are mutable copies for reflection only -- every operation
    // reads the slots, so neither reassigning the member nor mutating the
    // copy can change what a key does (#197 review F2).
    Object.defineProperties(this, {
      usages: {
        value: Array.from(slots.usages),
        writable: false, enumerable: true, configurable: true,
      },
      algorithm: {
        value: _copyKeyAlgorithm(slots.algorithm),
        writable: false, enumerable: true, configurable: true,
      },
      extractable: {
        value: slots.extractable,
        writable: false, enumerable: true, configurable: true,
      },
      type: {
        value: slots.type,
        writable: false, enumerable: true, configurable: true,
      },
    });
  }
  Object.defineProperty(CryptoKey, "length", { value: 0 });
  Object.defineProperty(CryptoKey.prototype, Symbol.toStringTag, {
    value: "CryptoKey", configurable: true, writable: true,
    enumerable: false,
  });

  function _makeKey(type, algorithm, extractable, usages, material) {
    return new CryptoKey(
      _KEY_CONSTRUCTION, type, algorithm, extractable, usages, material);
  }

  // Web Crypto reports a key's algorithm as its *KeyAlgorithm dictionary,
  // built from the parsed key, not as the request the caller passed. An
  // RSA key carries RsaHashedKeyAlgorithm: the modulus length, the public
  // exponent as bytes, and the hash as `{ name }`. An EC key carries its
  // curve. A JOSE library reads `algorithm.hash.name` and `modulusLength`
  // to validate an RS256 key before it ever calls verify(), so a key that
  // echoes the request's hash string fails with a TypeError. The host
  // parses every asymmetric key, so its details are the source here.
  //
  // `algorithm` is the caller's request, or null when there is none -- a
  // node:crypto KeyObject crossing to Web Crypto has only the parsed key.
  // RSA is the one algorithm whose hash the key itself does not carry, so
  // the request is the only source for it and a missing one means SHA-256.
  function _keyAlgorithm(name, algorithm, keyType, details) {
    const reported = { name: _ASYM_NAMES[_algorithmName(name)] ?? name };
    if (keyType === "rsa") {
      // The exponent is reported as a Uint8Array, which is what
      // `crypto_preserve_public_exponent` fixed upstream -- an ArrayBuffer
      // here is the bug that flag names. The host sends a decimal string,
      // because JSON cannot carry the BigInt the exponent can reach.
      const exponent = [];
      for (let n = BigInt(details.publicExponent); n; n >>= 8n) {
        exponent.unshift(Number(n & 255n));
      }
      reported.modulusLength = details.modulusLength;
      reported.publicExponent = Uint8Array.from(exponent);
      reported.hash = { name: _hashName(algorithm?.hash) };
    } else if (keyType === "ec") {
      // The host names the curve as node:crypto does; Web Crypto spells it
      // as the caller did, so map it back.
      reported.namedCurve =
        _canonicalEcCurve(details.namedCurve) ?? details.namedCurve;
    } else if (algorithm?.namedCurve !== undefined) {
      // Ed25519 and X25519 have one curve each, so the parsed key carries
      // no curve to report. Cloudflare still puts `namedCurve` on such a
      // key, and a caller that asked with `NODE-ED25519` matches on the
      // spelling it used, so the request's curve passes through.
      reported.namedCurve = algorithm.namedCurve;
    }
    return reported;
  }

  function _extra(operation, input) {
    return JSON.parse(__crypto_operation(operation, JSON.stringify(input)));
  }
  // Modern algorithms report Web Crypto DOMExceptions, while the host op
  // transports a plain Error carrying workerd's message. Strip the host
  // prefix and wrap it in the DOMException class the caller expects.
  function _extraDom(operation, input, errorName = "DataError") {
    try {
      return _extra(operation, input);
    } catch (error) {
      const message = String(error?.message ?? error).replace(/^crypto: /, "");
      throw new DOMException(message, errorName);
    }
  }

  // The AES modes the host ops accept. `encrypt` and `decrypt` both test
  // against this one set, so neither can grow a mode the other refuses.
  const _AES_MODES = new Set(["AES-GCM", "AES-CBC", "AES-CTR"]);
  // SP 800-38D and the Web Crypto specification name these seven tag
  // lengths; workerd accepts exactly them (measured), including 32 and 64
  // bit, which the previous list and the AEAD type omitted.
  const _AES_GCM_TAG_LENGTHS = new Set([32, 64, 96, 104, 112, 120, 128]);
  const _RSA_OAEP_HASHES = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512",
  ]);

  // All three modes take the same typed-array host ops: the key, the IV or
  // counter block, and the data are all bytes, so nothing here crosses as
  // JSON. CBC is PKCS#7-padded and CTR is its own inverse, so `encrypting`
  // only matters for CBC.
  //
  // AES-CTR names its IV `counter`, and that block belongs to the caller.
  // The host copies every view it is given, so nothing on this path can
  // increment the caller's block in place.
  //
  // AES-GCM reports a failure by returning nothing, and this turns that into
  // the `OperationError` the Web Crypto specification names. The block modes
  // throw from the host with the cause, so they never reach that branch.
  // Web IDL converts the algorithm dictionary before any other parameter, so
  // a missing or mistyped member is reported before the key is touched. The
  // texts are workerd's.
  function _aesValidate(name, algorithm, encrypting) {
    const field = name === "AES-CTR" ? "counter" : "iv";
    if (
      algorithm === null || algorithm === undefined ||
      algorithm[field] === undefined
    ) {
      throw new TypeError(
        field === "iv"
          ? 'Missing field "iv" in "algorithm".'
          : 'Missing "counter" member in "algorithm".',
      );
    }
    const interfaceName = encrypting ? "EncryptAlgorithm" : "DecryptAlgorithm";
    const checkType = (member) => {
      const value = algorithm[member];
      if (
        value !== undefined && !(value instanceof ArrayBuffer) &&
        !ArrayBuffer.isView(value)
      ) {
        throw new TypeError(
          `Incorrect type for the '${member}' field on '${interfaceName}': ` +
            "the provided value is not of type 'BufferSource'.",
        );
      }
    };
    checkType(field);
    if (name === "AES-GCM") checkType("additionalData");
  }

  function _aes(name, algorithm, key, data, encrypting) {
    const ivBytes = _toBuf(name === "AES-CTR" ? algorithm.counter : algorithm.iv);
    if (name === "AES-GCM" && ivBytes.byteLength === 0) {
      throw new DOMException("AES-GCM IV must not be empty.", "OperationError");
    }
    if (name === "AES-CBC" && ivBytes.byteLength !== 16) {
      throw _operationError(
        `AES-CBC IV must be 16 bytes long (provided ` +
          `${ivBytes.byteLength} bytes).`,
      );
    }
    if (name === "AES-CTR" && ivBytes.byteLength !== 16) {
      throw _operationError(
        "Counter must have length of 16 bytes " +
          `(provided ${ivBytes.byteLength}).`,
      );
    }
    const tagLength = name === "AES-GCM"
      ? Number(algorithm.tagLength ?? 128)
      : 128;
    if (name === "AES-GCM" && !_AES_GCM_TAG_LENGTHS.has(tagLength)) {
      throw _operationError("Invalid AES-GCM tag length " + tagLength + ".");
    }
    const run = encrypting ? _aesEncrypt : _aesDecrypt;
    const out = run(
      name,
      _keySlots(key).material.bytes,
      ivBytes,
      _toBuf(data),
      name === "AES-GCM"
        ? _toBuf(algorithm.additionalData ?? new Uint8Array())
        : new Uint8Array(),
      tagLength / 8,
    );
    if (!out) {
      throw _operationError(
        name + (encrypting ? " encrypt failed" : " decrypt failed"),
      );
    }
    return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
  }

  // ---- SubtleCrypto.supports() (workerd main, modern flag) ---------------
  const _SUPPORTS_ENCRYPT = new Set([
    "AES-CTR", "AES-CBC", "AES-GCM", "RSA-OAEP",
  ]);
  if (_modern) _SUPPORTS_ENCRYPT.add("CHACHA20-POLY1305");
  const _SUPPORTS_SIGN = new Set([
    "RSASSA-PKCS1-V1_5", "RSA-PSS", "ECDSA", "NODE-ED25519", "ED25519",
    "HMAC", "RSA-RAW",
  ]);
  const _SUPPORTS_VERIFY = new Set([
    "RSASSA-PKCS1-V1_5", "RSA-PSS", "ECDSA", "NODE-ED25519", "ED25519",
    "HMAC",
  ]);
  for (const name of _MLDSA_ALGS) {
    _SUPPORTS_SIGN.add(name);
    _SUPPORTS_VERIFY.add(name);
  }
  const _SUPPORTS_DERIVE_BITS = new Set([
    "PBKDF2", "HKDF", "ECDH", "X25519",
  ]);
  const _SUPPORTS_EXPORT = new Set([
    "AES-CTR", "AES-CBC", "AES-GCM", "AES-KW", "HMAC",
    "RSASSA-PKCS1-V1_5", "RSA-PSS", "RSA-OAEP", "RSA-RAW", "ECDSA", "ECDH",
    "NODE-ED25519", "ED25519", "X25519",
  ]);
  if (_modern) {
    _SUPPORTS_EXPORT.add("CHACHA20-POLY1305");
    for (const name of _MODERN_ASYM_ALGS) _SUPPORTS_EXPORT.add(name);
    for (const name of _MODERN_KEM_ALGS) _SUPPORTS_EXPORT.add(name);
  }
  const _SUPPORTS_GET_PUBLIC_KEY = new Set([
    "RSA-OAEP", "ECDH", "X25519", "ECDSA", "ED25519", "RSA-PSS",
    "RSASSA-PKCS1-V1_5",
  ]);
  for (const name of _MLDSA_ALGS) _SUPPORTS_GET_PUBLIC_KEY.add(name);
  for (const name of _MODERN_KEM_ALGS) _SUPPORTS_GET_PUBLIC_KEY.add(name);
  const _SUPPORTS_ALL = new Set([
    "AES-CTR", "AES-CBC", "AES-GCM", "AES-KW", "HMAC", "PBKDF2", "HKDF",
    "RSASSA-PKCS1-V1_5", "RSA-PSS", "RSA-OAEP", "RSA-RAW", "ECDSA", "ECDH",
    "NODE-ED25519", "ED25519", "X25519",
  ]);
  if (_modern) {
    _SUPPORTS_ALL.add("CHACHA20-POLY1305");
    for (const name of _MODERN_ASYM_ALGS) _SUPPORTS_ALL.add(name);
    for (const name of _MODERN_KEM_ALGS) _SUPPORTS_ALL.add(name);
  }
  const _SUPPORTS_OPERATIONS = new Set([
    "encrypt", "decrypt", "sign", "verify", "digest", "generateKey",
    "deriveKey", "deriveBits", "importKey", "exportKey", "wrapKey",
    "unwrapKey", "encapsulateKey", "encapsulateBits", "decapsulateKey",
    "decapsulateBits", "getPublicKey",
  ]);

  function _supportsAlgorithm(value) {
    if (typeof value === "string") return { raw: value, name: value.toUpperCase() };
    if (value === null || value === undefined) {
      throw new TypeError("AlgorithmIdentifier could not be converted.");
    }
    if (typeof value !== "object") {
      const text = String(value);
      return { raw: value, name: text.toUpperCase(), nameText: text };
    }
    const rawName = value.name === undefined ? "" : String(value.name);
    return { raw: value, name: rawName.toUpperCase(), nameText: rawName };
  }

  function _supportsBufferField(value, field) {
    if (value === undefined) return undefined;
    if (!(value instanceof ArrayBuffer) && !ArrayBuffer.isView(value)) {
      throw new TypeError(`Invalid ${field} buffer source.`);
    }
    return _toBuf(value);
  }

  function _supportsValidateEncrypt(name, alg) {
    const raw = alg.raw;
    if (name === "AES-GCM") {
      const iv = _supportsBufferField(raw.iv, "iv");
      if (iv === undefined || iv.byteLength === 0) return false;
      _supportsBufferField(raw.additionalData, "additionalData");
      const tagLength = raw.tagLength === undefined
        ? 128
        : Number(raw.tagLength);
      if (!Number.isFinite(tagLength)) throw new TypeError("tagLength");
      const tag = Math.trunc(tagLength);
      if (!_AES_GCM_TAG_LENGTHS.has(tag)) return false;
    } else if (name === "AES-CBC") {
      const iv = _supportsBufferField(raw.iv, "iv");
      if (iv === undefined || iv.byteLength !== 16) return false;
    } else if (name === "AES-CTR") {
      const counter = _supportsBufferField(raw.counter, "counter");
      if (counter === undefined || counter.byteLength !== 16) return false;
      if (raw.length === undefined) return false;
      const length = Number(raw.length);
      if (!Number.isFinite(length) || Math.trunc(length) <= 0 ||
          Math.trunc(length) > 128) return false;
    } else if (name === "CHACHA20-POLY1305") {
      const iv = _supportsBufferField(raw.iv, "iv");
      if (iv === undefined || iv.byteLength !== 12) return false;
      _supportsBufferField(raw.additionalData, "additionalData");
      const tagLength = raw.tagLength === undefined
        ? 128
        : Number(raw.tagLength);
      if (!Number.isFinite(tagLength)) return false;
      const tag = Math.trunc(tagLength);
      if (tag < 0 || tag > 255) return false;
      if (tag !== 128) return false;
    } else if (name === "RSA-OAEP") {
      _supportsBufferField(raw.label, "label");
    }
    return true;
  }

  function _supportsValidateSign(name, alg) {
    const raw = alg.raw;
    if (name === "ECDSA") {
      if (raw.hash === undefined) return false;
      const hash = _algorithmName(raw.hash);
      if (!_DIGEST_ALGS.has(hash)) return false;
    } else if (name === "RSA-PSS") {
      if (raw.saltLength === undefined) return false;
      const salt = Number(raw.saltLength);
      if (!Number.isFinite(salt) || Math.trunc(salt) < 0) return false;
    } else if (_MLDSA_ALGS.has(name)) {
      const context = raw.context;
      if (context !== undefined) {
        if (!(context instanceof ArrayBuffer) && !ArrayBuffer.isView(context)) {
          throw new TypeError("ML-DSA context must be a buffer source.");
        }
        if (_toBuf(context).byteLength > 255) return false;
      }
    }
    return true;
  }

  function _supportsValidateGenerate(name, alg) {
    const raw = alg.raw;
    if (name.startsWith("AES-")) {
      if (raw.length === undefined) return false;
      const length = Number(raw.length);
      if (!Number.isFinite(length)) return false;
      const bits = Math.trunc(length);
      if (bits !== 128 && bits !== 192 && bits !== 256) return false;
    } else if (name === "HMAC") {
      if (raw.hash === undefined) return false;
      if (!_DIGEST_ALGS.has(_algorithmName(raw.hash))) return false;
      if (raw.length !== undefined) {
        const length = Number(raw.length);
        if (!Number.isFinite(length) || Math.trunc(length) <= 0) return false;
      }
    } else if (name === "RSASSA-PKCS1-V1_5" || name === "RSA-PSS" ||
               name === "RSA-OAEP") {
      if (raw.publicExponent === undefined) return false;
      const exp = _supportsBufferField(raw.publicExponent, "publicExponent");
      if (raw.hash === undefined) return false;
      if (!_DIGEST_ALGS.has(_algorithmName(raw.hash))) return false;
      if (raw.modulusLength === undefined) return false;
      const modulus = Number(raw.modulusLength);
      if (!Number.isFinite(modulus) || Math.trunc(modulus) <= 0) return false;
      let exponent = 0;
      for (const byte of exp) exponent = exponent * 256 + byte;
      if (exponent !== 3 && exponent !== 65537) return false;
    } else if (name === "ECDSA" || name === "ECDH") {
      if (raw.namedCurve === undefined) return false;
      const curve = _canonicalEcCurve(raw.namedCurve);
      if (curve !== "P-256" && curve !== "P-384" && curve !== "P-521") {
        return false;
      }
    } else if (name === "NODE-ED25519") {
      if (raw.namedCurve !== "NODE-ED25519") return false;
    }
    return true;
  }

  function _supportsValidateImport(name, alg) {
    const raw = alg.raw;
    if (name === "HMAC" || name === "RSASSA-PKCS1-V1_5" ||
        name === "RSA-PSS" || name === "RSA-OAEP") {
      if (raw.hash === undefined) return false;
      if (!_DIGEST_ALGS.has(_algorithmName(raw.hash))) return false;
      if (name === "HMAC" && raw.length !== undefined) {
        const length = Number(raw.length);
        if (!Number.isFinite(length) || Math.trunc(length) <= 0) return false;
      }
    } else if (name === "ECDSA" || name === "ECDH") {
      if (raw.namedCurve === undefined) return false;
      const curve = _canonicalEcCurve(raw.namedCurve);
      if (curve !== "P-256" && curve !== "P-384" && curve !== "P-521") {
        return false;
      }
    } else if (name === "NODE-ED25519") {
      if (raw.namedCurve !== "NODE-ED25519") return false;
    }
    return true;
  }

  function _supportsValidateDeriveBits(name, alg, maybeLength) {
    const raw = alg.raw;
    if (name === "HKDF" || name === "PBKDF2") {
      if (raw.hash === undefined) return false;
      if (!_DIGEST_ALGS.has(_algorithmName(raw.hash))) return false;
      _supportsBufferField(raw.salt, "salt");
      if (raw.salt === undefined) return false;
      if (maybeLength === undefined) return false;
      if (maybeLength % 8 !== 0) return false;
      if (name === "HKDF") {
        if (raw.info === undefined) return false;
        _supportsBufferField(raw.info, "info");
      } else {
        if (raw.iterations === undefined) return false;
        const iterations = Number(raw.iterations);
        if (!Number.isFinite(iterations) || Math.trunc(iterations) <= 0) {
          return false;
        }
      }
      return true;
    }
    if (name === "ECDH" || name === "X25519") {
      const publicKey = raw.public;
      if (!_KEY_SLOTS_APPLY(_KEY_SLOTS_HAS, _KEY_SLOTS, [publicKey])) {
        return false;
      }
      const slots = _keySlots(publicKey);
      if (slots.type !== "public") return false;
      if (_canonicalAlgorithmName(slots.algorithm?.name) !== name) {
        return false;
      }
      if (maybeLength !== undefined) {
        let maxBits = 256;
        if (name === "ECDH") {
          const curve = _canonicalEcCurve(slots.algorithm?.namedCurve);
          maxBits = curve === "P-384" ? 384 : curve === "P-521" ? 528 : 256;
        }
        if (maybeLength > maxBits) return false;
      }
      return true;
    }
    return false;
  }

  function _supportsCheck(op, alg, maybeLength) {
    const name = alg.name;
    if (op === "digest" && !_XOF_ALGS.has(name)) {
      return _DIGEST_ALGS.has(name) || _MODERN_DIGEST_ALGS.has(name);
    }
    if (op === "digest" && _XOF_ALGS.has(name)) {
      if (typeof alg.raw === "string") return false;
      const raw = alg.raw;
      if (raw.outputLength === undefined) return false;
      const normalize = (value, maximum) => {
        const n = Number(value);
        const integer = Math.trunc(n);
        if (!Number.isFinite(integer) || integer < 0 ||
            integer > maximum) throw new TypeError("out of range");
        return integer;
      };
      if (name.startsWith("TURBOSHAKE")) {
        const domain = normalize(
          raw.domainSeparation === undefined ? 0x1f : raw.domainSeparation, 255);
        const bits = normalize(raw.outputLength, 0xffffffff);
        if (bits <= 0 || bits % 8 !== 0) return false;
        if (domain < 1 || domain > 0x7f) return false;
        return domain === 0x1f;
      }
      const bits = normalize(raw.outputLength, 0xffffffff);
      if (bits % 8 !== 0) return false;
      if (raw.functionName !== undefined) {
        const fn = _supportsBufferField(raw.functionName, "functionName");
        if (fn.byteLength !== 0) return false;
      }
      if (raw.customization !== undefined) {
        const cust = _supportsBufferField(
          raw.customization, "customization");
        if (cust.byteLength !== 0) return false;
      }
      return true;
    }
    if (!_SUPPORTS_ALL.has(name)) return false;
    switch (op) {
      case "encrypt":
      case "decrypt":
        return _SUPPORTS_ENCRYPT.has(name) &&
          _supportsValidateEncrypt(name, alg);
      case "sign":
        return _SUPPORTS_SIGN.has(name) &&
          _supportsValidateSign(name, alg);
      case "verify":
        return _SUPPORTS_VERIFY.has(name) &&
          _supportsValidateSign(name, alg);
      case "digest": {
        if (_XOF_ALGS.has(name)) {
          if (typeof alg.raw === "string") return false;
          const raw = alg.raw;
          if (raw.outputLength === undefined) return false;
          const normalize = (value, maximum) => {
            const n = Number(value);
            const integer = Math.trunc(n);
            if (!Number.isFinite(integer) || integer < 0 ||
                integer > maximum) throw new TypeError("out of range");
            return integer;
          };
          if (name.startsWith("TURBOSHAKE")) {
            const domain = normalize(
              raw.domainSeparation === undefined
                ? 0x1f
                : raw.domainSeparation,
              255);
            const bits = normalize(raw.outputLength, 0xffffffff);
            if (bits <= 0 || bits % 8 !== 0) return false;
            if (domain < 1 || domain > 0x7f) return false;
            return domain === 0x1f;
          }
          const bits = normalize(raw.outputLength, 0xffffffff);
          if (bits % 8 !== 0) return false;
          if (raw.functionName !== undefined) {
            const fn = _supportsBufferField(raw.functionName, "functionName");
            if (fn.byteLength !== 0) return false;
          }
          if (raw.customization !== undefined) {
            const cust = _supportsBufferField(
              raw.customization, "customization");
            if (cust.byteLength !== 0) return false;
          }
          return true;
        }
        return _DIGEST_ALGS.has(name) ||
          _MODERN_DIGEST_ALGS.has(name);
      }
      case "generateKey":
        if (name === "PBKDF2" || name === "HKDF" || name === "RSA-RAW") {
          return false;
        }
        return _supportsValidateGenerate(name, alg);
      case "deriveKey":
        return false;
      case "deriveBits":
        if (!_SUPPORTS_DERIVE_BITS.has(name)) return false;
        return _supportsValidateDeriveBits(name, alg, maybeLength);
      case "importKey":
        return _supportsValidateImport(name, alg);
      case "exportKey":
        return _SUPPORTS_EXPORT.has(name);
      case "wrapKey":
      case "unwrapKey":
        if (name === "AES-KW") return true;
        if (!_SUPPORTS_ENCRYPT.has(name)) return false;
        return _supportsValidateEncrypt(name, alg);
      case "encapsulateKey":
      case "encapsulateBits":
      case "decapsulateKey":
      case "decapsulateBits":
        return _MODERN_KEM_ALGS.has(name);
      case "getPublicKey":
        return _SUPPORTS_GET_PUBLIC_KEY.has(name);
      default:
        return false;
    }
  }

  function _supportsStageLength(value) {
    if (!Number.isFinite(value) || value < 0 || value > 0xffffffff ||
        value !== Math.floor(value)) {
      throw new TypeError("length must be an unsigned long integer.");
    }
    return value;
  }

  function _supports(operation, algorithmValue, thirdValue, argc) {
    let maybeLength;
    if (argc >= 3 && typeof thirdValue === "number") {
      maybeLength = _supportsStageLength(thirdValue);
    }
    try {
    if (typeof operation !== "string") operation = String(operation);
    if (!_SUPPORTS_OPERATIONS.has(operation)) return false;
    if (algorithmValue === undefined || algorithmValue === null) return false;
    const algorithm = _supportsAlgorithm(algorithmValue);
    let additional;
    if (argc >= 3 && typeof thirdValue !== "number" &&
        thirdValue !== undefined && thirdValue !== null) {
      additional = _supportsAlgorithm(thirdValue);
    }
    if (additional !== undefined) {
      if (operation === "deriveKey") {
        if (!_supportsCheck("importKey", additional, undefined)) return false;
        let derivedLength;
        if (additional.name === "CHACHA20-POLY1305") {
          derivedLength = 256;
        } else if (additional.name.startsWith("AES-")) {
          const raw = additional.raw;
          const length = Number(raw.length);
          if (!Number.isFinite(length)) return false;
          const bits = Math.trunc(length);
          if (bits !== 128 && bits !== 192 && bits !== 256) return false;
          derivedLength = bits;
        } else if (additional.name === "HMAC") {
          const raw = additional.raw;
          if (raw.hash === undefined) return false;
          if (!_DIGEST_ALGS.has(_algorithmName(raw.hash))) return false;
          if (raw.length !== undefined) {
            const length = Number(raw.length);
            if (!Number.isFinite(length) || Math.trunc(length) <= 0) {
              return false;
            }
            derivedLength = Math.trunc(length);
          } else {
            const hash = _algorithmName(raw.hash);
            derivedLength = hash === "SHA-384" || hash === "SHA-512" ? 1024 : 512;
          }
        } else if (additional.name === "HKDF" ||
                   additional.name === "PBKDF2") {
          derivedLength = undefined;
        } else {
          return false;
        }
        return _supportsCheck("deriveBits", algorithm, derivedLength);
      }
      if (operation === "wrapKey") {
        if (!_supportsCheck("exportKey", additional, undefined)) return false;
        return _supportsCheck("wrapKey", algorithm, undefined);
      }
      if (operation === "unwrapKey" || operation === "encapsulateKey" ||
          operation === "decapsulateKey") {
        if (!_supportsCheck("importKey", additional, undefined)) return false;
        if (operation === "encapsulateKey" || operation === "decapsulateKey") {
          const allowed = ["AES-CTR", "AES-CBC", "AES-GCM", "AES-KW",
            "HMAC", "HKDF", "PBKDF2"];
          if (_modern) allowed.push("CHACHA20-POLY1305");
          if (!allowed.includes(additional.name)) return false;
          if (additional.name === "HMAC" &&
              additional.raw.length !== undefined) {
            const length = Number(additional.raw.length);
            if (!Number.isFinite(length)) return false;
            const bits = Math.trunc(length);
            if (bits <= 248 || bits > 256) return false;
          }
        }
        return _supportsCheck(operation, algorithm, undefined);
      }
      return _supportsCheck(operation, algorithm, maybeLength);
    }
    return _supportsCheck(operation, algorithm, maybeLength);
    } catch {
      return false;
    }
  }

  class SubtleCrypto {
    get [Symbol.toStringTag]() { return "SubtleCrypto"; }

    async digest(algorithm, data) {
      // Web IDL's union conversion: an omitted argument is not a
      // `string or HashAlgorithm`, while an explicit undefined or null cannot
      // initialize the dictionary, and workerd names the cases differently.
      if (arguments.length === 0) {
        throw new TypeError(
          "Failed to execute 'digest' on 'SubtleCrypto': parameter 1 is not " +
            "of type 'string or HashAlgorithm'.",
        );
      }
      if (algorithm === undefined || algorithm === null) {
        throw new TypeError(
          "Cannot initialize HashAlgorithm with required members from an " +
            "undefined or null value.",
        );
      }
      const name = _algorithmName(algorithm);
      if (_XOF_ALGS.has(name)) {
        const display = _XOF_ALGS.get(name);
        if (typeof algorithm === "string") {
          throw new TypeError(
            `${display} requires an algorithm dictionary with outputLength.`);
        }
        const normalize = (value, maximum, field) => {
          const n = Number(value);
          const integer = Math.trunc(n);
          if (!Number.isFinite(integer) || integer < 0 ||
              integer > maximum) {
            throw new TypeError(
              `${field} is outside the supported integer range.`);
          }
          return integer;
        };
        const isTurbo = name.startsWith("TURBOSHAKE");
        let outputBits, domain;
        if (isTurbo) {
          domain = normalize(
            algorithm.domainSeparation === undefined
              ? 0x1f
              : algorithm.domainSeparation,
            255, "domainSeparation");
          outputBits = normalize(
            algorithm.outputLength, 0xffffffff, "outputLength");
          if (outputBits <= 0 || outputBits % 8 !== 0) {
            throw _operationError(
              `${display} outputLength must be a positive multiple of 8 bits.`);
          }
          if (domain < 1 || domain > 0x7f) {
            throw _operationError(
              `${display} domainSeparation must be between 1 and 127.`);
          }
          if (domain !== 0x1f) {
            throw _notSupported(
              `${display} only supports domainSeparation 31.`);
          }
        } else {
          outputBits = normalize(
            algorithm.outputLength, 0xffffffff, "outputLength");
          if (outputBits % 8 !== 0) {
            throw _notSupported(
              `${display} outputLength must be a multiple of 8 bits.`);
          }
          const cshakeBuffer = (value, field) => {
            if (!(value instanceof ArrayBuffer) && !ArrayBuffer.isView(value)) {
              throw new TypeError(
                `Incorrect type for the '${field}' field on 'CShakeParams': ` +
                  "the provided value is not of type 'BufferSource'.");
            }
            return _toBuf(value);
          };
          if (algorithm.functionName !== undefined) {
            const fn = cshakeBuffer(algorithm.functionName, "functionName");
            if (fn.byteLength !== 0) {
              throw _notSupported(
                `${display} only supports an empty functionName.`);
            }
          }
          if (algorithm.customization !== undefined) {
            const customization = cshakeBuffer(
              algorithm.customization, "customization");
            if (customization.byteLength !== 0) {
              throw _notSupported(
                `${display} only supports an empty customization.`);
            }
          }
        }
        const dataBytes = _toBuf(
          _requireBufferSource("digest", 2, data));
        const out = _xofDigest(name, outputBits / 8, dataBytes);
        // The host op returns a view over the charged backing store; expose
        // that buffer without allocating a second copy of a large XOF output.
        return out.buffer;
      }
      if (!_DIGEST_ALGS.has(name) && !_MODERN_DIGEST_ALGS.has(name)) {
        throw _notSupported(
          "Unrecognized or unimplemented digest algorithm requested.");
      }
      const out = _digest(
        name, _toBuf(_requireBufferSource("digest", 2, data)));
      return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
    }

    async importKey(format, keyData, algorithm, extractable, usages) {
      // Web IDL converts `keyData` (parameter 2) before the algorithm
      // (parameter 3). A buffer-based format needs a BufferSource, `jwk`
      // needs a JsonWebKey; workerd words each case.
      const isBuffer =
        keyData instanceof ArrayBuffer || ArrayBuffer.isView(keyData);
      if (keyData === undefined || keyData === null) {
        throw new TypeError(
          "Cannot initialize JsonWebKey with required members from an " +
            "undefined or null value.",
        );
      }
      if (!isBuffer && typeof keyData !== "object") {
        throw _argumentTypeError(
          "importKey", 2, "BufferSource or JsonWebKey");
      }
      if (!isBuffer && format !== "jwk") {
        throw new TypeError(
          "Import data provided for buffer-based import formats must be a " +
            "buffer source.",
        );
      }
      // Web IDL coerces the JsonWebKey fields before the call runs. `key_ops`
      // is an array of strings; a non-array is a TypeError and entries are
      // stringified. `use` and `alg` are DOMStrings, so a Symbol throws
      // ToString's TypeError; `oth` is an array of dictionaries (#399).
      let jwkKeyOps, jwkUse, jwkAlg;
      if (format === "jwk" && typeof keyData === "object") {
        if (keyData.use !== undefined) jwkUse = `${keyData.use}`;
        if (keyData.key_ops !== undefined) {
          if (!Array.isArray(keyData.key_ops)) {
            throw new TypeError(
              "Incorrect type for the 'key_ops' field on 'JsonWebKey': the " +
                "provided value is not of type 'Array'.");
          }
          // Template interpolation performs Web IDL's ToString, which rejects
          // a Symbol rather than rendering it like String() does.
          jwkKeyOps = keyData.key_ops.map((op) => `${op}`);
        }
        if (keyData.alg !== undefined) jwkAlg = `${keyData.alg}`;
        if (keyData.oth !== undefined && !Array.isArray(keyData.oth)) {
          throw new TypeError(
            "Incorrect type for the 'oth' field on 'JsonWebKey': the " +
              "provided value is not of type 'Array'.");
        }
      }
      _requireAlgorithm(algorithm, "ImportKeyAlgorithm");
      const name = _algorithmName(algorithm);
      const requested = _requireUsages("importKey", 5, usages);
      const modernFormats = ["raw-public", "raw-seed", "raw-secret"];
      if (modernFormats.includes(String(format)) && !_modern) {
        throw _notSupported(
          `Key format "${format}" requires the webcrypto_modern_algorithms flag.`);
      }
      const allowedFormats = ["raw", "spki", "pkcs8", "jwk"];
      if (_modern) allowedFormats.push(...modernFormats);
      if (!allowedFormats.includes(String(format))) {
        throw _notSupported(`Unrecognized key import format "${format}".`);
      }
      if (format === "jwk" && keyData?.ext === false && extractable) {
        const reported = _requestedAlgorithmName(algorithm);
        throw new DOMException(
          `JWK ext field for "${reported}" is set to false but ` +
            "extractable is true",
          "DataError");
      }
      let ecCurve;
      if (name === "ECDSA" || name === "ECDH") {
        if (algorithm?.namedCurve === undefined) {
          throw new TypeError('Missing field "namedCurve" in "algorithm".');
        }
        ecCurve = _canonicalEcCurve(algorithm.namedCurve);
        if (ecCurve === undefined) {
          throw _notSupported(
            'Unrecognized or unimplemented EC curve "' +
              String(algorithm.namedCurve) + '" requested.');
        }
      }
      // Every import answer goes through this: the usages are validated
      // against the algorithm and the key's type right where the key is
      // built, so no branch can return a key with a usage it cannot honour.
      const make = (type, algorithmDict, extractableValue, material) =>
        _makeKey(
          type, algorithmDict, extractableValue,
          _checkedUsages(name, type, requested, "import"), material,
        );
      // ChaCha20-Poly1305 is a modern secret algorithm (flag-gated): it
      // imports only raw-secret and JWK (`oct`, `alg: C20P`), never `raw`.
      if (name === "CHACHA20-POLY1305") {
        const keyUsages = _checkedUsages(
          name, "secret", requested, "import");
        if (format === "raw-secret") {
          const raw = _toBuf(keyData).slice();
          if (raw.byteLength !== 32) {
            throw new DOMException(
              "ChaCha20-Poly1305 key must be 256 bits.", "DataError");
          }
          return _makeKey(
            "secret", { name: _CHACHA_NAME }, extractable, keyUsages,
            { bytes: raw });
        }
        if (format === "jwk") {
          if (keyData?.kty !== "oct") {
            throw new DOMException(
              "ChaCha20-Poly1305 JWK kty must be oct.", "DataError");
          }
          if (keyData?.alg !== undefined && keyData.alg !== "C20P") {
            throw new DOMException(
              "ChaCha20-Poly1305 JWK alg must be C20P.", "DataError");
          }
          if (keyData?.use !== undefined &&
              (keyUsages.length === 0 || keyData.use !== "enc")) {
            throw new DOMException(
              'ChaCha20-Poly1305 JWK must have a use of "enc".',
              "DataError");
          }
          if (keyData?.key_ops !== undefined) {
            if (!Array.isArray(keyData.key_ops)) {
              throw new DOMException(
                "ChaCha20-Poly1305 JWK key_ops must be an array.",
                "DataError");
            }
            const ops = keyData.key_ops.map((op) => String(op));
            const sorted = [...ops].sort();
            if (sorted.some((op, index) =>
              index > 0 && op === sorted[index - 1])) {
              throw new DOMException(
                "ChaCha20-Poly1305 JWK key_ops contains duplicates.",
                "DataError");
            }
            for (const usage of keyUsages) {
              if (!sorted.includes(usage)) {
                throw new DOMException(
                  `ChaCha20-Poly1305 JWK key_ops does not contain ${usage}.`,
                  "DataError");
              }
            }
          }
          if (keyData?.k === undefined || keyData?.k === null) {
            throw new DOMException(
              "ChaCha20-Poly1305 JWK requires a base64url key.",
              "DataError");
          }
          let raw;
          try {
            raw = _b64urlDecode(keyData.k);
          } catch {
            throw new DOMException(
              "ChaCha20-Poly1305 JWK requires a base64url key.",
              "DataError");
          }
          if (raw.byteLength !== 32) {
            throw new DOMException(
              "ChaCha20-Poly1305 JWK key must be 256 bits.", "DataError");
          }
          return _makeKey(
            "secret", { name: _CHACHA_NAME }, extractable, keyUsages,
            { bytes: raw });
        }
        throw _notSupported(`Unrecognized key import format "${format}".`);
      }
      // ML-KEM, ML-DSA and MLKEM768-X25519 accept the modern key formats.
      if (_MODERN_KEM_ALGS.has(name) || _MLDSA_ALGS.has(name)) {
        const isJwk = format === "jwk";
        const hybrid = name === _HYBRID_KEM;
        if (hybrid && format !== "raw-public" && format !== "raw-seed" &&
            !isJwk) {
          throw _notSupported(
            `Unsupported import format "${format}" for MLKEM768-X25519.`);
        }
        let visibility;
        if (format === "raw-public" || format === "spki") visibility = "public";
        else if (format === "raw-seed" || format === "pkcs8") visibility = "private";
        else if (isJwk) {
          visibility = keyData?.priv !== undefined && keyData?.priv !== null
            ? "private"
            : "public";
        } else {
          const kind = hybrid
            ? name
            : _MLDSA_ALGS.has(name) ? "ML-DSA" : "ML-KEM";
          throw _notSupported(
            `Unsupported import format "${format}" for ${kind}.`);
        }
        const keyUsages = _checkedUsages(
          name, visibility, requested, "import");
        const imported = _extraDom("modern-key-import", {
          algorithm: name,
          format: String(format),
          key: isJwk ? keyData : Array.from(_toBuf(keyData)),
          usages: keyUsages,
          extractable: Boolean(extractable),
        });
        const publicBytes = Uint8Array.from(imported.publicKey);
        const seed = imported.seed === null || imported.seed === undefined
          ? null
          : Uint8Array.from(imported.seed);
        const info = _KEM_SIZES[name];
        const modernKind = _HYBRID_KEM === name
          ? "hybrid-kem"
          : _MLKEM_ALGS.has(name) ? "ml-kem" : "ml-dsa";
        return _makeKey(
          imported.type, { name }, extractable, keyUsages,
          {
            bytes: publicBytes,
            seed,
            keyType: modernKind,
            modern: true,
            publicKeyLength: info?.publicKey ?? publicBytes.byteLength,
          },
        );
      }
      if ((format === "raw" ||
           (_modern && format === "raw-secret")) &&
          (name === "HKDF" || name === "PBKDF2")) {
        // An unusable usage is reported before the extractability rule; a
        // valid one then hits it, because the spec makes KDF secrets
        // non-extractable so the password material cannot come back out.
        const keyUsages = _checkedUsages(
          name, "secret", requested, "import", true);
        if (extractable) {
          throw new DOMException(
            name + " key cannot be extractable.", "SyntaxError");
        }
        if (keyUsages.length === 0) {
          throw new DOMException(
            "Secret/private CryptoKeys must have at least one usage.",
            "SyntaxError",
          );
        }
        return _makeKey(
          "secret", { name }, false, keyUsages,
          { bytes: _toBuf(keyData).slice() },
        );
      }
      if ((format === "raw" || (_modern && format === "raw-secret")) &&
          _SECRET_KEY_ALGS.has(name) && name !== "CHACHA20-POLY1305") {
        let hmacHash;
        if (name === "HMAC") {
          _checkedUsages(name, "secret", requested, "import");
          // Workerd checks that hash is present before reading the key, but
          // resolves the digest after validating its length.
          hmacHash = _hashFieldName(algorithm?.hash, "algorithm");
        }
        const raw = _toBuf(keyData).slice();
        const length = name === "HMAC"
          ? _hmacKeyLength(raw, algorithm)
          : raw.byteLength * 8;
        if (name === "HMAC") {
          hmacHash = _hashField(algorithm?.hash, "algorithm");
        }
        const normalized = name === "HMAC"
          ? { name, hash: { name: hmacHash }, length }
          : { name, length };
        return make(
          "secret", normalized, extractable, { bytes: raw },
        );
      }
      // A symmetric key's JWK is `{"kty":"oct","k":...}`. `k` carries the
      // bytes, so the import is the raw arm above once decoded; a missing or
      // non-oct `kty` is not a symmetric key at all.
      if (format === "jwk" && _SECRET_KEY_ALGS.has(name) &&
          name !== "CHACHA20-POLY1305") {
        let hmacHash;
        if (name === "HMAC") {
          _checkedUsages(name, "secret", requested, "import");
          hmacHash = _hashFieldName(algorithm?.hash, "algorithm");
        }
        if (keyData?.kty !== undefined && keyData.kty !== "oct") {
          throw _notSupported("unsupported JWK kty: " + keyData.kty);
        }
        let raw;
        try {
          raw = _b64urlDecode(keyData?.k ?? "");
        } catch {
          throw new DOMException("Invalid JWK oct key", "DataError");
        }
        if (name !== "HMAC" && raw.byteLength === 0) {
          throw new DOMException("Invalid JWK oct key", "DataError");
        }
        // AES keys are 128, 192, or 256 bits: any other length has no
        // algorithm to run (W3C WebCrypto). HMAC keys stay unrestricted.
        if (name !== "HMAC" &&
            raw.byteLength !== 16 && raw.byteLength !== 24 && raw.byteLength !== 32) {
          throw new DOMException("Invalid JWK oct key length", "DataError");
        }
        // A present `use` must name this key's operation class: a `sig`
        // JWK is not an AES key that can encrypt (W3C WebCrypto).
        // HMAC keys carry no such restriction here.
        if (name !== "HMAC" && keyData?.use !== undefined && keyData.use !== "enc") {
          throw new DOMException("JWK use mismatch: " + keyData.use, "DataError");
        }
        // `ext: false` marks a non-extractable key: importing it as
        // extractable would mint an exportable key the JWK forbids. Absent
        // `ext` carries no such promise, so only an explicit `false`
        // conflicts.
        if (keyData?.ext === false && extractable) {
          throw new DOMException(
            "JWK ext false conflicts with extractable true", "DataError");
        }
        // A present `alg` must name this algorithm: an `A128KW` JWK is not
        // an AES-GCM key that can encrypt. `_secretJwkAlg` is the same
        // table export uses, so an absent `alg` stays valid and a matching
        // one imports; anything else (including an `alg` for a length with
        // no JOSE name) is a mismatch.
        if (keyData?.alg !== undefined) {
          let expected;
          if (name === "HMAC") {
            if (!hmacHash.startsWith("SHA-")) {
              throw _notSupported(
                "Unrecognized or unimplemented hash algorithm requested" +
                  keyData.alg);
            }
            expected = `HS${hmacHash.slice(4)}`;
          } else {
            expected = _secretJwkAlg(
              name, raw, _hashName(algorithm?.hash));
          }
          if (keyData.alg !== expected) {
            if (name === "HMAC") {
              throw new DOMException(
                'HMAC "jwk" key import specifies "alg" that is incompatible ' +
                  'with the hash name (encountered "' + keyData.alg +
                  '", expected "' + expected + '").',
                "DataError");
            }
            throw new DOMException(
              "JWK alg mismatch: " + keyData.alg, "DataError");
          }
        }
        const length = name === "HMAC"
          ? _hmacKeyLength(raw, algorithm)
          : raw.byteLength * 8;
        if (name === "HMAC") {
          hmacHash = _hashField(algorithm?.hash, "algorithm");
        }
        const normalized = name === "HMAC"
          ? { name, hash: { name: hmacHash }, length }
          : { name, length };
        return make(
          "secret", normalized, extractable, { bytes: raw },
        );
      }
      // An EC public key's `raw` form is its SEC1 point, uncompressed or
      // compressed. Like the Secure Curves arm below, it is checked before
      // the asymmetric block, which would read the point as a DER document
      // and can only report a parse failure for it.
      if (format === "raw" && (name === "ECDH" || name === "ECDSA")) {
        const imported = _extra("asym-key-import", {
          key: Array.from(_toBuf(keyData)),
          format: "raw",
          type: "ec",
          namedCurve: ecCurve,
          visibility: "public",
          passphrase: null,
        });
        return make(
          "public",
          _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
          extractable,
          {
            bytes: Uint8Array.from(imported.der),
            keyType: imported.keyType,
            details: imported.details,
          },
        );
      }
      // A Secure Curves public key has a `raw` form: the 32-byte point on
      // its own. It is checked before the asymmetric block below, because
      // that block reads `raw` bytes as a DER document and can only report a
      // parse failure for them.
      if (format === "raw" && _OKP_CURVES[name] !== undefined) {
        const imported = _extra("asym-key-import", {
          key: Array.from(_toBuf(keyData)),
          format: "raw",
          type: _OKP_CURVES[name],
          visibility: "public",
          passphrase: null,
        });
        return make(
          "public",
          _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
          extractable,
          {
            bytes: Uint8Array.from(imported.der),
            keyType: imported.keyType,
            details: imported.details,
          },
        );
      }
      // Classic asymmetric JWKs coerce their string members as Web IDL does
      // and validate `alg` against the requested key below, in workerd's
      // order. Other families keep the strict type check.
      if (format === "jwk" && keyData?.alg !== undefined &&
          typeof keyData.alg !== "string" && !_ASYM_ALGS.has(name)) {
        throw new DOMException(
          `Unrecognized or unimplemented algorithm "${String(keyData.alg)}"`,
          "NotSupportedError",
        );
      }
      // Asymmetric keys go through the same host import node:crypto uses, so
      // the CryptoKey carries the key type and details beside its bytes.
      // KeyObject.from() then sees a real asymmetric key rather than opaque
      // material, and the key is validated at import instead of at first use.
      if (
        (format === "spki" || format === "pkcs8" ||
          format === "jwk") &&
        _ASYM_ALGS.has(name)
      ) {
        const jwk = format === "jwk";
        const visibility =
          format === "pkcs8" || (jwk && keyData?.d !== undefined)
            ? "private"
            : "public";
        const isRsa = name === "RSASSA-PKCS1-V1_5" ||
          name === "RSA-PSS" || name === "RSA-OAEP";
        // Workerd's importRsa reads `algorithm.hash` before the shared
        // import validation and key parsing (#399).
        const rsaHash = isRsa
          ? _hashField(algorithm?.hash, "algorithm")
          : undefined;
        // Key usages are validated before JWK key material, but after a DER
        // key parses; a private key may still arrive with an empty usage
        // list, whose refusal is checked after the key imports.
        let checkedUsages;
        if (jwk) {
          checkedUsages = _checkedUsages(
            name, visibility, requested, "import", true);
          const expectedUse = name === "RSA-OAEP" ||
              name === "ECDH" || name === "X25519"
            ? "enc"
            : "sig";
          // Workerd's importAsymmetricForWebCrypto check order (#399):
          // private multi-prime rejection, `use` against requested usages,
          // then `key_ops` (duplicates, `use`/value consistency, coverage),
          // then the family's kty/crv/alg rules, then the key material.
          if (visibility === "private" && keyData?.oth !== undefined) {
            throw new DOMException(
              "Multi-prime private keys not supported.", "NotSupportedError");
          }
          if (checkedUsages.length > 0 && jwkUse !== undefined &&
              jwkUse !== expectedUse) {
            throw new DOMException(
              'Asymmetric "jwk" key import with usages requires a JSON Web ' +
                'Key with Public Key Use parameter "use" ' +
                `("${jwkUse}") equal to "sig".`,
              "DataError");
          }
          if (jwkKeyOps !== undefined) {
            const ops = jwkKeyOps;
            const sortedOps = [...ops].sort();
            if (sortedOps.some((op, index) =>
              index > 0 && op === sortedOps[index - 1])) {
              throw new DOMException(
                'A JSON Web Key\'s Key Operations parameter ("key_ops") ' +
                  "must not contain duplicates.",
                "DataError");
            }
            if (jwkUse !== undefined) {
              if (jwkUse !== expectedUse) {
                throw new DOMException(
                  'Asymmetric "jwk" import requires a JSON Web Key with ' +
                    `Public Key Use "use" ("${jwkUse}") equal to ` +
                    `"${expectedUse}".`,
                  "DataError");
              }
              const reported = _reportedAlgorithmName(name);
              const allowOps = name === "RSA-OAEP"
                ? ["encrypt", "wrapKey"]
                : (name === "ECDH" || name === "X25519")
                  ? ["unused", "unused"]
                  : ["sign", "verify"];
              for (const op of ops) {
                if (name === "ECDH" || name === "X25519") {
                  throw new DOMException(
                    "A JSON Web Key should have either a Public Key Use " +
                      'parameter ("use") or a Key Operations parameter ' +
                      '("key_ops"); otherwise, the parameters must be ' +
                      "consistent with each other. For public " + reported +
                      " keys, there are no valid usages,so keys with a " +
                      'non-empty "key_ops" parameter are not allowed.',
                    "DataError");
                }
                if (op !== allowOps[0] && op !== allowOps[1]) {
                  throw new DOMException(
                    "A JSON Web Key should have either a Public Key Use " +
                      'parameter ("use") or a Key Operations parameter ' +
                      '("key_ops"); otherwise, the parameters must be ' +
                      `consistent with each other. A Public Key Use for ` +
                      `${reported} would allow a Key Operations array with ` +
                      `only "${allowOps[0]}" and/or "${allowOps[1]}" values ` +
                      `(not "${op}").`,
                    "DataError");
                }
              }
            }
            for (const usage of checkedUsages) {
              if (!ops.includes(usage)) {
                throw new DOMException(
                  "All specified key usages must be present in the JSON Web " +
                    "Key's Key Operations parameter (\"key_ops\").",
                  "DataError");
              }
            }
          }
        }
        let jwkData = keyData;
        if (jwk && (name === "ECDSA" || name === "ECDH")) {
          if (keyData?.kty !== "EC") {
            throw new DOMException(
              'Elliptic curve "jwk" key import requires a JSON Web Key with ' +
                `Key Type parameter "kty" ("${keyData?.kty}") equal to "EC".`,
              "DataError");
          }
          if (name === "ECDSA" && jwkAlg !== undefined) {
            const algCurve = {
              ES256: "P-256", ES384: "P-384", ES512: "P-521",
            }[jwkAlg];
            if (algCurve === undefined) {
              throw new DOMException(
                `Unrecognized or unimplemented algorithm "${jwkAlg}" ` +
                  "listed in JSON Web Key Algorithm parameter.",
                "NotSupportedError");
            }
            if (algCurve !== ecCurve) {
              throw new DOMException(
                `JSON Web Key Algorithm parameter "alg" ("${jwkAlg}") ` +
                  "does not match requested curve.",
                "DataError");
            }
          }
          jwkData = { ...keyData, crv: ecCurve };
        }
        if (jwk && (name === "X25519" || _ED25519_ALGS.has(name))) {
          const curveName = name === "X25519" ? "X25519" : "Ed25519";
          if (keyData?.kty !== "OKP") {
            throw new DOMException(
              `${curveName} "jwk" key imports requires a JSON Web Key with ` +
                `Key Type parameter "kty" ("${keyData?.kty}") equal to ` +
                '"OKP".',
              "DataError");
          }
          if (keyData?.crv === undefined) {
            throw new DOMException(
              `Missing field "crv" for ${curveName} key.`, "DataError");
          }
          if (String(keyData.crv) !== curveName) {
            throw new DOMException(
              `Only ${curveName} is supported but "${keyData.crv}" was ` +
                "requested.",
              "DataError");
          }
          if (name !== "X25519" && jwkAlg !== undefined) {
            if (jwkAlg !== "Ed25519" && jwkAlg !== "EdDSA") {
              throw new DOMException(
                `JSON Web Key Algorithm parameter "alg" ("${jwkAlg}") ` +
                  "does not match requested Ed25519 curve.",
                "DataError");
            }
          }
        }
        if (jwk && isRsa) {
          if (keyData?.kty !== "RSA") {
            throw new DOMException(
              'RSASSA-PKCS1-v1_5 "jwk" key import requires a JSON Web Key ' +
                `with Key Type parameter "kty" ("${keyData?.kty}") equal ` +
                'to "RSA".',
              "DataError");
          }
          if (jwkAlg !== undefined) {
            const algHash = {
              RS1: "SHA-1", RS256: "SHA-256",
              RS384: "SHA-384", RS512: "SHA-512",
              PS1: "SHA-1", PS256: "SHA-256",
              PS384: "SHA-384", PS512: "SHA-512",
              "RSA-OAEP": "SHA-1",
              "RSA-OAEP-256": "SHA-256",
              "RSA-OAEP-384": "SHA-384",
              "RSA-OAEP-512": "SHA-512",
            }[jwkAlg];
            if (algHash === undefined) {
              throw new DOMException(
                `Unrecognized or unimplemented algorithm "${jwkAlg}" ` +
                  "listed in JSON Web Key Algorithm parameter.",
                "NotSupportedError");
            }
            if (algHash !== rsaHash) {
              throw new DOMException(
                `JSON Web Key Algorithm parameter "alg" ("${jwkAlg}") ` +
                  `does not match requested hash algorithm "${jwkAlg}".`,
                "DataError");
            }
          }
        }
        let imported;
        try {
          imported = _extra("asym-key-import", {
            key: jwk ? jwkData : Array.from(_toBuf(keyData)),
            format: jwk ? "jwk" : "der",
            type: jwk ? null : format,
            visibility,
            passphrase: null,
            webcrypto: true,
          });
        } catch (error) {
          let message = String(error?.message ?? error).replace(/^crypto: /, "");
          let errorName = "DataError";
          if (isRsa &&
              (message.startsWith(
                "The modulus length must be a multiple of 8 and between 256 " +
                  "and 16k, but ") ||
                message.startsWith("Imported RSA key has invalid publicExponent ") ||
                message ===
                  'The "publicExponent" must be either 3 or 65537, but got ' +
                    "a number larger than 2^32.")) {
            errorName = "OperationError";
          }
          if (format === "jwk") {
            if (name === "ECDSA" || name === "ECDH") {
              if (message.includes("JWK public point")) {
                const fieldBytes = ecCurve === "P-384"
                  ? 48
                  : ecCurve === "P-521" ? 66 : 32;
                let coordinateTooLarge = false;
                for (const coord of [keyData?.x, keyData?.y]) {
                  try {
                    const bytes = _b64urlDecode(coord);
                    let first = 0;
                    while (first < bytes.byteLength &&
                           bytes[first] === 0) first++;
                    if (bytes.byteLength - first > fieldBytes) {
                      coordinateTooLarge = true;
                    }
                  } catch {}
                }
                message = coordinateTooLarge
                  ? 'Invalid EC key; public key coordinates "x" and "y" are ' +
                    "invalid."
                  : 'Invalid EC key; public key coordinates "x" and "y" are ' +
                    "invalid: Point is not on curve..";
              } else if (message.includes("JWK private scalar")) {
                message =
                  'Invalid EC key; private key component "d" is invalid.';
              } else if (message.includes("inconsistent with its public point")) {
                message = "Invalid EC key in JSON Web Key.";
              } else if (message.includes("missing x") ||
                         message.includes("invalid JWK x")) {
                message =
                  'Invalid EC key in JSON Web Key; missing "x".';
              } else if (message.includes("missing y") ||
                         message.includes("invalid JWK y")) {
                message =
                  'Invalid EC key in JSON Web Key; missing "y".';
              } else if (message.includes("missing d") ||
                         message.includes("invalid JWK d")) {
                message =
                  "Invalid EC key in JSON Web Key; missing or invalid " +
                  'private key component ("d").';
              }
            } else if (name === "X25519" || name === "ED25519" ||
                       name === "NODE-ED25519") {
              if (message.includes("public key must be 32 bytes")) {
                let length = "?";
                try {
                  length = _b64urlDecode(keyData?.x ?? "").byteLength;
                } catch {}
                message = `Invalid length ${length} for public key`;
              } else if (message.includes("private key must be 32 bytes")) {
                let length = "?";
                try {
                  length = _b64urlDecode(keyData?.d ?? "").byteLength;
                } catch {}
                message = `Invalid length ${length} for private key`;
              } else if (message.includes("not implemented for this key type")) {
                message =
                  `Only X25519 is supported but "${keyData?.crv}" was requested.`;
              } else if (message.includes("invalid Ed25519 JWK public key")) {
                message = "Invalid Ed25519 public key";
              } else if (message.includes("JWK missing x") ||
                         message.includes("JWK invalid x")) {
                message = `Invalid ${name === "X25519" ? "X25519" : "Ed25519"} ` +
                  'key in JSON WebKey; missing or invalid public key ' +
                  'component ("x").';
              } else if (message.includes("JWK missing d") ||
                         message.includes("JWK invalid d")) {
                message = `Invalid ${name === "X25519" ? "X25519" : "Ed25519"} ` +
                  "key in JSON Web Key; missing or invalid private key " +
                  'component ("d").';
              }
            }
          }
          if (format === "spki" || format === "pkcs8") {
            if (message.includes("Failed to parse private key")) {
              message = format === "spki"
                ? "Invalid SPKI input."
                : "Invalid PKCS8 input.";
            }
          }
          throw new DOMException(message, errorName);
        }
        if (!checkedUsages) {
          checkedUsages = _checkedUsages(
            name, visibility, requested, "import", true);
        }
        if (visibility === "private" && checkedUsages.length === 0) {
          throw new DOMException(
            "Secret/private CryptoKeys must have at least one usage.",
            "SyntaxError");
        }
        return _makeKey(
          visibility,
          _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
          extractable,
          checkedUsages,
          {
            bytes: Uint8Array.from(imported.der),
            keyType: imported.keyType,
            details: imported.details,
          },
        );
      }
      throw _notSupported(
        `Unrecognized key import algorithm ` +
          `"${_requestedAlgorithmName(algorithm)}" requested.`);
    }

    async exportKey(format, key) {
      _requireCryptoKey("exportKey", 2, key);
      const slots = _keySlots(key);
      // ChaCha20-Poly1305 keys export only raw-secret and JWK.
      if (String(slots.algorithm?.name) === _CHACHA_NAME &&
          slots.type === "secret" && !slots.material?.keyType) {
        if (!slots.extractable) throw _notExtractable(key);
        const bytes = slots.material.bytes;
        if (format === "raw-secret") {
          return bytes.buffer.slice(
            bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
        }
        if (format === "jwk") {
          return {
            kty: "oct",
            key_ops: Array.from(slots.usages),
            alg: "C20P",
            ext: true,
            k: _b64urlEncode(bytes),
          };
        }
        throw _notSupported(
          `ChaCha20-Poly1305 key only supports exporting "raw-secret" ` +
            `and "jwk", not "${format}".`);
      }
      // Modern KEM/signature keys: raw-public/raw-seed, spki/pkcs8, and AKP
      // JWKs (never the legacy `raw` form).
      if (slots.material?.modern) {
        if (!slots.extractable) throw _notExtractable(key);
        const name = String(slots.algorithm?.name ?? "");
        const publicKey = slots.material.bytes;
        const seed = slots.material.seed;
        const hybrid = name === _HYBRID_KEM;
        const kind = _MLDSA_ALGS.has(name) ? "ML-DSA" : "ML-KEM";
        if (format === "raw-public") {
          if (slots.type !== "public") {
            throw new DOMException(
              "raw-public export requires a public key.",
              "InvalidAccessError");
          }
          return publicKey.buffer.slice(
            publicKey.byteOffset, publicKey.byteOffset + publicKey.byteLength);
        }
        if (format === "raw-seed") {
          if (slots.type !== "private" || seed === null) {
            throw new DOMException(
              "raw-seed export requires a private key.",
              "InvalidAccessError");
          }
          return seed.buffer.slice(
            seed.byteOffset, seed.byteOffset + seed.byteLength);
        }
        if (format === "spki" && !hybrid) {
          if (slots.type !== "public") {
            throw new DOMException(
              "SPKI export requires a public key.", "InvalidAccessError");
          }
          const out = _extraDom("modern-key-export", {
            algorithm: name,
            format: "spki",
            publicKey: Array.from(publicKey),
            seed: [],
          }).bytes;
          return Uint8Array.from(out).buffer;
        }
        if (format === "pkcs8" && !hybrid) {
          if (slots.type !== "private" || seed === null) {
            throw new DOMException(
              "PKCS8 export requires a private key.", "InvalidAccessError");
          }
          const out = _extraDom("modern-key-export", {
            algorithm: name,
            format: "pkcs8",
            publicKey: [],
            seed: Array.from(seed),
          }, "OperationError").bytes;
          return Uint8Array.from(out).buffer;
        }
        if (format === "jwk") {
          const jwk = {
            kty: "AKP",
            key_ops: Array.from(slots.usages),
            alg: name,
            ext: true,
            pub: _b64urlEncode(publicKey),
          };
          if (slots.type === "private" && seed !== null) {
            jwk.priv = _b64urlEncode(seed);
          }
          return jwk;
        }
        throw _notSupported(hybrid
          ? `Unrecognized export format "${format}" for MLKEM768-X25519.`
          : `Unrecognized export format "${format}" for ${kind}.`);
      }
      // The `raw` form of a Secure Curves public key is its 32-byte point,
      // and of an EC public key its uncompressed SEC1 point. The branch
      // below answers every `raw` request from the stored bytes, which for
      // an asymmetric key are its SPKI document -- so without this arm an
      // X25519 peer key exports as 44 bytes that no counterpart can read,
      // and an EC key as 91 bytes of SPKI, and nothing reports an error.
      if (format === "raw" && key?.type === "public" &&
          (slots.material?.keyType === "ed25519" ||
            slots.material?.keyType === "x25519" ||
            slots.material?.keyType === "ec")) {
        if (!slots.extractable) {
          throw _notExtractable(key);
        }
        return Uint8Array.from(_extra("asym-key-raw-public", {
          der: Array.from(slots.material.bytes),
        }).bytes).buffer;
      }
      if ((format === "raw" ||
           (_modern && format === "raw-secret" && key?.type === "secret")) &&
          slots.material?.bytes && !slots.material?.modern) {
        if (!slots.extractable) {
          throw _notExtractable(key);
        }
        const raw = slots.material.bytes;
        return raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength);
      }
      // A symmetric key exports as `{"kty":"oct",...}` from its bytes, with
      // the JOSE `alg` for its algorithm and length. Lengths with no JOSE
      // name export without one rather than with a wrong one.
      if (format === "jwk" && key?.type === "secret" &&
          slots.material?.bytes !== undefined &&
          slots.material?.keyType === undefined) {
        if (!slots.extractable) {
          throw _notExtractable(key);
        }
        const bytes = slots.material.bytes;
        const name = slots.algorithm?.name;
        // Workerd's JsonWebKey struct serializes kty, key_ops, alg, ext, k
        // in that order (#399).
        const jwk = {
          kty: "oct",
          key_ops: Array.from(slots.usages),
        };
        const alg = _secretJwkAlg(
          String(name ?? "").toUpperCase(), bytes,
          _hashName(slots.algorithm?.hash));
        if (alg !== undefined) jwk.alg = alg;
        jwk.ext = true;
        jwk.k = _b64urlEncode(bytes);
        return jwk;
      }
      if (format === "jwk" && slots.material?.jwk) {
        if (!slots.extractable) {
          throw _notExtractable(key);
        }
        return structuredClone(slots.material.jwk);
      }
      // Asymmetric keys export from their normalized DER: spki and pkcs8 as
      // they are stored, jwk through the host.
      const material = slots.material;
      if (material?.keyType !== undefined) {
        if (!slots.extractable) {
          throw _notExtractable(key);
        }
        const visibility = slots.type;
        if (format === "jwk") {
          const materialJwk = _extra("asym-key-export", {
            der: Array.from(material.bytes),
            visibility,
          }).jwk;
          // Workerd's JsonWebKey struct serializes every member it holds in
          // declaration order: kty, key_ops, alg, ext, then the key fields
          // (#399). Asymmetric export is always extractable, and key_ops is
          // the key's usage list in algorithm order.
          const jwk = {
            kty: materialJwk.kty,
            key_ops: Array.from(slots.usages),
          };
          const upper = _algorithmName(slots.algorithm?.name);
          let alg;
          if (upper === "ED25519") {
            alg = "EdDSA";
          } else if (upper === "RSASSA-PKCS1-V1_5" ||
              upper === "RSA-PSS" || upper === "RSA-OAEP") {
            const hash = _hashName(slots.algorithm?.hash);
            if (!hash.startsWith("SHA")) {
              throw _notSupported(
                `JWK export not supported for hash algorithm "${hash}".`);
            }
            const suffix = hash.slice(4);
            if (upper === "RSASSA-PKCS1-V1_5") alg = "RS" + suffix;
            else if (upper === "RSA-PSS") alg = "PS" + suffix;
            else alg = hash === "SHA-1" ? "RSA-OAEP" : "RSA-OAEP-" + suffix;
          }
          if (alg !== undefined) jwk.alg = alg;
          jwk.ext = true;
          for (const field of [
            "crv", "x", "y", "d", "n", "e", "p", "q", "dp", "dq", "qi",
          ]) {
            if (materialJwk[field] !== undefined) jwk[field] = materialJwk[field];
          }
          return jwk;
        }
        if ((format === "spki" && visibility === "public") ||
            (format === "pkcs8" && visibility === "private")) {
          const der = material.bytes;
          return der.buffer.slice(der.byteOffset, der.byteOffset + der.byteLength);
        }
      }
      if (!slots.extractable) throw _notExtractable(key);
      throw _notSupported("unsupported key export");
    }

    // Cloudflare's extension, not Web Crypto: a constant-time compare for
    // signatures and MACs, where `===` on a decoded string leaks by timing.
    // Equal lengths are required, so this cannot be used to probe length.
    timingSafeEqual(a, b) {
      const left = _toBuf(a), right = _toBuf(b);
      if (left.byteLength !== right.byteLength) {
        throw new TypeError(
          "Input buffers must have the same byte length.");
      }
      return $$timingSafeEqual(left, right);
    }

    // ECDH. `length` may be null or undefined, a recent spec change: the
    // shared secret is the curve's field size, so there is a right answer
    // without being told one. A shorter length truncates, as the spec says.
    // HKDF and PBKDF2 have no natural output size, so for them a missing
    // or unaligned length is the OperationError the spec names.
    async deriveBits(algorithm, baseKey, length) {
      _requireAlgorithm(algorithm, "DeriveKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("deriveBits", 2, baseKey);
      _checkKeyUsage(baseKey, requested, "deriveBits");
      return this.#deriveBits(algorithm, baseKey, length);
    }

    // The derivation itself, shared by `deriveBits` and `deriveKey` so the
    // latter checks only its own `deriveKey` usage and does not re-require
    // `deriveBits` on the same base key (workerd does not either).
    async #deriveBits(algorithm, baseKey, length) {
      const name = _algorithmName(algorithm);
      const hasLength = length !== null && length !== undefined;
      if (hasLength) {
        length = _webIdlUnsignedLong(length);
      }
      if (name === "HKDF" || name === "PBKDF2") {
        if (!hasLength) {
          throw _operationError(
            `${name} cannot derive a key with null length.`);
        }
        const bits = length;
        if (!Number.isInteger(bits) || bits < 0 || bits % 8 !== 0) {
          throw _operationError(
            `${name} requires a derived key length that is a multiple of ` +
              `eight (requested ${length}).`,
          );
        }
        const hash = _hashField(algorithm?.hash, "algorithm");
        const ikm = _keySlots(baseKey).material.bytes;
        const salt = _toBuf(algorithm?.salt ?? new Uint8Array());
        let out;
        if (name === "HKDF") {
          if (bits === 0) return new ArrayBuffer(0);
          out = $$hkdf(
            hash, ikm, salt,
            _toBuf(algorithm?.info ?? new Uint8Array()), bits / 8);
          if (!out) {
            throw _operationError("HKDF length is too large for the hash");
          }
        } else {
          const iterations = Number(algorithm?.iterations);
          if (!Number.isInteger(iterations) || iterations <= 0) {
            throw _operationError(
              "PBKDF2 requires a positive iteration count " +
                `(requested ${algorithm?.iterations}).`,
            );
          }
          if (bits === 0) return new ArrayBuffer(0);
          out = $$pbkdf2(hash, ikm, salt, iterations, bits / 8);
        }
        return out.buffer.slice(
          out.byteOffset, out.byteOffset + out.byteLength);
      }
      if (name !== "ECDH" && name !== "X25519") {
        throw _notSupported("unsupported derive algorithm: " + name);
      }
      const publicKey = algorithm?.public;
      if (!_KEY_SLOTS_APPLY(_KEY_SLOTS_HAS, _KEY_SLOTS, [publicKey]) ||
          _keySlots(publicKey).type !== "public") {
        throw new TypeError(name + " requires a public key in algorithm.public");
      }
      // X25519 carries no `namedCurve`, so it cannot ride the curve match
      // `ecdh-derive` runs; its op is separate for that reason alone. Both
      // answer the raw shared secret, so everything below is shared.
      const shared = Uint8Array.from(_extra(
        name === "X25519" ? "x25519-derive" : "ecdh-derive", {
          private: Array.from(_toBuf(_keySlots(baseKey).material.bytes)),
          public: Array.from(_toBuf(_keySlots(publicKey).material.bytes)),
        }).bytes);
      if (length === null || length === undefined) return shared.buffer;
      const maxBits = shared.byteLength * 8;
      if (length > maxBits) {
        throw _operationError(
          `Derived key length (${length} bits) is too long ` +
            `(should be at most ${maxBits} bits).`);
      }
      const bytes = Math.ceil(length / 8);
      if (bytes === 0) return new ArrayBuffer(0);
      const out = shared.slice(0, bytes);
      const remainder = length % 8;
      if (remainder !== 0) {
        out[bytes - 1] &= (0xff << (8 - remainder)) & 0xff;
      }
      return out.buffer;
    }

    async deriveKey(algorithm, baseKey, derived, extractable, usages) {
      _requireAlgorithm(algorithm, "DeriveKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("deriveKey", 2, baseKey);
      _checkKeyUsage(baseKey, requested, "deriveKey");
      const name = _algorithmName(derived);
      const derivedKnown =
        ["AES-GCM", "AES-CBC", "AES-CTR", "AES-KW", "HMAC", "HKDF", "PBKDF2"]
          .includes(name) ||
        (_modern && name === "CHACHA20-POLY1305");
      if (!derivedKnown) {
        throw _notSupported(
          `Unrecognized derived key type ` +
            `"${_requestedAlgorithmName(derived)}" requested.`);
      }
      // An HMAC key with no stated length defaults to its hash's block
      // size, which is what the spec's getKeyLength returns.
      const length = name === "CHACHA20-POLY1305"
        ? 256
        : derived?.length ??
          (name === "AES-GCM" || name === "AES-CBC" || name === "AES-CTR" ||
            name === "AES-KW"
            ? 256
            : name === "HMAC"
              ? (() => {
                  const hash = _hashField(
                    derived?.hash, "derivedKeyParams");
                  return hash === "SHA-384" || hash === "SHA-512"
                    ? 1024
                    : 512;
                })()
              : null);
      const bits = await this.#deriveBits(algorithm, baseKey, length);
      return this.importKey(
        name === "CHACHA20-POLY1305" ? "raw-secret" : "raw",
        bits, derived, extractable, usages);
    }

    async generateKey(algorithm, extractable, usages) {
      _requireAlgorithm(algorithm, "GenerateKeyAlgorithm");
      const name = _algorithmName(algorithm);
      const requested = _requireUsages("generateKey", 3, usages);
      if (_SECRET_KEY_ALGS.has(name)) {
        const hmacHash = name === "HMAC"
          ? _hashField(algorithm?.hash, "algorithm")
          : undefined;
        const keyUsages = _checkedUsages(name, "secret", requested, "generate");
        let byteLength;
        if (name === "HMAC") {
          const defaults = {
            "SHA-1": 64,
            "MD5": 64,
            "SHA-256": 64,
            "SHA-384": 128,
            "SHA-512": 128,
          };
          const hash = hmacHash;
          byteLength = algorithm?.length
            ? Number(algorithm.length) / 8
            : defaults[hash];
          if (!byteLength) throw _notSupported("unsupported HMAC hash: " + hash);
          const raw = new Uint8Array(byteLength);
          crypto.getRandomValues(raw);
          return _makeKey(
            "secret",
            { name, hash: { name: hash }, length: raw.byteLength * 8 },
            extractable,
            keyUsages,
            { bytes: raw },
          );
        }
        if (name === "CHACHA20-POLY1305") {
          const raw = new Uint8Array(32);
          crypto.getRandomValues(raw);
          return _makeKey(
            "secret", { name: _CHACHA_NAME }, extractable, keyUsages,
            { bytes: raw });
        }
        byteLength = Number(algorithm?.length || 256) / 8;
        if (name === "AES-KW") {
          if (byteLength !== 16 && byteLength !== 24 && byteLength !== 32) {
            throw new DOMException(
              "AES-KW length must be 128, 192 or 256", "OperationError");
          }
        } else if (byteLength !== 16 && byteLength !== 32) {
          throw new DOMException("AES-GCM length must be 128 or 256", "OperationError");
        }
        const raw = new Uint8Array(byteLength);
        crypto.getRandomValues(raw);
        return _makeKey(
          "secret",
          { name, length: raw.byteLength * 8 },
          extractable,
          keyUsages,
          { bytes: raw },
        );
      }
      // Asymmetric signing keys. `NODE-ED25519` is Cloudflare's pre-standard
      // spelling of Ed25519 and stays as the reported algorithm name, because
      // the caller matched on what it asked for.
      const ASYM_GENERATE = {
        "RSASSA-PKCS1-V1_5": "rsa",
        "RSA-OAEP": "rsa",
        "RSA-PSS": "rsa",
        "ED25519": "ed25519",
        "NODE-ED25519": "ed25519",
        "X25519": "x25519",
        "ECDSA": "ec",
        "ECDH": "ec",
      };
      if (_modern) {
        for (const modernName of _MODERN_KEM_ALGS) {
          ASYM_GENERATE[modernName] = "modern-kem";
        }
        for (const modernName of _MLDSA_ALGS) {
          ASYM_GENERATE[modernName] = "modern-mldsa";
        }
      }
      const kind = ASYM_GENERATE[name];
      if (kind !== undefined) {
        // Workerd's generateRsa reads `algorithm.hash` before validating the
        // requested usages or generating the key (#399).
        const rsaHash = kind === "rsa"
          ? _hashField(algorithm?.hash, "algorithm")
          : undefined;
        const { publicUsages, privateUsages } =
          _generateAsymmetricUsages(name, requested);
        if (kind === "modern-kem" || kind === "modern-mldsa") {
          const generated = _extraDom("modern-key-generate", {
            algorithm: name,
          }, "OperationError");
          const publicBytes = Uint8Array.from(generated.publicKey);
          const seed = Uint8Array.from(generated.seed);
          const modernKind = kind === "modern-mldsa" ? "ml-dsa" : "ml-kem";
          return {
            publicKey: _makeKey(
              "public", { name }, true, publicUsages,
              {
                bytes: publicBytes,
                seed: null,
                keyType: modernKind,
                modern: true,
              }),
            privateKey: _makeKey(
              "private", { name }, extractable, privateUsages,
              {
                bytes: publicBytes,
                seed,
                keyType: modernKind,
                modern: true,
              }),
          };
        }
        const options = { type: kind };
        if (kind === "rsa") {
          // Only 3 and 65537 are legal exponents, and cello generates with
          // 65537. Rejecting the rest here is what stops a pathological
          // exponent reaching the prime search at all.
          const raw = algorithm?.publicExponent;
          const bytes = raw ? Array.from(_toBuf(raw)) : [1, 0, 1];
          let exponent = 0;
          for (const byte of bytes) exponent = exponent * 256 + byte;
          if (exponent !== 3 && exponent !== 65537) {
            throw new DOMException(
              `The "publicExponent" must be either 3 or 65537, but got ` +
                `${exponent}.`,
              "OperationError",
            );
          }
          if (exponent !== 65537) {
            throw _notSupported("publicExponent 3 is not implemented");
          }
          options.modulusLength = Number(algorithm?.modulusLength ?? 2048);
          if (
            !Number.isInteger(options.modulusLength) ||
            options.modulusLength < 1024 ||
            options.modulusLength > 16384 ||
            options.modulusLength % 8 !== 0
          ) {
            throw _operationError(
              "RSA modulusLength must be a multiple of 8 from 1024 to 16384",
            );
          }
          const hash = rsaHash;
          if (name === "RSA-OAEP" && !_RSA_OAEP_HASHES.has(hash)) {
            throw _notSupported("unsupported RSA-OAEP hash: " + hash);
          }
        }
        if (kind === "ec") {
          if (algorithm?.namedCurve === undefined) {
            throw new TypeError('Missing field "namedCurve" in "algorithm".');
          }
          const curve = _canonicalEcCurve(algorithm.namedCurve);
          if (curve === undefined) {
            throw _notSupported(
              'Unrecognized or unimplemented EC curve "' +
                String(algorithm.namedCurve) + '" requested.');
          }
          options.namedCurve = curve;
        }
        const pair = _extra("asym-key-generate", options);
        // A dictionary per half, not one shared between them. The reported
        // hash is what sign() then hashes with, so a caller that mutates
        // `publicKey.algorithm.hash.name` on a shared object would change
        // what the private key signs.
        const half = (der, type, assigned) =>
          _makeKey(type,
            _keyAlgorithm(name, algorithm, pair.keyType, pair.details),
            type === "public" ? true : extractable,
            assigned, {
              bytes: Uint8Array.from(der),
              keyType: pair.keyType,
              details: pair.details,
            });
        return {
          publicKey: half(pair.publicDer, "public", publicUsages),
          privateKey: half(pair.privateDer, "private", privateUsages),
        };
      }
      throw _notSupported(
        `Unrecognized key generation algorithm ` +
          `"${_requestedAlgorithmName(algorithm)}" requested.`);
    }

    async sign(algorithm, key, data) {
      _requireAlgorithm(algorithm, "SignAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("sign", 2, key);
      const bytes = _toBuf(_requireBufferSource("sign", 3, data));
      const name = _algorithmName(algorithm);
      _checkKeyUsage(key, requested, "sign");
      if (_MLDSA_ALGS.has(name)) {
        const context = _mldsaContext(algorithm);
        const material = _keySlots(key).material;
        if (!material?.modern || material.seed === null) {
          throw new DOMException(
            "Signing requires a private key.", "InvalidAccessError");
        }
        const result = _extraDom("ml-dsa-sign", {
          algorithm: name,
          seed: Array.from(material.seed),
          data: Array.from(bytes),
          context: Array.from(context),
        }, "OperationError");
        return Uint8Array.from(result.bytes).buffer;
      }
      // Web Crypto makes the RSA-PSS salt an explicit parameter on both
      // halves; workerd refuses to sign or verify without it.
      if (name === "RSA-PSS" && algorithm?.saltLength === undefined) {
        throw new DOMException(
          "Failed to provide salt for RSA-PSS key operation which requires " +
            "a salt",
          "DataError",
        );
      }
      if (name === "HMAC") {
        const hash = _hashName(_keySlots(key).algorithm?.hash);
        const sig = _hmacSign(hash, _keySlots(key).material.bytes, bytes);
        if (!sig) throw _operationError("HMAC sign failed");
        return sig.buffer.slice(sig.byteOffset, sig.byteOffset + sig.byteLength);
      }
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-sign"
        : name === "ECDSA"
          ? "p256-sign"
          : name === "RSASSA-PKCS1-V1_5"
            ? "rsa-pkcs1-sign"
            : name === "RSA-PSS"
              ? "rsa-pss-sign"
              : null;
      if (!operation) throw _notSupported("unsupported sign algorithm: " + name);
      if (name === "ECDSA") {
        if (_canonicalEcCurve(_keySlots(key).algorithm?.namedCurve) !== "P-256") {
          throw _notSupported("ECDSA signatures support only P-256");
        }
        const ecdsaHash = _hashField(
          algorithm?.hash, "AlgorithmIdentifier",
          'Missing "hash" in AlgorithmIdentifier. (ECDSA requires that the ' +
            "hash algorithm be specified at call time rather than on the " +
            "key. This differs from other WebCrypto algorithms for " +
            "historical reasons.)");
        if (ecdsaHash !== "SHA-256") {
          throw _notSupported("ECDSA P-256 supports only SHA-256");
        }
      }
      const slots = _keySlots(key);
      const params = {
        key: Array.from(slots.material?.bytes || []),
        data: Array.from(bytes),
        // RSA carries its hash on the key; the others ignore the field.
        hash: _hashName(slots.algorithm?.hash),
        saltLength: Number(algorithm?.saltLength),
      };
      // Web Crypto reports an unusable RSA-PSS salt length as an
      // OperationError; the host op rejects it before touching the encoder.
      const result = name === "RSA-PSS"
        ? _extraDom(operation, params, "OperationError")
        : _extra(operation, params);
      return Uint8Array.from(result.bytes).buffer;
    }

    async verify(algorithm, key, signature, data) {
      _requireAlgorithm(algorithm, "VerifyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("verify", 2, key);
      const signatureBytes = _toBuf(_requireBufferSource("verify", 3, signature));
      const dataBytes = _toBuf(_requireBufferSource("verify", 4, data));
      const name = _algorithmName(algorithm);
      _checkKeyUsage(key, requested, "verify");
      if (_MLDSA_ALGS.has(name)) {
        const context = _mldsaContext(algorithm);
        const material = _keySlots(key).material;
        if (!material?.modern || material.seed !== null) {
          throw new DOMException(
            "Verification requires a public key.", "InvalidAccessError");
        }
        return _extraDom("ml-dsa-verify", {
          algorithm: name,
          publicKey: Array.from(material.bytes),
          signature: Array.from(signatureBytes),
          data: Array.from(dataBytes),
          context: Array.from(context),
        }).ok;
      }
      if (name === "RSA-PSS" && algorithm?.saltLength === undefined) {
        throw new TypeError(
          "Failed to provide salt for RSA-PSS key operation which requires " +
            "a salt",
        );
      }
      if (name === "HMAC") {
        return _hmacVerify(
          _hashName(_keySlots(key).algorithm?.hash),
          _keySlots(key).material.bytes,
          signatureBytes,
          dataBytes,
        );
      }
      // Ed25519 signs through `ed25519-sign` above, so a key pair that can
      // be generated and signed with had no way to check its own signature
      // until this arm existed (denoland/celld#221). The host op is the one
      // node:crypto's `verify()` already calls.
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-verify"
        : name === "ECDSA"
        ? "p256-verify"
        : name === "RSASSA-PKCS1-V1_5"
        ? "rsa-pkcs1-verify"
        : name === "RSA-PSS"
        ? "rsa-pss-verify"
        : null;
      if (!operation) {
        throw _notSupported("unsupported verify algorithm: " + name);
      }
      const slots = _keySlots(key);
      const material = slots.material?.bytes;
      if (!material) throw _notSupported("verify needs an spki public key");
      const specVerify = _ED25519_ALGS.has(name) &&
        __cello.__cell.compat.webcryptoEd25519SpecVerify === true;
      if (specVerify && signatureBytes.byteLength !== 64) return false;
      if (_ED25519_ALGS.has(name) && !specVerify &&
          signatureBytes.byteLength !== 64) {
        const algorithmName = slots.algorithm?.name ??
          (name === "NODE-ED25519" ? "NODE-ED25519" : "Ed25519");
        throw _operationError(
          `Invalid ${algorithmName} signature length ${signatureBytes.byteLength}`,
        );
      }
      if (name === "ECDSA") {
        if (_canonicalEcCurve(_keySlots(key).algorithm?.namedCurve) !== "P-256") {
          throw _notSupported("ECDSA signatures support only P-256");
        }
        const ecdsaHash = _hashField(
          algorithm?.hash, "AlgorithmIdentifier",
          'Missing "hash" in AlgorithmIdentifier. (ECDSA requires that the ' +
            "hash algorithm be specified at call time rather than on the " +
            "key. This differs from other WebCrypto algorithms for " +
            "historical reasons.)");
        if (ecdsaHash !== "SHA-256") {
          throw _notSupported("ECDSA P-256 supports only SHA-256");
        }
      }
      return _extra(operation, {
        key: Array.from(material),
        data: Array.from(dataBytes),
        signature: Array.from(signatureBytes),
        // ECDSA carries its hash on the call, RSASSA on the key.
        hash: _hashName(
          name === "ECDSA" ? algorithm?.hash : slots.algorithm?.hash,
        ),
        // RSA-PSS verification is bound to the salt length the caller names;
        // a signature whose salt differs must not verify.
        saltLength: name === "RSA-PSS" ? Number(algorithm?.saltLength) : 0,
        // Ed25519's spec flag rejects small-order public keys and R points;
        // node:crypto's one-shot verify passes no strict field.
        strict: specVerify,
      }).ok;
    }

    async encrypt(algorithm, key, data) {
      _requireAlgorithm(algorithm, "EncryptAlgorithm");
      _requireCryptoKey("encrypt", 2, key);
      const bytes = _toBuf(_requireBufferSource("encrypt", 3, data));
      const requested = _requestedAlgorithmName(algorithm);
      const name = _algorithmName(algorithm);
      _checkKeyUsage(key, requested, "encrypt");
      if (_AES_MODES.has(name)) _aesValidate(name, algorithm, true);
      else if (name === "CHACHA20-POLY1305") _chachaValidate(algorithm);
      return this.#encrypt(algorithm, key, bytes);
    }

    // The encrypted primitive, shared by `encrypt` and `wrapKey`: wrapping
    // checks the `wrapKey` usage, so it cannot re-enter the public method and
    // be refused for lacking `encrypt` on the same key.
    async #encrypt(algorithm, key, bytes) {
      const name = _algorithmName(algorithm);
      if (_AES_MODES.has(name)) {
        return _aes(name, algorithm, key, bytes, true);
      }
      if (name === "CHACHA20-POLY1305") {
        _chachaValidate(algorithm);
        return _chacha(algorithm, key, bytes, true);
      }
      if (name === "RSA-OAEP") {
        const hash = _hashName(_keySlots(key).algorithm?.hash);
        if (!_RSA_OAEP_HASHES.has(hash)) {
          throw _notSupported("unsupported RSA-OAEP hash: " + hash);
        }
        const result = _extra("rsa-oaep-encrypt", {
          key: Array.from(_keySlots(key).material?.bytes || []),
          data: Array.from(bytes),
          hash,
          label: _rsaOaepLabel(algorithm),
        });
        return Uint8Array.from(result.bytes).buffer;
      }
      throw _notSupported("unsupported encrypt algorithm: " + name);
    }

    // wrapKey and unwrapKey compose the primitives exactly the way the
    // spec defines them: export + encrypt, and decrypt + import. A
    // jwk-format key crosses as its JSON bytes.
    //
    // AES-KW wraps rather than encrypts: the primitive is RFC 3394 through
    // the host op, not one of the `_AES_MODES`. A host failure is the
    // `OperationError` the spec names - a short KEK or corrupt input - not
    // the host's own error shape.
    async wrapKey(format, key, wrappingKey, wrapAlgorithm) {
      _requireAlgorithm(wrapAlgorithm, "EncryptAlgorithm");
      _requireCryptoKey("wrapKey", 2, key);
      _requireCryptoKey("wrapKey", 3, wrappingKey);
      const requested = _requestedAlgorithmName(wrapAlgorithm);
      const name = _algorithmName(wrapAlgorithm);
      _checkKeyUsage(wrappingKey, requested, "wrapKey");
      if (_AES_MODES.has(name)) _aesValidate(name, wrapAlgorithm, true);
      else if (name === "CHACHA20-POLY1305") {
        _chachaValidate(wrapAlgorithm);
      }
      const exported = await this.exportKey(format, key);
      const raw = _toBuf(
        format === "jwk"
          ? new TextEncoder().encode(JSON.stringify(exported))
          : exported,
      );
      if (name === "AES-KW") {
        if (_keySlots(wrappingKey).type !== "secret") {
          throw new DOMException(
            "AES-KW wrapping key must be a secret key", "InvalidAccessError");
        }
        try {
          const out = _extra("aes-kw-wrap", {
            key: Array.from(_keySlots(wrappingKey).material.bytes),
            data: Array.from(raw),
          });
          return Uint8Array.from(out.bytes).buffer;
        } catch {
          throw _operationError("AES-KW wrapKey failed");
        }
      }
      return this.#encrypt(wrapAlgorithm, wrappingKey, raw);
    }

    async unwrapKey(
      format, wrapped, unwrappingKey, unwrapAlgorithm,
      algorithm, extractable, usages,
    ) {
      _requireAlgorithm(unwrapAlgorithm, "DecryptAlgorithm");
      const wrappedBytes = _toBuf(_requireBufferSource("unwrapKey", 2, wrapped));
      _requireCryptoKey("unwrapKey", 3, unwrappingKey);
      const requested = _requestedAlgorithmName(unwrapAlgorithm);
      const name = _algorithmName(unwrapAlgorithm);
      _checkKeyUsage(unwrappingKey, requested, "unwrapKey");
      if (_AES_MODES.has(name)) _aesValidate(name, unwrapAlgorithm, false);
      else if (name === "CHACHA20-POLY1305") {
        _chachaValidate(unwrapAlgorithm);
      }
      if (name === "AES-KW") {
        if (_keySlots(unwrappingKey).type !== "secret") {
          throw new DOMException(
            "AES-KW unwrapping key must be a secret key",
            "InvalidAccessError");
        }
        let raw;
        try {
          const out = _extra("aes-kw-unwrap", {
            key: Array.from(_keySlots(unwrappingKey).material.bytes),
            data: Array.from(wrappedBytes),
          });
          raw = Uint8Array.from(out.bytes);
        } catch {
          throw _operationError("AES-KW unwrapKey failed");
        }
        const keyData = format === "jwk"
          ? JSON.parse(new TextDecoder().decode(raw))
          : raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength);
        return this.importKey(format, keyData, algorithm, extractable, usages);
      }
      const raw = await this.#decrypt(unwrapAlgorithm, unwrappingKey, wrappedBytes);
      const keyData = format === "jwk"
        ? JSON.parse(new TextDecoder().decode(raw))
        : raw;
      return this.importKey(format, keyData, algorithm, extractable, usages);
    }

    async decrypt(algorithm, key, data) {
      _requireAlgorithm(algorithm, "DecryptAlgorithm");
      _requireCryptoKey("decrypt", 2, key);
      const bytes = _toBuf(_requireBufferSource("decrypt", 3, data));
      const requested = _requestedAlgorithmName(algorithm);
      const name = _algorithmName(algorithm);
      _checkKeyUsage(key, requested, "decrypt");
      if (_AES_MODES.has(name)) _aesValidate(name, algorithm, false);
      else if (name === "CHACHA20-POLY1305") _chachaValidate(algorithm);
      return this.#decrypt(algorithm, key, bytes);
    }

    async #decrypt(algorithm, key, bytes) {
      const name = _algorithmName(algorithm);
      if (_AES_MODES.has(name)) {
        return _aes(name, algorithm, key, bytes, false);
      }
      if (name === "CHACHA20-POLY1305") {
        _chachaValidate(algorithm);
        return _chacha(algorithm, key, bytes, false);
      }
      if (name === "RSA-OAEP") {
        const hash = _hashName(_keySlots(key).algorithm?.hash);
        if (!_RSA_OAEP_HASHES.has(hash)) {
          throw _notSupported("unsupported RSA-OAEP hash: " + hash);
        }
        const result = _extra("rsa-oaep-decrypt", {
          key: Array.from(_keySlots(key).material?.bytes || []),
          data: Array.from(bytes),
          hash,
          label: _rsaOaepLabel(algorithm),
        });
        return Uint8Array.from(result.bytes).buffer;
      }
      throw _notSupported("unsupported decrypt algorithm: " + name);
    }

    // ---- WICG Modern Algorithms: KEM encapsulation/decapsulation ---------
    async encapsulateBits(algorithm, encapsulationKey) {
      _requireAlgorithm(algorithm, "ImportKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("encapsulateBits", 2, encapsulationKey);
      const name = _algorithmName(algorithm);
      if (!_MODERN_KEM_ALGS.has(name)) {
        throw _notSupported(
          `Unrecognized or unimplemented algorithm "${requested}" requested.`);
      }
      _checkKeyUsage(encapsulationKey, requested, "encapsulateBits");
      const slots = _keySlots(encapsulationKey);
      if (!slots.material?.modern || slots.type !== "public") {
        throw new DOMException(
          "Encapsulation requires a public key.", "InvalidAccessError");
      }
      const result = _extraDom("ml-kem-encapsulate", {
        algorithm: name,
        publicKey: Array.from(slots.material.bytes),
      }, "OperationError");
      return {
        sharedKey: Uint8Array.from(result.sharedKey).buffer,
        ciphertext: Uint8Array.from(result.ciphertext).buffer,
      };
    }

    async encapsulateKey(
      algorithm, encapsulationKey, sharedKeyAlgorithm, extractable, keyUsages,
    ) {
      _requireAlgorithm(algorithm, "ImportKeyAlgorithm");
      _requireAlgorithm(sharedKeyAlgorithm, "ImportKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("encapsulateKey", 2, encapsulationKey);
      const usages = _requireUsages("encapsulateKey", 5, keyUsages);
      const name = _algorithmName(algorithm);
      if (!_MODERN_KEM_ALGS.has(name)) {
        throw _notSupported(
          `Unrecognized or unimplemented algorithm "${requested}" requested.`);
      }
      _checkKeyUsage(encapsulationKey, requested, "encapsulateKey");
      const slots = _keySlots(encapsulationKey);
      if (!slots.material?.modern || slots.type !== "public") {
        throw new DOMException(
          "Encapsulation requires a public key.", "InvalidAccessError");
      }
      const result = _extraDom("ml-kem-encapsulate", {
        algorithm: name,
        publicKey: Array.from(slots.material.bytes),
      }, "OperationError");
      const sharedSecret = Uint8Array.from(result.sharedKey);
      const sharedKey = await this.importKey(
        "raw-secret", sharedSecret, sharedKeyAlgorithm, extractable, usages);
      return {
        sharedKey,
        ciphertext: Uint8Array.from(result.ciphertext).buffer,
      };
    }

    async decapsulateBits(algorithm, decapsulationKey, ciphertext) {
      _requireAlgorithm(algorithm, "ImportKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("decapsulateBits", 2, decapsulationKey);
      const cipherBytes = _toBuf(
        _requireBufferSource("decapsulateBits", 3, ciphertext));
      const name = _algorithmName(algorithm);
      if (!_MODERN_KEM_ALGS.has(name)) {
        throw _notSupported(
          `Unrecognized or unimplemented algorithm "${requested}" requested.`);
      }
      _checkKeyUsage(decapsulationKey, requested, "decapsulateBits");
      const slots = _keySlots(decapsulationKey);
      if (!slots.material?.modern || slots.type !== "private" ||
          slots.material.seed === null) {
        throw new DOMException(
          "Decapsulation requires a private key.", "InvalidAccessError");
      }
      const result = _extraDom("ml-kem-decapsulate", {
        algorithm: name,
        seed: Array.from(slots.material.seed),
        ciphertext: Array.from(cipherBytes),
      }, "OperationError");
      return Uint8Array.from(result.sharedKey).buffer;
    }

    async decapsulateKey(
      algorithm, decapsulationKey, ciphertext, sharedKeyAlgorithm,
      extractable, keyUsages,
    ) {
      _requireAlgorithm(algorithm, "ImportKeyAlgorithm");
      _requireAlgorithm(sharedKeyAlgorithm, "ImportKeyAlgorithm");
      const requested = _requestedAlgorithmName(algorithm);
      _requireCryptoKey("decapsulateKey", 2, decapsulationKey);
      const cipherBytes = _toBuf(
        _requireBufferSource("decapsulateKey", 3, ciphertext));
      const usages = _requireUsages("decapsulateKey", 6, keyUsages);
      const name = _algorithmName(algorithm);
      if (!_MODERN_KEM_ALGS.has(name)) {
        throw _notSupported(
          `Unrecognized or unimplemented algorithm "${requested}" requested.`);
      }
      _checkKeyUsage(decapsulationKey, requested, "decapsulateKey");
      const slots = _keySlots(decapsulationKey);
      if (!slots.material?.modern || slots.type !== "private" ||
          slots.material.seed === null) {
        throw new DOMException(
          "Decapsulation requires a private key.", "InvalidAccessError");
      }
      const result = _extraDom("ml-kem-decapsulate", {
        algorithm: name,
        seed: Array.from(slots.material.seed),
        ciphertext: Array.from(cipherBytes),
      }, "OperationError");
      const sharedSecret = Uint8Array.from(result.sharedKey);
      return this.importKey(
        "raw-secret", sharedSecret, sharedKeyAlgorithm, extractable, usages);
    }

    async getPublicKey(key, keyUsages) {
      _requireCryptoKey("getPublicKey", 1, key);
      const requestedUsages = _requireUsages("getPublicKey", 2, keyUsages);
      const slots = _keySlots(key);
      if (slots.type === "secret") {
        throw _notSupported(
          "The getPublicKey operation is not supported for symmetric keys.");
      }
      if (slots.type !== "private") {
        throw new DOMException(
          "The getPublicKey operation requires a private key.",
          "InvalidAccessError");
      }
      const algorithmName = String(slots.algorithm?.name ?? "");
      const algorithmKey = _algorithmName(algorithmName);
      let allowed;
      if (algorithmKey === "RSA-OAEP") allowed = ["encrypt", "wrapKey"];
      else if (algorithmKey === "ECDH" || algorithmKey === "X25519") allowed = [];
      else if (_MODERN_KEM_ALGS.has(algorithmKey)) {
        allowed = ["encapsulateKey", "encapsulateBits"];
      } else if (algorithmKey === "ECDSA" || algorithmKey === "ED25519" ||
               algorithmKey === "RSA-PSS" ||
               algorithmKey === "RSASSA-PKCS1-V1_5" ||
               _MLDSA_ALGS.has(algorithmKey)) {
        allowed = ["verify"];
      } else {
        throw _notSupported(
          `The getPublicKey operation is not supported for ` +
            `"${algorithmName}".`);
      }
      for (const usage of requestedUsages) {
        if (!allowed.includes(usage)) {
          throw new DOMException(
            `Attempt to import public ${algorithmName} key with invalid ` +
              `usage "${usage}".`,
            "SyntaxError");
        }
      }
      const usages = allowed.filter((usage) =>
        requestedUsages.includes(usage));
      const material = slots.material;
      if (material?.modern) {
        return _makeKey(
          "public", { name: algorithmName }, true, usages,
          {
            bytes: material.bytes,
            seed: null,
            keyType: material.keyType,
            modern: true,
          });
      }
      const imported = _extra("asym-key-public-from-private", {
        der: Array.from(material.bytes),
      });
      return _makeKey(
        "public",
        _keyAlgorithm(algorithmKey, slots.algorithm, imported.keyType,
          imported.details),
        true,
        usages,
        {
          bytes: Uint8Array.from(imported.der),
          keyType: imported.keyType,
          details: imported.details,
        });
    }

    static supports(...args) {
      const [operation, algorithm, lengthOrAdditionalAlgorithm] = args;
      if (args.length < 1) {
        throw new TypeError(
          "Failed to execute 'supports' on 'SubtleCrypto': parameter 1 is " +
            "not of type 'string'.");
      }
      if (args.length < 2) {
        throw new TypeError(
          "Failed to execute 'supports' on 'SubtleCrypto': parameter 2 is " +
            "not of type 'Value'.");
      }
      return _supports(
        operation, algorithm, lengthOrAdditionalAlgorithm, args.length);
    }
  }

  const subtle = new SubtleCrypto();
  const crypto = {
    getRandomValues(array) {
      // Web IDL brand check, observable via node:crypto's webcrypto alias.
      if (this !== crypto) throw new TypeError("Illegal invocation");
      if (!(array instanceof ArrayBuffer) && !ArrayBuffer.isView(array)) {
        throw new TypeError(
          "Failed to execute 'getRandomValues' on 'Crypto': parameter 1 is " +
            "not of type 'ArrayBufferView'.",
        );
      }
      if (
        !(array instanceof Int8Array) &&
        !(array instanceof Uint8Array) &&
        !(array instanceof Uint8ClampedArray) &&
        !(array instanceof Int16Array) &&
        !(array instanceof Uint16Array) &&
        !(array instanceof Int32Array) &&
        !(array instanceof Uint32Array) &&
        !(array instanceof BigInt64Array) &&
        !(array instanceof BigUint64Array)
      ) {
        throw new DOMException(
          "ArrayBufferView argument to getRandomValues() must be an " +
            "integer-typed view.",
          "TypeMismatchError",
        );
      }
      if (array.byteLength > 65536) {
        throw new DOMException(
          "getRandomValues() only accepts buffers of size <= 64K but " +
            `provided ${array.byteLength} bytes.`,
          "QuotaExceededError",
        );
      }
      _randomValues(array);
      return array;
    },

    randomUUID() {
      const bytes = new Uint8Array(16);
      _randomValues(bytes);
      bytes[6] = (bytes[6] & 0x0f) | 0x40;
      bytes[8] = (bytes[8] & 0x3f) | 0x80;
      const h = (index) => bytes[index].toString(16).padStart(2, "0");
      return h(0) + h(1) + h(2) + h(3) + "-" +
        h(4) + h(5) + "-" + h(6) + h(7) + "-" +
        h(8) + h(9) + "-" + h(10) + h(11) +
        h(12) + h(13) + h(14) + h(15);
    },

    subtle,
    get [Symbol.toStringTag]() { return "Crypto"; },
  };

  // Cloudflare's DigestStream: a WritableStream that hashes what is written
  // to it and resolves `digest` when the stream closes. Not Web Crypto, and
  // the reason a Worker can hash a body it never has to hold whole -- though
  // Cello buffers here, as its Hash already does.
  class DigestStream extends WritableStream {
    // The digest promise and the hashing state live in a private slot: a
    // DigestStream is a Web API object, so a Worker holding one sees the
    // WritableStream surface plus `digest`/`bytesWritten` and nothing else
    // (#170, #206). Workerd reflects both as prototype accessors.
    #s;
    constructor(algorithm) {
      const name = _algorithmName(algorithm);
      // DigestStream takes the CRC checksums too; `subtle.digest` does not.
      if (!_DIGEST_ALGS.has(name) && !_CRC_ALGS.has(name)) {
        throw _notSupported("unsupported digest algorithm: " + name);
      }
      const state = { chunks: [], written: 0, resolve: null, reject: null };
      const digest = new Promise((resolve, reject) => {
        state.resolve = resolve;
        state.reject = reject;
      });
      super({
        write(chunk) {
          // A string is written as its UTF-8 bytes, as workerd does; every
          // other chunk must already be binary.
          if (typeof chunk !== "string" && !ArrayBuffer.isView(chunk) &&
              !(chunk instanceof ArrayBuffer)) {
            throw new TypeError(
              "DigestStream is a byte stream but received an object of " +
              "non-ArrayBuffer/ArrayBufferView/string type on its " +
              "writable side.");
          }
          const bytes = typeof chunk === "string"
            ? new TextEncoder().encode(chunk)
            : _toBuf(chunk);
          state.chunks.push(bytes);
          state.written += bytes.byteLength;
        },
        close() {
          const joined = new Uint8Array(state.written);
          let offset = 0;
          for (const chunk of state.chunks) {
            joined.set(chunk, offset);
            offset += chunk.byteLength;
          }
          state.chunks.length = 0;
          const out = _digest(name, joined);
          state.resolve(
            out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength));
        },
        abort(reason) {
          state.chunks.length = 0;
          state.reject(reason);
        },
      });
      // A stream that is written to and never closed is legal, and so is one
      // that is disposed. Neither should raise an unhandled rejection just
      // because nobody awaited `digest`.
      digest.catch(() => {});
      this.#s = { digest, state };
    }
    get digest() { return this.#s.digest; }
    get bytesWritten() { return BigInt(this.#s.state.written); }
    [Symbol.dispose]() {
      const state = this.#s.state;
      if (state.disposed) return; // disposing twice is a no-op
      state.disposed = true;
      state.chunks.length = 0;
      const error = new Error("The DigestStream was disposed.");
      state.reject(error);
      // Error the stream itself, so a later write() rejects with the same
      // reason rather than succeeding into a digest nobody will resolve.
      this.abort(error).catch(() => {});
    }
  }
  __cello.$$webidl(DigestStream, "DigestStream");

  crypto.DigestStream = DigestStream;
  globalThis.DigestStream = DigestStream;
  globalThis.CryptoKey = CryptoKey;
  globalThis.SubtleCrypto = SubtleCrypto;
  if (!_modern) {
    for (const key of [
      "encapsulateKey", "encapsulateBits", "decapsulateKey",
      "decapsulateBits", "getPublicKey",
    ]) {
      delete SubtleCrypto.prototype[key];
    }
    delete SubtleCrypto.supports;
  }
  for (const ctor of [CryptoKey, SubtleCrypto]) {
    for (const key of Object.getOwnPropertyNames(ctor.prototype)) {
      if (key === "constructor") continue;
      const descriptor = Object.getOwnPropertyDescriptor(ctor.prototype, key);
      if (descriptor === undefined || descriptor.enumerable) continue;
      descriptor.enumerable = true;
      Object.defineProperty(ctor.prototype, key, descriptor);
    }
    Object.defineProperty(ctor.prototype, Symbol.toStringTag, {
      value: ctor.name, configurable: true, writable: true, enumerable: false,
    });
  }
  globalThis.crypto = crypto;
  // `node_crypto.js` hands a parsed key to Web Crypto through
  // `KeyObject.toCryptoKey()`, so it reports the same dictionary. It built
  // a second one by hand, which drifted: it named every EC curve P-256 and
  // left the exponent off an RSA key. The loop below hides this name, and
  // the module is lazy, so it always resolves after this script runs.
  __cello.$$keyAlgorithm = _keyAlgorithm;
  __cello.$$canonicalEcCurve = _canonicalEcCurve;
  // The clone reviver and node:crypto construct and read keys through these;
  // guest modules cannot reach `__cello`, and the slots never leave it.
  __cello.$$makeCryptoKey = _makeKey;
  // Both readers are captured intrinsics: the clone reviver runs under a
  // guest that may have patched `WeakMap.prototype.get`.
  __cello.$$cryptoKeyMaterial = (key) =>
    _KEY_SLOTS_APPLY(_KEY_SLOTS_GET, _KEY_SLOTS, [key])?.material;
  // `$$isCryptoKey` stays the capture-intrinsic version defined above the
  // slot map's first reader: the host storage predicate calls it on every
  // stored value, under a guest that may have patched the prototype.
})();
