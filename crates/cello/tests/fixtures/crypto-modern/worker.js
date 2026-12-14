// Covers the newest-only modern WebCrypto surface (#391: cSHAKE/TurboSHAKE
// 128/256, ML-KEM-512, supports length conversion, flag gating) and the
// crypto items of #396 (randomUUIDv7, invalid EC JWK DataError, fractional
// deriveBits length). The flag-off run checks gating in the same fixture.
const enc = new TextEncoder();
const hex = (bytes) =>
  [...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0")).join("");
async function attempt(fn) {
  try {
    return "OK:" + await fn();
  } catch (error) {
    return "ERR:" + error?.name + ":" + String(error?.message);
  }
}
function seed(length) {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = i;
  return out;
}
async function digestHex(algorithm, data = enc.encode("abc")) {
  return hex(await crypto.subtle.digest(algorithm, data));
}
async function kemRoundtrip(name, seedLen, ctLen) {
  const priv = await crypto.subtle.importKey(
    "raw-seed", seed(seedLen), name, true,
    ["decapsulateBits", "decapsulateKey"]);
  const pub = await crypto.subtle.getPublicKey(
    priv, ["encapsulateBits", "encapsulateKey"]);
  const rawPublic = await crypto.subtle.exportKey("raw-public", pub);
  const spki = await crypto.subtle.exportKey("spki", pub);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", priv);
  const bits = await crypto.subtle.encapsulateBits(name, pub);
  const shared = await crypto.subtle.decapsulateBits(
    name, priv, bits.ciphertext);
  if (hex(bits.sharedKey) !== hex(shared)) return "mismatch";
  if (bits.ciphertext.byteLength !== ctLen) return "bad ct";
  const pubRound = await crypto.subtle.importKey(
    "raw-public", rawPublic, name, true, ["encapsulateBits"]);
  const pubRound2 = await crypto.subtle.importKey(
    "spki", spki, name, true, ["encapsulateBits"]);
  const privRound = await crypto.subtle.importKey(
    "pkcs8", pkcs8, name, true, ["decapsulateBits"]);
  const bitsSpki = await crypto.subtle.encapsulateBits(name, pubRound2);
  const sharedSpki = await crypto.subtle.decapsulateBits(
    name, privRound, bitsSpki.ciphertext);
  if (hex(bitsSpki.sharedKey) !== hex(sharedSpki)) return "spki mismatch";
  const bits2 = await crypto.subtle.encapsulateBits(name, pubRound);
  const shared2 = await crypto.subtle.decapsulateBits(
    name, privRound, bits2.ciphertext);
  if (hex(bits2.sharedKey) !== hex(shared2)) return "roundtrip mismatch";
  const encapsulated = await crypto.subtle.encapsulateKey(
    name, pub, "AES-GCM", true, ["encrypt"]);
  const decapped = await crypto.subtle.decapsulateKey(
    name, priv, encapsulated.ciphertext, "AES-GCM", true, ["encrypt"]);
  if (hex(await crypto.subtle.exportKey("raw-secret", encapsulated.sharedKey)) !==
      hex(await crypto.subtle.exportKey("raw-secret", decapped))) return "key mismatch";
  return `${name}: raw-public=${rawPublic.byteLength} spki=${spki.byteLength} ` +
    `pkcs8=${pkcs8.byteLength} ct=${ctLen} ok`;
}
async function dsaRoundtrip(name, seedLen, sigLen, context) {
  const priv = await crypto.subtle.importKey(
    "raw-seed", seed(seedLen), name, true, ["sign"]);
  const pub = await crypto.subtle.getPublicKey(priv, ["verify"]);
  const rawPublic = await crypto.subtle.exportKey("raw-public", pub);
  const spki = await crypto.subtle.exportKey("spki", pub);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", priv);
  const privRound = await crypto.subtle.importKey(
    "pkcs8", pkcs8, name, true, ["sign"]);
  const pubRound = await crypto.subtle.importKey(
    "spki", spki, name, true, ["verify"]);
  const data = enc.encode("modern dsa");
  const sig = await crypto.subtle.sign({ name, context }, privRound, data);
  if (sig.byteLength !== sigLen) return "bad sig length";
  const verifies = await crypto.subtle.verify(
    { name, context }, pubRound, sig, data);
  const wrongContext = await crypto.subtle.verify(
    { name, context: enc.encode("other") }, pubRound, sig, data);
  const badSig = new Uint8Array(sig); badSig[0] ^= 1;
  const rejects = await crypto.subtle.verify(
    { name, context }, pubRound, badSig, data);
  return `${name}: raw-public=${rawPublic.byteLength} spki=${spki.byteLength} ` +
    `pkcs8=${pkcs8.byteLength} sig=${sigLen} verify=${verifies} ` +
    `wrongContext=${wrongContext} rejects=${rejects}`;
}
export default {
  async fetch() {
    const out = {};
    const modern = typeof crypto.subtle.encapsulateBits === "function";
    out.flags = {
      supports: typeof SubtleCrypto.supports,
      instanceSupports: typeof crypto.subtle.supports,
      encapsulateBits: typeof crypto.subtle.encapsulateBits,
      decapsulateBits: typeof crypto.subtle.decapsulateBits,
      encapsulateKey: typeof crypto.subtle.encapsulateKey,
      decapsulateKey: typeof crypto.subtle.decapsulateKey,
      getPublicKey: typeof crypto.subtle.getPublicKey,
      modern: globalThis.Cloudflare?.compatibilityFlags
        ?.webcrypto_modern_algorithms === true,
    };
    out.sha3_256 = await attempt(() => digestHex("SHA3-256"));
    out.sha3_384 = await attempt(() => digestHex("SHA3-384"));
    out.sha3_512 = await attempt(() => digestHex("SHA3-512"));
    out.cshake256 = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 256 }));
    out.cshake128 = await attempt(() => digestHex(
      { name: "cSHAKE128", outputLength: 256 }));
    out.cshake_custom = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 256,
        customization: enc.encode("Email") }));
    out.cshake_custom_empty = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 256, customization: new Uint8Array() }));
    out.cshake_function_name = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 256,
        functionName: enc.encode("A") }));
    out.cshake_bad_type = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 256, customization: "Email" }));
    out.cshake_missing_length = await attempt(() => digestHex("cSHAKE256"));
    out.cshake_bad_length = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 0 }));
    out.cshake_bad_multiple = await attempt(() => digestHex(
      { name: "cSHAKE256", outputLength: 7 }));
    out.turboshake256 = await attempt(() => digestHex(
      { name: "TurboSHAKE256", outputLength: 256 }));
    out.turboshake128 = await attempt(() => digestHex(
      { name: "TurboSHAKE128", outputLength: 256 }));
    out.turboshake_bad_length = await attempt(() => digestHex(
      { name: "TurboSHAKE256", outputLength: 0 }));
    out.turboshake_customization = await attempt(() => digestHex(
      { name: "TurboSHAKE256", outputLength: 256, customization: "x" }));
    out.shake256 = await attempt(() => digestHex(
      { name: "SHAKE256", outputLength: 256 }));
    out.keccak = await attempt(() => digestHex("Keccak-256"));
    const key = new Uint8Array(32); for (let i = 0; i < 32; i++) key[i] = i;
    const iv = new Uint8Array(12); for (let i = 0; i < 12; i++) iv[i] = i;
    if (!modern) {
      out.chacha = {
        import_raw_secret: await attempt(() => crypto.subtle.importKey(
          "raw-secret", key, "ChaCha20-Poly1305", true, ["encrypt"])),
        generate: await attempt(() => crypto.subtle.generateKey(
          { name: "ChaCha20-Poly1305" }, true, ["encrypt"])),
        encrypt: await attempt(() => crypto.subtle.encrypt(
          { name: "ChaCha20-Poly1305", iv }, key, enc.encode("x"))),
      };
    } else {
    const chacha = await crypto.subtle.importKey(
      "raw-secret", key, "ChaCha20-Poly1305", true,
      ["encrypt", "decrypt", "wrapKey", "unwrapKey"]);
    const ct = await crypto.subtle.encrypt(
      { name: "ChaCha20-Poly1305", iv, additionalData: enc.encode("aad") },
      chacha, enc.encode("hello world"));
    const pt = await crypto.subtle.decrypt(
      { name: "ChaCha20-Poly1305", iv, additionalData: enc.encode("aad") },
      chacha, ct);
    out.chacha = {
      ciphertext: hex(ct),
      plaintext: new TextDecoder().decode(pt),
      jwk: await crypto.subtle.exportKey("jwk", chacha),
      generate: await attempt(async () => {
        const generated = await crypto.subtle.generateKey(
          { name: "ChaCha20-Poly1305" }, true, ["encrypt", "decrypt"]);
        const raw = await crypto.subtle.exportKey("raw-secret", generated);
        return `${generated.type} ${raw.byteLength} ${generated.algorithm.name}`;
      }),
      generate_bad_usages: await attempt(() => crypto.subtle.generateKey(
        { name: "ChaCha20-Poly1305" }, true, ["sign"])),
      raw_not_supported: await attempt(() => crypto.subtle.importKey(
        "raw", key, "ChaCha20-Poly1305", true, ["encrypt"])),
      raw_export: await attempt(async () => hex(
        await crypto.subtle.exportKey("raw", chacha))),
      wrong_aad: await attempt(() => crypto.subtle.decrypt(
        { name: "ChaCha20-Poly1305", iv }, chacha, ct)),
      extractable_false: await attempt(() => crypto.subtle.importKey(
        "raw-secret", key, "ChaCha20-Poly1305", false, ["encrypt"])),
      derive_hkdf: await attempt(async () => {
        const hkdf = await crypto.subtle.importKey(
          "raw", key, "HKDF", false, ["deriveKey"]);
        const derived = await crypto.subtle.deriveKey(
          { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
            info: new Uint8Array() },
          hkdf, { name: "ChaCha20-Poly1305" }, true, ["encrypt"]);
        return (await crypto.subtle.exportKey("raw-secret", derived)).byteLength;
      }),
    };
    }
    out.mlkem512 = await attempt(() => kemRoundtrip("ML-KEM-512", 64, 768));
    out.mlkem768 = await attempt(() => kemRoundtrip("ML-KEM-768", 64, 1088));
    out.mlkem1024 = await attempt(() => kemRoundtrip("ML-KEM-1024", 64, 1568));
    const seed32 = seed(32);
    out.hybrid = await attempt(async () => {
      const hybPriv = await crypto.subtle.importKey(
        "raw-seed", seed32, "MLKEM768-X25519", true,
        ["decapsulateBits", "decapsulateKey"]);
      const hybPub = await crypto.subtle.getPublicKey(
        hybPriv, ["encapsulateBits", "encapsulateKey"]);
      const hybBits = await crypto.subtle.encapsulateBits(
        "MLKEM768-X25519", hybPub);
      const hybShared = await crypto.subtle.decapsulateBits(
        "MLKEM768-X25519", hybPriv, hybBits.ciphertext);
      return `MLKEM768-X25519: raw-public=${
        (await crypto.subtle.exportKey("raw-public", hybPub)).byteLength} ` +
        `ct=${hybBits.ciphertext.byteLength} shared=${
          hex(hybBits.sharedKey) === hex(hybShared)} spki=${
          await attempt(() => crypto.subtle.exportKey("spki", hybPub))}`;
    });
    out.mldsa44 = await attempt(() => dsaRoundtrip(
      "ML-DSA-44", 32, 2420, enc.encode("ctx")));
    out.mldsa65 = await attempt(() => dsaRoundtrip(
      "ML-DSA-65", 32, 3309, new Uint8Array()));
    out.mldsa87 = await attempt(() => dsaRoundtrip(
      "ML-DSA-87", 32, 4627, enc.encode("context-87")));
    out.mldsa_bad_seed = await attempt(() => crypto.subtle.importKey(
      "raw-seed", seed(31), "ML-DSA-44", true, ["sign"]));
    out.mldsa_bad_context = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(32), "ML-DSA-44", true, ["sign"]);
      return crypto.subtle.sign(
        { name: "ML-DSA-44", context: new Uint8Array(256) },
        priv, new Uint8Array());
    });
    out.get_public_key = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "ML-KEM-768" }, true, ["encapsulateBits", "decapsulateBits"]);
      const pub = await crypto.subtle.getPublicKey(pair.privateKey, [
        "encapsulateBits",
      ]);
      const pubFromPrivate = await crypto.subtle.getPublicKey(pair.privateKey, [
        "encapsulateBits",
      ]);
      const a = await crypto.subtle.exportKey("raw-public", pub);
      const b = await crypto.subtle.exportKey("raw-public", pubFromPrivate);
      const publicAsInput = await attempt(() =>
        crypto.subtle.getPublicKey(pair.publicKey, ["encapsulateBits"]));
      const badUsage = await attempt(() =>
        crypto.subtle.getPublicKey(pair.privateKey, ["decapsulateBits"]));
      const emptyUsages = await crypto.subtle.getPublicKey(
        pair.privateKey, []);
      return `${hex(a) === hex(b)} ${publicAsInput} ${badUsage} ` +
        `empty=${emptyUsages.usages.length}`;
    });
    out.ec_bad_jwk = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "EC", crv: "P-256", x: "AA", y: "AA" },
      { name: "ECDSA", namedCurve: "P-256" }, true, ["verify"]));
    out.ec_missing_x = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "EC", crv: "P-256", y: "AA" },
      { name: "ECDSA", namedCurve: "P-256" }, true, ["verify"]));
    out.ec_bad_curve = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "EC", crv: "P-256", x: "AA", y: "AA" },
      { name: "ECDSA", namedCurve: "P-999" }, true, ["verify"]));
    out.okp_bad_jwk = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "OKP", crv: "X25519", x: "AA" },
      { name: "X25519" }, true, ["deriveBits"]));
    out.okp_bad_usage = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "OKP", crv: "X25519", x: "AA" },
      { name: "X25519" }, true, ["deriveKey"]));
    out.derive_bits_frac = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      const bits = await crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey, 2.5);
      return bits.byteLength;
    });
    out.derive_bits_zero_frac = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      const bits = await crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey, 0.2);
      return bits.byteLength;
    });
    out.derive_bits_too_long = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      return crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey, 257);
    });
    out.supports = modern ? {
      digest_sha3: SubtleCrypto.supports("digest", "SHA3-256"),
      digest_cshake: SubtleCrypto.supports(
        "digest", { name: "cSHAKE256", outputLength: 256 }),
      digest_cshake_missing_length: SubtleCrypto.supports("digest", "cSHAKE256"),
      digest_turboshake: SubtleCrypto.supports(
        "digest", { name: "TurboSHAKE256", outputLength: 256 }),
      generate_mlkem512: SubtleCrypto.supports("generateKey", "ML-KEM-512"),
      generate_chacha: SubtleCrypto.supports("generateKey", "ChaCha20-Poly1305"),
      encapsulate_hybrid: SubtleCrypto.supports(
        "encapsulateBits", "MLKEM768-X25519"),
      derive_bits_frac: await attempt(
        () => SubtleCrypto.supports(
          "deriveBits",
          { name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(1),
            iterations: 1 }, 128.5)),
      missing_operation: await attempt(() => SubtleCrypto.supports()),
      missing_algorithm: await attempt(() => SubtleCrypto.supports("digest")),
      numeric_operation: await attempt(
        () => SubtleCrypto.supports(1, "SHA-256")),
      additional_string: SubtleCrypto.supports(
        "deriveBits",
        { name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(1),
          iterations: 1 }, "AES-GCM"),
      additional_aes: SubtleCrypto.supports(
        "deriveKey",
        { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
          info: new Uint8Array() },
        { name: "AES-GCM", length: 128 }),
    } : { supports: typeof SubtleCrypto.supports };
    const nc = await import("node:crypto");
    if (typeof nc.randomUUIDv7 === "function") {
      const before = Date.now();
      const uuid = nc.randomUUIDv7();
      const after = Date.now();
      const ts = parseInt(uuid.slice(0, 8) + uuid.slice(9, 13), 16);
      out.uuidv7 = {
        type: typeof nc.randomUUIDv7,
        uuid,
        valid: /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
          .test(uuid),
        timestamp: ts >= before && ts <= after,
        variant: uuid[19],
        option_true: /^[0-9a-f]{8}-[0-9a-f]{4}-7/.test(
          nc.randomUUIDv7({ disableEntropyCache: true })),
        option_false: /^[0-9a-f]{8}-[0-9a-f]{4}-7/.test(
          nc.randomUUIDv7({ disableEntropyCache: false })),
        bad_string: await attempt(() => nc.randomUUIDv7("x")),
        bad_null: await attempt(() => nc.randomUUIDv7(null)),
        bad_number: await attempt(() => nc.randomUUIDv7(1)),
        bad_bool: await attempt(
          () => nc.randomUUIDv7({ disableEntropyCache: "yes" })),
        bad_array: await attempt(() => nc.randomUUIDv7([])),
        bad_unknown: await attempt(() => nc.randomUUIDv7({ other: true })),
      };
    } else {
      out.uuidv7 = { type: typeof nc.randomUUIDv7 };
    }
    return Response.json(out);
  },
};
