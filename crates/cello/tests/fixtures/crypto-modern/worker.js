// Covers the modern WebCrypto surface (#391: SHA-3, cSHAKE256/TurboSHAKE256,
// ML-KEM-768/1024, ML-DSA-44/65/87, MLKEM768-X25519, ChaCha20-Poly1305,
// supports(), getPublicKey(), flag gating), the crypto items of #396, and
// the review error-string/length/HMAC/deriveBits cases.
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
const decodeBytes = (text) => Uint8Array.from(
  atob(text.replace(/-/g, "+").replace(/_/g, "/")),
  (char) => char.charCodeAt(0));
const encodeBytes = (bytes) => {
  let bin = "";
  for (const byte of new Uint8Array(bytes)) bin += String.fromCharCode(byte);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};
const bytesToBigInt = (bytes) => {
  let value = 0n;
  for (const byte of bytes) value = (value << 8n) | BigInt(byte);
  return value;
};
const bigIntToBytes = (value) => {
  let hex = value.toString(16);
  if (hex.length % 2 !== 0) hex = "0" + hex;
  return Uint8Array.from(hex.match(/../g).map((pair) => parseInt(pair, 16)));
};
const modInverse = (a, m) => {
  let [oldR, r] = [a % m, m];
  let [oldS, s] = [1n, 0n];
  while (r !== 0n) {
    const q = oldR / r;
    [oldR, r] = [r, oldR - q * r];
    [oldS, s] = [s, oldS - q * s];
  }
  if (oldR !== 1n) throw new Error("no inverse");
  return ((oldS % m) + m) % m;
};
const RSA_TINY200_PKCS8_B64 = "MIGiAgEAMA0GCSqGSIb3DQEBAQUABIGNMIGKAgEAAhoAr0SRDnsMnCv+g7NmwQgfu1k7ZQt5x6GXYwIDAQABAhkFb9oUGesVOSQnD7yidANeB7x7OHJw9R8RAg0Ncexct5sF7nR9jijpAg0NCTC4RmTxEPmHE85rAg0HAMf0o04EEOhsXZfBAg0Efo2oisSUhFizZHW/Ag0GHPPyCz7ZuWE9tkp1";
const RSA_TINY200_SPKI_B64 = "MDUwDQYJKoZIhvcNAQEBBQADJAAwIQIaAK9EkQ57DJwr/oOzZsEIH7tZO2ULecehl2MCAwEAAQ==";
// Cello-only stricter RSA JWK refusals (workerd accepts these inputs), plus
// subtle DER keys whose moduli are below the 256-bit policy floor.
async function strictJwkCases() {
  const out = {};
  const pair = await crypto.subtle.generateKey(
    { name: "RSA-OAEP", modulusLength: 1024,
      publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
    true, ["encrypt", "decrypt", "wrapKey", "unwrapKey"]);
  const pub = await crypto.subtle.exportKey("jwk", pair.publicKey);
  const priv = await crypto.subtle.exportKey("jwk", pair.privateKey);
  const alg = { name: "RSA-OAEP", hash: "SHA-256" };
  const importJwk = async (jwk, usages) =>
    crypto.subtle.importKey(
      "jwk", { ...jwk, key_ops: [...usages], ext: true }, alg, true, usages);
  const evenN = decodeBytes(pub.n);
  evenN[evenN.length - 1] &= 0xfe;
  out.evenModulus = await attempt(async () =>
    (await importJwk({ ...pub, n: encodeBytes(evenN) }, ["encrypt"])).type);
  const dOnly = {
    kty: "RSA", n: priv.n, e: priv.e, d: priv.d,
  };
  out.dOnly = await attempt(async () =>
    (await importJwk(dOnly, ["decrypt"])).type);
  const badDp = decodeBytes(priv.dp);
  badDp[badDp.length - 1] ^= 1;
  out.crtMismatch = await attempt(async () =>
    (await importJwk({ ...priv, dp: encodeBytes(badDp) }, ["decrypt"])).type);
  const p = bytesToBigInt(decodeBytes(priv.p));
  const e = bytesToBigInt(decodeBytes(priv.e));
  const pq = {
    kty: "RSA",
    n: encodeBytes(bigIntToBytes(p * p)),
    e: priv.e,
    d: encodeBytes(bigIntToBytes(modInverse(e, p - 1n))),
    p: priv.p,
    q: priv.p,
    dp: priv.dp,
    dq: priv.dq,
    qi: priv.qi,
  };
  out.pqEqual = await attempt(async () =>
    (await importJwk(pq, ["decrypt"])).type);
  out.spkiBits200 = await attempt(async () => {
    const der = Uint8Array.from(atob(RSA_TINY200_SPKI_B64),
      (char) => char.charCodeAt(0));
    return (await crypto.subtle.importKey("spki", der, alg, true, ["encrypt"])).type;
  });
  out.pkcs8Bits200 = await attempt(async () => {
    const der = Uint8Array.from(atob(RSA_TINY200_PKCS8_B64),
      (char) => char.charCodeAt(0));
    return (await crypto.subtle.importKey("pkcs8", der, alg, true, ["decrypt"])).type;
  });
  return out;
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
  const sigAgain = await crypto.subtle.sign({ name, context }, privRound, data);
  const a = new Uint8Array(sig);
  const b = new Uint8Array(sigAgain);
  let same = a.byteLength === b.byteLength;
  for (let i = 0; same && i < a.byteLength; i++) {
    if (a[i] !== b[i]) same = false;
  }
  const verifies = await crypto.subtle.verify(
    { name, context }, pubRound, sig, data);
  const wrongContext = await crypto.subtle.verify(
    { name, context: enc.encode("other") }, pubRound, sig, data);
  const badSig = new Uint8Array(sig); badSig[0] ^= 1;
  const rejects = await crypto.subtle.verify(
    { name, context }, pubRound, badSig, data);
  return `${name}: raw-public=${rawPublic.byteLength} spki=${spki.byteLength} ` +
    `pkcs8=${pkcs8.byteLength} sig=${sigLen} verify=${verifies} ` +
    `wrongContext=${wrongContext} rejects=${rejects} randomized=${!same}`;
}
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/strict") {
      return Response.json(await strictJwkCases());
    }
    if (url.pathname === "/huge") {
      return Response.json({
        result: await attempt(() => crypto.subtle.digest(
          { name: "cSHAKE256", outputLength: 4294967288 },
          new Uint8Array([1]))),
      });
    }
    if (url.pathname === "/rsa-pss-salt") {
      const pair = await crypto.subtle.generateKey(
        { name: "RSA-PSS", modulusLength: 1024,
          publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
        false, ["sign", "verify"]);
      const sign = (saltLength) => crypto.subtle.sign(
        { name: "RSA-PSS", saltLength }, pair.privateKey,
        new Uint8Array([1, 2, 3]));
      const out = {
        max: await attempt(async () => (await sign(94)).byteLength),
        tooLarge: await attempt(() => sign(95)),
        huge: await attempt(() => sign(Number.MAX_SAFE_INTEGER)),
      };
      out.after = await attempt(async () => (await sign(32)).byteLength);
      return Response.json(out);
    }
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
    out.cshake_missing_object_length = await attempt(() => digestHex(
      { name: "cSHAKE256" }));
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
    out.turboshake_domain_null = await attempt(() => digestHex(
      { name: "TurboSHAKE256", outputLength: 256, domainSeparation: null }));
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
    out.mlkem512 = await attempt(() => crypto.subtle.generateKey(
      { name: "ML-KEM-512" }, true,
      ["encapsulateBits", "decapsulateBits"]));
    out.mlkem512_import = await attempt(() => crypto.subtle.importKey(
      "raw-seed", seed(64), "ML-KEM-512", true, ["decapsulateBits"]));
    out.mlkem768 = await attempt(() => kemRoundtrip("ML-KEM-768", 64, 1088));
    out.mlkem1024 = await attempt(() => kemRoundtrip("ML-KEM-1024", 64, 1568));
    out.mlkem_padded_priv = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(64), "ML-KEM-768", true, ["decapsulateBits"]);
      const jwk = await crypto.subtle.exportKey("jwk", priv);
      return crypto.subtle.importKey(
        "jwk", { ...jwk, priv: jwk.priv + "=" }, "ML-KEM-768", true,
        ["decapsulateBits"]);
    });
    out.mlkem_padded_pub = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(64), "ML-KEM-768", true, ["decapsulateBits"]);
      const pub = await crypto.subtle.getPublicKey(priv, ["encapsulateBits"]);
      const jwk = await crypto.subtle.exportKey("jwk", pub);
      const imported = await crypto.subtle.importKey(
        "jwk", { ...jwk, pub: jwk.pub + "=" }, "ML-KEM-768", true,
        ["encapsulateBits"]);
      return imported.type;
    });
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
    out.hmac_length_direct = await attempt(() => crypto.subtle.importKey(
      "raw", key, { name: "HMAC", hash: "SHA-256", length: 128 }, true,
      ["sign"]));
    out.hmac_length_valid = await attempt(async () => {
      const imported = await crypto.subtle.importKey(
        "raw", key, { name: "HMAC", hash: "SHA-256", length: 249 }, true,
        ["sign"]);
      return imported.algorithm.length;
    });
    out.hmac_length_encap = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(64), "ML-KEM-768", true,
        ["decapsulateBits", "decapsulateKey"]);
      const pub = await crypto.subtle.getPublicKey(
        priv, ["encapsulateBits", "encapsulateKey"]);
      return crypto.subtle.encapsulateKey(
        "ML-KEM-768", pub,
        { name: "HMAC", hash: "SHA-256", length: 128 }, true, ["sign"]);
    });
    out.hmac_length_decap = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(64), "ML-KEM-768", true,
        ["decapsulateBits", "decapsulateKey"]);
      const pub = await crypto.subtle.getPublicKey(
        priv, ["encapsulateBits"]);
      const bits = await crypto.subtle.encapsulateBits("ML-KEM-768", pub);
      return crypto.subtle.decapsulateKey(
        "ML-KEM-768", priv, bits.ciphertext,
        { name: "HMAC", hash: "SHA-256", length: 12 }, true, ["sign"]);
    });
    out.ec_missing_named_curve = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
      const jwk = await crypto.subtle.exportKey("jwk", pair.publicKey);
      return crypto.subtle.importKey("jwk", jwk, { name: "ECDH" }, true, []);
    });
    out.ec_spki_bad_curve = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
      const spki = await crypto.subtle.exportKey("spki", pair.publicKey);
      return crypto.subtle.importKey(
        "spki", spki, { name: "ECDH", namedCurve: "P-999" }, true, []);
    });
    out.ec_kty_oct = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "oct", crv: "P-256", x: "AA", y: "AA" },
      { name: "ECDSA", namedCurve: "P-256" }, true, ["verify"]));
    out.ec_p384_as_256 = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "ECDSA", namedCurve: "P-384" }, true, ["sign", "verify"]);
      const jwk = await crypto.subtle.exportKey("jwk", pair.publicKey);
      return crypto.subtle.importKey(
        "jwk", jwk, { name: "ECDSA", namedCurve: "P-256" }, true, ["verify"]);
    });
    out.okp_crv_mismatch = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        "Ed25519", true, ["sign", "verify"]);
      const jwk = await crypto.subtle.exportKey("jwk", pair.publicKey);
      return crypto.subtle.importKey(
        "jwk", { ...jwk, crv: "X25519" }, "Ed25519", true, ["verify"]);
    });
    out.okp_crv_mismatch_x = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      const jwk = await crypto.subtle.exportKey("jwk", pair.publicKey);
      return crypto.subtle.importKey(
        "jwk", { ...jwk, crv: "Ed25519" }, "X25519", true, []);
    });
    const b64url = (bytes) => btoa(
      String.fromCharCode(...new Uint8Array(bytes)))
      .replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    out.chacha_missing_k = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "oct", alg: "C20P" }, "ChaCha20-Poly1305", true,
      ["encrypt"]));
    out.chacha_ext_false = await attempt(() => crypto.subtle.importKey(
      "jwk", { kty: "oct", alg: "C20P", k: b64url(key), ext: false },
      "ChaCha20-Poly1305", true, ["encrypt"]));
    out.hybrid_padded_pub = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(32), "MLKEM768-X25519", true, ["decapsulateBits"]);
      const pub = await crypto.subtle.getPublicKey(priv, ["encapsulateBits"]);
      const jwk = await crypto.subtle.exportKey("jwk", pub);
      return crypto.subtle.importKey(
        "jwk", { ...jwk, pub: jwk.pub + "=" }, "MLKEM768-X25519", true,
        ["encapsulateBits"]);
    });
    out.hybrid_import_spki = await attempt(() => crypto.subtle.importKey(
      "spki", new Uint8Array([1]), "MLKEM768-X25519", true,
      ["encapsulateBits"]));
    out.hybrid_encap_failed = await attempt(async () => {
      const bad = await crypto.subtle.importKey(
        "raw-public", new Uint8Array(1216).fill(0xff), "MLKEM768-X25519",
        true, ["encapsulateBits"]);
      return crypto.subtle.encapsulateBits("MLKEM768-X25519", bad);
    });
    out.hybrid_ext_false = await attempt(async () => {
      const priv = await crypto.subtle.importKey(
        "raw-seed", seed(32), "MLKEM768-X25519", true, ["decapsulateBits"]);
      const pub = await crypto.subtle.getPublicKey(priv, ["encapsulateBits"]);
      const jwk = await crypto.subtle.exportKey("jwk", pub);
      return crypto.subtle.importKey(
        "jwk", { ...jwk, ext: false }, "MLKEM768-X25519", true,
        ["encapsulateBits"]);
    });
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
    out.derive_bits_neg_frac = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      const bits = await crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey, -0.5);
      return bits.byteLength;
    });
    out.derive_bits_neg_one = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      return crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey, -1);
    });
    out.derive_bits_over = await attempt(async () => {
      const pair = await crypto.subtle.generateKey(
        { name: "X25519" }, true, ["deriveBits"]);
      return crypto.subtle.deriveBits(
        { name: "X25519", public: pair.publicKey }, pair.privateKey,
        4294967296);
    });
    out.hkdf_zero = await attempt(async () => {
      const hkdf = await crypto.subtle.importKey(
        "raw", key, "HKDF", false, ["deriveBits"]);
      const bits = await crypto.subtle.deriveBits(
        { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
          info: new Uint8Array() }, hkdf, 0);
      return bits.byteLength;
    });
    out.hkdf_missing = await attempt(async () => {
      const hkdf = await crypto.subtle.importKey(
        "raw", key, "HKDF", false, ["deriveBits"]);
      return crypto.subtle.deriveBits(
        { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
          info: new Uint8Array() }, hkdf);
    });
    out.pbkdf2_zero = await attempt(async () => {
      const pbkdf2 = await crypto.subtle.importKey(
        "raw", key, "PBKDF2", false, ["deriveBits"]);
      const bits = await crypto.subtle.deriveBits(
        { name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(1),
          iterations: 1 }, pbkdf2, 0);
      return bits.byteLength;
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
      length: SubtleCrypto.supports.length,
      third_bool_digest: SubtleCrypto.supports("digest", "SHA-256", true),
      third_object_digest: SubtleCrypto.supports("digest", "SHA-256", {}),
      third_bool_x25519: await attempt(async () => {
        const pair = await crypto.subtle.generateKey(
          { name: "X25519" }, true, ["deriveBits"]);
        return SubtleCrypto.supports(
          "deriveBits", { name: "X25519", public: pair.publicKey }, true);
      }),
      rsa_raw_sign: SubtleCrypto.supports("sign", { name: "RSA-RAW" }),
      rsa_raw_verify: SubtleCrypto.supports("verify", { name: "RSA-RAW" }),
      rsa_raw_import: SubtleCrypto.supports(
        "importKey", { name: "RSA-RAW", hash: "SHA-256" }),
      rsa_raw_export: SubtleCrypto.supports("exportKey", "RSA-RAW"),
      rsa_raw_generate: SubtleCrypto.supports(
        "generateKey", { name: "RSA-RAW", modulusLength: 1024,
          publicExponent: new Uint8Array([1, 0, 1]) }),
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
      undefined_operation: SubtleCrypto.supports(undefined, "SHA-256"),
      undefined_algorithm: SubtleCrypto.supports("digest", undefined),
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
