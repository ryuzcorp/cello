// Modern WebCrypto (#391): the flag-gated algorithms workerd implements on
// both the pinned and newest harness binaries. cSHAKE/TurboSHAKE and the
// #396 fixes arrived after the pinned baseline, so they live in the
// newest-only probe and the dedicated conformance test instead.
const enc = new TextEncoder();
const hex = (bytes) =>
  [...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0")).join("");
const b64url = (bytes) => {
  let bin = "";
  for (const byte of new Uint8Array(bytes)) bin += String.fromCharCode(byte);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};
async function sha256Hex(bytes) {
  return hex(await crypto.subtle.digest("SHA-256", bytes));
}
function errorInfo(error) {
  return { name: error?.name, message: String(error?.message) };
}
async function attempt(fn) {
  try {
    return { ok: true, value: await fn() };
  } catch (error) {
    return { ok: false, error: errorInfo(error) };
  }
}
function seedBytes(length, generator = (i) => i) {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = generator(i);
  return out;
}
async function jwkShape(jwk) {
  return {
    kty: jwk.kty,
    alg: jwk.alg,
    ext: jwk.ext,
    key_ops: jwk.key_ops,
    pubLen: jwk.pub?.length,
    privLen: jwk.priv?.length,
    pubHash: jwk.pub ? await sha256Hex(enc.encode(jwk.pub)) : null,
  };
}
async function kemShape(name, seedLen, ctLen) {
  const seed = seedBytes(seedLen);
  const priv = await crypto.subtle.importKey(
    "raw-seed", seed, name, true,
    ["decapsulateKey", "decapsulateBits"]);
  const pub = await crypto.subtle.getPublicKey(
    priv, ["encapsulateKey", "encapsulateBits"]);
  const rawPublic = await crypto.subtle.exportKey("raw-public", pub);
  const spki = await attempt(async () => {
    const bytes = await crypto.subtle.exportKey("spki", pub);
    return { len: bytes.byteLength, hash: await sha256Hex(bytes) };
  });
  const pkcs8 = await attempt(async () => {
    const bytes = await crypto.subtle.exportKey("pkcs8", priv);
    return { len: bytes.byteLength, hash: await sha256Hex(bytes) };
  });
  const pubJwk = await crypto.subtle.exportKey("jwk", pub);
  const privJwk = await crypto.subtle.exportKey("jwk", priv);
  const pubRound = await crypto.subtle.importKey(
    "raw-public", rawPublic, name, true, ["encapsulateBits"]);
  const privRound = await crypto.subtle.importKey(
    "raw-seed", await crypto.subtle.exportKey("raw-seed", priv), name, true,
    ["decapsulateBits"]);
  const bits = await crypto.subtle.encapsulateBits(name, pubRound);
  const shared = await crypto.subtle.decapsulateBits(
    name, privRound, bits.ciphertext);
  const key = await crypto.subtle.encapsulateKey(
    name, pub, "AES-GCM", true, ["encrypt"]);
  const decapped = await crypto.subtle.decapsulateKey(
    name, priv, key.ciphertext, "AES-GCM", true, ["encrypt"]);
  return {
    type: pub.type,
    usages: pub.usages,
    privUsages: priv.usages,
    algorithm: pub.algorithm,
    rawPublicLen: rawPublic.byteLength,
    rawPublicHash: await sha256Hex(rawPublic),
    spki, pkcs8,
    pubJwk: await jwkShape(pubJwk),
    privJwk: await jwkShape(privJwk),
    ciphertextLen: bits.ciphertext.byteLength,
    sharedLen: bits.sharedKey.byteLength,
    decapMatches: hex(bits.sharedKey) === hex(shared),
    encappedKeyAlgorithm: key.sharedKey.algorithm,
    decappedKeyMatches:
      hex(await crypto.subtle.exportKey("raw-secret", key.sharedKey)) ===
      hex(await crypto.subtle.exportKey("raw-secret", decapped)),
    ciphertextExpected: bits.ciphertext.byteLength === ctLen,
  };
}
async function dsaShape(name, sigLen) {
  const seed = seedBytes(32);
  const priv = await crypto.subtle.importKey(
    "raw-seed", seed, name, true, ["sign"]);
  const pub = await crypto.subtle.getPublicKey(priv, ["verify"]);
  const rawPublic = await crypto.subtle.exportKey("raw-public", pub);
  const spki = await crypto.subtle.exportKey("spki", pub);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", priv);
  const pubJwk = await crypto.subtle.exportKey("jwk", pub);
  const privJwk = await crypto.subtle.exportKey("jwk", priv);
  const data = enc.encode("modern dsa message");
  const context = enc.encode("ctx");
  const sig = await crypto.subtle.sign(name, priv, data);
  const sigCtx = await crypto.subtle.sign({ name, context }, priv, data);
  const pubRound = await crypto.subtle.importKey(
    "raw-public", rawPublic, name, true, ["verify"]);
  const privRound = await crypto.subtle.importKey(
    "jwk", privJwk, name, true, ["sign"]);
  return {
    type: pub.type,
    usages: pub.usages,
    privUsages: priv.usages,
    algorithm: pub.algorithm,
    rawPublicLen: rawPublic.byteLength,
    rawPublicHash: await sha256Hex(rawPublic),
    spkiLen: spki.byteLength,
    spkiHash: await sha256Hex(spki),
    pkcs8Len: pkcs8.byteLength,
    pkcs8Hash: await sha256Hex(pkcs8),
    pubJwk: await jwkShape(pubJwk),
    privJwk: await jwkShape(privJwk),
    signatureLen: sig.byteLength,
    signatureExpected: sig.byteLength === sigLen,
    verifies: await crypto.subtle.verify(name, pubRound, sig, data),
    verifiesCtx: await crypto.subtle.verify(
      { name, context }, pub, sigCtx, data),
    crossContextRejects: await crypto.subtle.verify(
      name, pub, sigCtx, data),
    roundtripSigns: await crypto.subtle.verify(
      name, pubRound, await crypto.subtle.sign(name, privRound, data), data),
  };
}
export default {
  async fetch() {
    const out = {};
    const key = new Uint8Array(32);
    const iv = new Uint8Array(12);
    for (let i = 0; i < 32; i++) key[i] = i;
    for (let i = 0; i < 12; i++) iv[i] = i;
    const chacha = await crypto.subtle.importKey(
      "raw-secret", key, "ChaCha20-Poly1305", true,
      ["encrypt", "decrypt", "wrapKey", "unwrapKey"]);
    const plaintext = enc.encode("hello world");
    const aad = enc.encode("aad");
    const ciphertext = await crypto.subtle.encrypt(
      { name: "ChaCha20-Poly1305", iv, additionalData: aad }, chacha, plaintext);
    const decrypted = await crypto.subtle.decrypt(
      { name: "ChaCha20-Poly1305", iv, additionalData: aad }, chacha, ciphertext);
    out.digest = {
      sha3_256: hex(await crypto.subtle.digest("SHA3-256", enc.encode("abc"))),
      sha3_384: hex(await crypto.subtle.digest("SHA3-384", enc.encode("abc"))),
      sha3_512: hex(await crypto.subtle.digest("SHA3-512", enc.encode("abc"))),
    };
    out.chacha = {
      ciphertext: hex(ciphertext),
      plaintext: new TextDecoder().decode(decrypted),
      jwk: await crypto.subtle.exportKey("jwk", chacha),
      generate: await attempt(async () => {
        const generated = await crypto.subtle.generateKey(
          { name: "ChaCha20-Poly1305" }, true, ["encrypt", "decrypt"]);
        return {
          type: generated.type,
          algorithm: generated.algorithm,
          usages: generated.usages,
          rawSecretLen: (await crypto.subtle.exportKey(
            "raw-secret", generated)).byteLength,
        };
      }),
      decryptWrongAad: await attempt(
        () => crypto.subtle.decrypt(
          { name: "ChaCha20-Poly1305", iv }, chacha, ciphertext)),
      importRaw: await attempt(
        () => crypto.subtle.importKey(
          "raw", key, "ChaCha20-Poly1305", true, ["encrypt"])),
      exportRaw: await attempt(
        () => crypto.subtle.exportKey("raw", chacha)),
      wrapBytes: (await crypto.subtle.wrapKey(
        "raw-secret", chacha, chacha,
        { name: "ChaCha20-Poly1305", iv })).byteLength,
      unwrapUsages: (await crypto.subtle.unwrapKey(
        "raw-secret",
        await crypto.subtle.wrapKey(
          "raw-secret", chacha, chacha,
          { name: "ChaCha20-Poly1305", iv }),
        chacha, { name: "ChaCha20-Poly1305", iv },
        "ChaCha20-Poly1305", true, ["encrypt"])).usages,
    };
    out.mlKem = {
      "ML-KEM-768": await kemShape("ML-KEM-768", 64, 1088),
      "ML-KEM-1024": await kemShape("ML-KEM-1024", 64, 1568),
    };
    out.mlDsa = {
      "ML-DSA-44": await dsaShape("ML-DSA-44", 2420),
      "ML-DSA-65": await dsaShape("ML-DSA-65", 3309),
      "ML-DSA-87": await dsaShape("ML-DSA-87", 4627),
    };
    out.hybrid = await kemShape("MLKEM768-X25519", 32, 1120);
    out.getPublicKey = {
      publicKey: await attempt(async () => {
        const pair = await crypto.subtle.generateKey(
          { name: "ML-DSA-44" }, true, ["sign", "verify"]);
        return crypto.subtle.getPublicKey(pair.publicKey, ["verify"]);
      }),
      badUsage: await attempt(async () => {
        const pair = await crypto.subtle.generateKey(
          { name: "ML-DSA-44" }, true, ["sign", "verify"]);
        return crypto.subtle.getPublicKey(pair.privateKey, ["sign"]);
      }),
    };
    out.supports = {
      typeof: typeof SubtleCrypto.supports,
      instance: typeof crypto.subtle.supports,
      digestSha3: SubtleCrypto.supports("digest", "SHA3-256"),
      digestSha256: SubtleCrypto.supports("digest", "SHA-256"),
      digestSha3Missing: SubtleCrypto.supports("digest", "SHA3-999"),
      generateChaCha: SubtleCrypto.supports("generateKey", "ChaCha20-Poly1305"),
      generateMlKem: SubtleCrypto.supports("generateKey", "ML-KEM-768"),
      generateMlDsa: SubtleCrypto.supports("generateKey", "ML-DSA-44"),
      generateHybrid: SubtleCrypto.supports(
        "generateKey", "MLKEM768-X25519"),
      generateAes: SubtleCrypto.supports(
        "generateKey", { name: "AES-GCM", length: 256 }),
      generateAesMissingLength: SubtleCrypto.supports(
        "generateKey", { name: "AES-GCM" }),
      encryptChaCha: SubtleCrypto.supports(
        "encrypt", { name: "ChaCha20-Poly1305", iv: new Uint8Array(12) }),
      encryptChaChaMissingIv: SubtleCrypto.supports(
        "encrypt", "ChaCha20-Poly1305"),
      encapsulate: SubtleCrypto.supports("encapsulateBits", "ML-KEM-768"),
      signMlDsa: SubtleCrypto.supports("sign", "ML-DSA-44"),
      importMlDsa: SubtleCrypto.supports("importKey", "ML-DSA-44"),
      exportMlDsa: SubtleCrypto.supports("exportKey", "ML-DSA-44"),
      getPublicKeyMlDsa: SubtleCrypto.supports(
        "getPublicKey", "ML-DSA-44"),
      getPublicKeyAes: SubtleCrypto.supports(
        "getPublicKey", "AES-GCM"),
      importHmac: SubtleCrypto.supports(
        "importKey", { name: "HMAC", hash: "SHA-256" }),
      importHmacMissingHash: SubtleCrypto.supports("importKey", "HMAC"),
      deriveKeyHkdfAes: SubtleCrypto.supports(
        "deriveKey",
        { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
          info: new Uint8Array() },
        { name: "AES-GCM", length: 128 }),
      deriveKeyHkdfChaCha: SubtleCrypto.supports(
        "deriveKey",
        { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(1),
          info: new Uint8Array() },
        { name: "ChaCha20-Poly1305" }),
      deriveBitsPbkdf2: SubtleCrypto.supports(
        "deriveBits",
        { name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(1),
          iterations: 1 },
        128),
      wrapAesHmac: SubtleCrypto.supports(
        "wrapKey", { name: "AES-GCM", iv: new Uint8Array(12) },
        { name: "HMAC", hash: "SHA-256" }),
      unwrapAesHmac: SubtleCrypto.supports(
        "unwrapKey", { name: "AES-GCM", iv: new Uint8Array(12) },
        { name: "HMAC", hash: "SHA-256" }),
      bogusOperation: SubtleCrypto.supports("bogus", "SHA-256"),
      nullAlgorithm: SubtleCrypto.supports("digest", null),
      fractionalLength: await attempt(
        () => SubtleCrypto.supports(
          "deriveBits", { name: "PBKDF2", hash: "SHA-256",
            salt: new Uint8Array(1), iterations: 1 }, 128.5)),
    };
    return Response.json(out);
  },
};
