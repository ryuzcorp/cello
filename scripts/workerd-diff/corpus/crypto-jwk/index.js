// Asymmetric/symmetric JWK export field parity and import validation order
// (#399). Fixed keys make every exported JWK -- and its JSON field order --
// byte-for-byte comparable between workerd and cello.
import {
  createPrivateKey, createPublicKey, createSecretKey,
} from "node:crypto";
const KEYS = {"rsa":{"pub":{"kty":"RSA","n":"rwHCssnd63GCRNS5dpKA8ly54THsxUb9C7OALuwFYGVXmLAVEN-ekA0qGJEitBCI5w_F_3XadEiYrQPDf-dNLmFPKkvAaaoITLt09j_v1Q8qFB7jaz6wB-eOKKotf94SH6E3RvzJqorrTUbDT9fP3o0Arlt6QVW77keIWxolf9U","e":"AQAB"},"priv":{"kty":"RSA","n":"rwHCssnd63GCRNS5dpKA8ly54THsxUb9C7OALuwFYGVXmLAVEN-ekA0qGJEitBCI5w_F_3XadEiYrQPDf-dNLmFPKkvAaaoITLt09j_v1Q8qFB7jaz6wB-eOKKotf94SH6E3RvzJqorrTUbDT9fP3o0Arlt6QVW77keIWxolf9U","e":"AQAB","d":"eh1-YAcgBQPlZGYTK7u6omM1iP-vOVD5jUqpbRRgBA1y_CYR7P48xEOLVi0fzAmlnaWSAVmZH37wmfmAVyVs4oH-VT02IpOSsJMao_nOBAUwo1lZa_nAT8WmD9zIgbyYNKAQ62nFa4PXRgMWvdwmVo-osrkP-Uh2qevnBxKJF8E","p":"4y9rKoK3K7xc8BLd8rNumC8V5xsAqWbwLF7QyNXelDGmdgK7K4S9pRhrkk8C0xE9IOteV5p0cdZErMq69YdyTQ","q":"xTQjm04RNAaFDS_2tfQebuSkexb-pUteQYdKspinhMe2OEjv8NZ0-ttegaF41dToK7LF6XVmwajao_Mo_B63qQ","dp":"DDWGKtivg1gyHmzFJL_j16XgJXVcCb6QdbH6wnBL7-bjLUBkUqhlkLPJRCme2zz37gb4IPkZ_Owo8KhMd9l5mQ","dq":"BBq1swHI8eBA3Klm5RqTl5NCqR0tZ5tN9uct8tGiiuztKfa6p7SO8rmmGeSWczzfKCmsXNOIs_cjtc3VyImLIQ","qi":"eZ9Hd2GT7Cj0D7dm1mb0CqG-uRBObE6hHIEwJphm23WXWAyHFRGExN30-DW20yHpKsFYfJSoKgWsMlRR3nbJlQ"}},"ec256":{"pub":{"kty":"EC","x":"uUcKQHohrCsop9500xKBrdTbikciOIqZg1X5IgRg-48","y":"cJvu2ukHL6r44396GEY8kvltDaBANV9Ua6BnX6Tx2Z4","crv":"P-256"},"priv":{"kty":"EC","x":"uUcKQHohrCsop9500xKBrdTbikciOIqZg1X5IgRg-48","y":"cJvu2ukHL6r44396GEY8kvltDaBANV9Ua6BnX6Tx2Z4","crv":"P-256","d":"En9DiFi2XafJ8aEbgvXI2Zjr7YjzndlbHYokX67t6no"}},"ec384":{"pub":{"kty":"EC","x":"rhNWWknuDKiex1YcedW_m_St28k5ueRw9W5d_d41gfV_FdiF6xXxNZmEMzXfdUfr","y":"XzgRsQ1d4psEjrEPFUMfFppYcKzaIXXQym2K7lZpjuRiMGN8dg5I9TbSQY-mpShJ","crv":"P-384"},"priv":{"kty":"EC","x":"rhNWWknuDKiex1YcedW_m_St28k5ueRw9W5d_d41gfV_FdiF6xXxNZmEMzXfdUfr","y":"XzgRsQ1d4psEjrEPFUMfFppYcKzaIXXQym2K7lZpjuRiMGN8dg5I9TbSQY-mpShJ","crv":"P-384","d":"3P1H-kZ1NgA9IKlpYaulSPDbHFefw3-gAbNwh0RgMon3Y8763v_KpxCzB5I7B79a"}},"ec521":{"pub":{"kty":"EC","x":"AUvashpOmUtG74Bo5cuv7mTSoQE_mVNMrMmlzWcyFo9Bz6h9ff7Kex8pZ-LVMtYIdmr6l_aj26eDke_j9djxnSxm","y":"AIA6mn_KhnZ6L-LwCPNiX-OL9afjYPrhYAEusUZSM4BZ3gNtPNl0TAULeTbzLVyBJWfplD0c8FHcXK-dStFHb3Pu","crv":"P-521"},"priv":{"kty":"EC","x":"AUvashpOmUtG74Bo5cuv7mTSoQE_mVNMrMmlzWcyFo9Bz6h9ff7Kex8pZ-LVMtYIdmr6l_aj26eDke_j9djxnSxm","y":"AIA6mn_KhnZ6L-LwCPNiX-OL9afjYPrhYAEusUZSM4BZ3gNtPNl0TAULeTbzLVyBJWfplD0c8FHcXK-dStFHb3Pu","crv":"P-521","d":"AV4v-GFdvpmFWLoCO2wGpivxecLmOhg_T3I-rCDlVHCRYFlmVxr0HJTB-NLWoqH-h7_qJvY3onifohr7M2Wk_UjN"}},"ed25519":{"pub":{"kty":"OKP","crv":"Ed25519","x":"4bu4i9qikVrZYw6N5AbtaC7HIN3le5qkUygAkajbWp4"},"priv":{"kty":"OKP","crv":"Ed25519","x":"4bu4i9qikVrZYw6N5AbtaC7HIN3le5qkUygAkajbWp4","d":"py8blRj_4X41ZNE1effdtKzAICO8VYhkHXJnwJfKKMg"}},"x25519":{"pub":{"kty":"OKP","crv":"X25519","x":"kBzvHxxJURrOrv9XVnxjtqgNOGbVB5TwzlqzbwzH-CM"},"priv":{"kty":"OKP","crv":"X25519","x":"kBzvHxxJURrOrv9XVnxjtqgNOGbVB5TwzlqzbwzH-CM","d":"oB2B3434ug2tSzBvheMwdLqGG4JaM85PiFv0wcR-VXY"}}};

const enc = new TextEncoder();
const b64url = (bytes) => {
  let bin = "";
  for (const byte of new Uint8Array(bytes)) bin += String.fromCharCode(byte);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};
const unb64url = (text) => Uint8Array.from(
  atob(String(text).replace(/-/g, "+").replace(/_/g, "/")),
  (char) => char.charCodeAt(0));
const leadingZero = (text) => b64url([0, ...unb64url(text)]);
const rsaPublicJwk = (bits, lowBit = 1, eBytes = [1, 0, 1]) => {
  const bytes = new Uint8Array(Math.ceil(bits / 8));
  const top = Math.floor((bits - 1) / 8);
  bytes[top] |= 1 << ((bits - 1) % 8);
  bytes[bytes.length - 1] = lowBit;
  return { kty: "RSA", n: b64url(bytes), e: b64url(eBytes) };
};
const hex = (bytes) =>
  [...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0")).join("");
const seedBytes = (length, start = 0) => {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = (start + i) & 255;
  return out;
};
const errorInfo = (error) => ({
  name: error?.name,
  message: String(error?.message),
});
async function attempt(fn) {
  try {
    return { ok: true, value: await fn() };
  } catch (error) {
    return { ok: false, error: errorInfo(error) };
  }
}
function shape(jwk) {
  const parsed = JSON.parse(JSON.stringify(jwk));
  return {
    keys: Object.keys(parsed),
    kty: parsed.kty,
    key_ops: parsed.key_ops,
    alg: parsed.alg ?? null,
    ext: parsed.ext,
    crv: parsed.crv ?? null,
  };
}
async function importFixed(algorithm, jwk, usages, keyOps = usages) {
  return crypto.subtle.importKey(
    "jwk", { ...jwk, key_ops: [...keyOps], ext: true },
    algorithm, true, usages);
}
async function exportPair(algorithm, pubJwk, privJwk, pubUsages, privUsages,
    { pubRequest = pubUsages, privRequest = privUsages } = {}) {
  const pub = await importFixed(algorithm, pubJwk, pubRequest, pubUsages);
  const priv = await importFixed(algorithm, privJwk, privRequest, privUsages);
  const pubExport = await crypto.subtle.exportKey("jwk", pub);
  const privExport = await crypto.subtle.exportKey("jwk", priv);
  const spki = await crypto.subtle.exportKey("spki", pub);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", priv);
  const pubRound = await crypto.subtle.importKey(
    "spki", spki, algorithm, true, pubRequest);
  const privRound = await crypto.subtle.importKey(
    "pkcs8", pkcs8, algorithm, true, privRequest);
  return {
    pub: JSON.stringify(pubExport),
    priv: JSON.stringify(privExport),
    pubRound: JSON.stringify(await crypto.subtle.exportKey("jwk", pubRound)),
    privRound: JSON.stringify(await crypto.subtle.exportKey("jwk", privRound)),
  };
}

export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/export") return Response.json(await exportCases());
    if (path === "/import") return Response.json(await importCases());
    return Response.json({ routes: ["/export", "/import"] });
  },
};

async function exportCases() {
  const out = {};
  const rsa = KEYS.rsa;
  for (const [label, name, hash, pubUsages, privUsages, opts] of [
    ["RSASSA-SHA-1", "RSASSA-PKCS1-v1_5", "SHA-1", ["verify"], ["sign"], {}],
    ["RSASSA-SHA-256", "RSASSA-PKCS1-v1_5", "SHA-256", ["verify"], ["sign"], {}],
    ["RSASSA-SHA-384", "RSASSA-PKCS1-v1_5", "SHA-384", ["verify"], ["sign"], {}],
    ["RSASSA-SHA-512", "RSASSA-PKCS1-v1_5", "SHA-512", ["verify"], ["sign"], {}],
    ["PSS-SHA-1", "RSA-PSS", "SHA-1", ["verify"], ["sign"], {}],
    ["PSS-SHA-256", "RSA-PSS", "SHA-256", ["verify"], ["sign"], {}],
    ["PSS-SHA-384", "RSA-PSS", "SHA-384", ["verify"], ["sign"], {}],
    ["PSS-SHA-512", "RSA-PSS", "SHA-512", ["verify"], ["sign"], {}],
    ["OAEP-SHA-1", "RSA-OAEP", "SHA-1",
      ["encrypt", "wrapKey"], ["decrypt", "unwrapKey"],
      { pubRequest: ["wrapKey", "encrypt"], privRequest: ["unwrapKey", "decrypt"] }],
    ["OAEP-SHA-256", "RSA-OAEP", "SHA-256",
      ["encrypt", "wrapKey"], ["decrypt", "unwrapKey"],
      { pubRequest: ["wrapKey", "encrypt"], privRequest: ["unwrapKey", "decrypt"] }],
    ["OAEP-SHA-384", "RSA-OAEP", "SHA-384",
      ["encrypt", "wrapKey"], ["decrypt", "unwrapKey"], {}],
    ["OAEP-SHA-512", "RSA-OAEP", "SHA-512",
      ["encrypt", "wrapKey"], ["decrypt", "unwrapKey"], {}],
  ]) {
    out[label] = await exportPair(
      { name, modulusLength: 1024, publicExponent: new Uint8Array([1, 0, 1]), hash },
      rsa.pub, rsa.priv, pubUsages, privUsages, opts);
  }
  for (const [label, curve, key] of [
    ["ECDSA-P-256", "P-256", KEYS.ec256],
    ["ECDSA-P-384", "P-384", KEYS.ec384],
    ["ECDSA-P-521", "P-521", KEYS.ec521],
  ]) {
    out[label] = await exportPair(
      { name: "ECDSA", namedCurve: curve }, key.pub, key.priv,
      ["verify"], ["sign"]);
  }
  for (const [label, curve, key, privRequest] of [
    ["ECDH-P-256", "P-256", KEYS.ec256, ["deriveKey", "deriveBits"]],
    ["ECDH-P-384", "P-384", KEYS.ec384, ["deriveBits", "deriveKey"]],
    ["ECDH-P-521", "P-521", KEYS.ec521, ["deriveKey", "deriveBits"]],
  ]) {
    out[label] = await exportPair(
      { name: "ECDH", namedCurve: curve }, key.pub, key.priv,
      [], ["deriveKey", "deriveBits"], { privRequest });
  }
  out.Ed25519 = await exportPair(
    "Ed25519", KEYS.ed25519.pub, KEYS.ed25519.priv,
    ["verify"], ["sign"]);
  out["NODE-ED25519"] = await exportPair(
    { name: "NODE-ED25519", namedCurve: "NODE-ED25519" },
    KEYS.ed25519.pub, KEYS.ed25519.priv, ["verify"], ["sign"]);
  out.X25519 = await exportPair(
    "X25519", KEYS.x25519.pub, KEYS.x25519.priv,
    [], ["deriveKey", "deriveBits"], { privRequest: ["deriveBits", "deriveKey"] });

  // Raw public round trips and point encodings.
  for (const [label, algorithm, key] of [
    ["raw-Ed25519", "Ed25519", KEYS.ed25519],
    ["raw-NODE-ED25519",
      { name: "NODE-ED25519", namedCurve: "NODE-ED25519" }, KEYS.ed25519],
    ["raw-X25519", "X25519", KEYS.x25519],
    ["raw-ECDSA-P-256", { name: "ECDSA", namedCurve: "P-256" }, KEYS.ec256],
    ["raw-ECDH-P-384", { name: "ECDH", namedCurve: "P-384" }, KEYS.ec384],
  ]) {
    const usages = label.startsWith("raw-ECDH") || label === "raw-X25519"
      ? [] : ["verify"];
    const key_ops = usages;
    const imported = await importFixed(algorithm, key.pub, usages, key_ops);
    const raw = await crypto.subtle.exportKey("raw", imported);
    const round = await crypto.subtle.importKey("raw", raw, algorithm, true, usages);
    out[label] = {
      raw: hex(raw),
      roundTrip: JSON.stringify(await crypto.subtle.exportKey("jwk", round)),
    };
  }

  // Modern AKP families from fixed seeds.
  out["ML-KEM-768"] = await modernKem("ML-KEM-768", 64);
  out["ML-KEM-1024"] = await modernKem("ML-KEM-1024", 64);
  out["ML-DSA-44"] = await modernDsa("ML-DSA-44");
  out["ML-DSA-65"] = await modernDsa("ML-DSA-65");
  out["ML-DSA-87"] = await modernDsa("ML-DSA-87");
  out["MLKEM768-X25519"] = await modernKem("MLKEM768-X25519", 32);

  // Symmetric JWK field order and alg tables.
  for (const hash of ["SHA-1", "SHA-256", "SHA-384", "SHA-512"]) {
    const bytes = seedBytes(32);
    const key = await crypto.subtle.importKey(
      "jwk",
      { kty: "oct", k: b64url(bytes), key_ops: ["verify", "sign"], ext: true },
      { name: "HMAC", hash }, true, ["verify", "sign"]);
    out["HMAC-" + hash] = JSON.stringify(await crypto.subtle.exportKey("jwk", key));
  }
  for (const mode of ["AES-GCM", "AES-CBC", "AES-CTR", "AES-KW"]) {
    for (const bits of [128, 192, 256]) {
      const bytes = seedBytes(bits / 8);
      const usages = mode === "AES-KW"
        ? ["unwrapKey", "wrapKey"]
        : ["unwrapKey", "decrypt", "wrapKey", "encrypt"];
      const key = await crypto.subtle.importKey(
        "jwk",
        { kty: "oct", k: b64url(bytes), key_ops: [...usages], ext: true },
        { name: mode }, true, usages);
      out[`${mode}-${bits}`] =
        JSON.stringify(await crypto.subtle.exportKey("jwk", key));
    }
  }
  const chacha = await crypto.subtle.importKey(
    "raw-secret", seedBytes(32), "ChaCha20-Poly1305", true,
    ["decrypt", "encrypt"]);
  out["ChaCha20-Poly1305"] =
    JSON.stringify(await crypto.subtle.exportKey("jwk", chacha));

  // node:crypto KeyObject JWK export uses the same field support and order.
  out.node = {
    secret: JSON.stringify(
      createSecretKey(new Uint8Array([1, 2, 3])).export({ format: "jwk" })),
    Ed25519: await nodePair("Ed25519", KEYS.ed25519.priv, KEYS.ed25519.pub,
      ["sign"], ["verify"]),
    X25519: await nodePair("X25519", KEYS.x25519.priv, KEYS.x25519.pub,
      ["deriveKey"], []),
    "EC-P-256": await nodePair(
      { name: "ECDSA", namedCurve: "P-256" },
      KEYS.ec256.priv, KEYS.ec256.pub, ["sign"], ["verify"]),
    "EC-P-521": await nodePair(
      { name: "ECDSA", namedCurve: "P-521" },
      KEYS.ec521.priv, KEYS.ec521.pub, ["sign"], ["verify"]),
    RSA: await nodePair(
      { name: "RSA-OAEP", hash: "SHA-256" },
      KEYS.rsa.priv, KEYS.rsa.pub, ["decrypt"], ["encrypt"]),
  };

  // Leading zero bytes in EC coordinates/scalars are accepted and re-exported
  // canonically, as workerd does.
  for (const [label, jwk, usages] of [
    ["EC-leading-zero-x", {
      ...KEYS.ec256.pub, x: leadingZero(KEYS.ec256.pub.x),
      key_ops: ["verify"], ext: true,
    }, ["verify"]],
    ["EC-leading-zero-y", {
      ...KEYS.ec256.pub, y: leadingZero(KEYS.ec256.pub.y),
      key_ops: ["verify"], ext: true,
    }, ["verify"]],
    ["EC-leading-zero-d", {
      ...KEYS.ec256.priv, d: leadingZero(KEYS.ec256.priv.d),
      key_ops: ["sign"], ext: true,
    }, ["sign"]],
  ]) {
    out[label] = await attempt(async () => {
      const key = await crypto.subtle.importKey(
        "jwk", jwk, { name: "ECDSA", namedCurve: "P-256" }, true, usages);
      return JSON.stringify(await crypto.subtle.exportKey("jwk", key));
    });
  }

  // Generated keys expose the same field set/order and usage-derived key_ops.
  out.generated = {
    RSASSA: await generatedShape(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 1024,
        publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
      ["sign", "verify"]),
    PSS: await generatedShape(
      { name: "RSA-PSS", modulusLength: 1024,
        publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-384" },
      ["sign", "verify"]),
    OAEP: await generatedShape(
      { name: "RSA-OAEP", modulusLength: 1024,
        publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-512" },
      ["decrypt", "encrypt", "unwrapKey", "wrapKey"]),
    ECDSA: await generatedShape(
      { name: "ECDSA", namedCurve: "P-256" }, ["verify", "sign"]),
    ECDH: await generatedShape(
      { name: "ECDH", namedCurve: "P-384" }, ["deriveBits", "deriveKey"]),
    Ed25519: await generatedShape("Ed25519", ["verify", "sign"]),
    "NODE-ED25519": await generatedShape(
      { name: "NODE-ED25519", namedCurve: "NODE-ED25519" },
      ["verify", "sign"]),
    X25519: await generatedShape("X25519", ["deriveBits", "deriveKey"]),
  };
  return out;
}

async function modernKem(name, seedLength) {
  const priv = await crypto.subtle.importKey(
    "raw-seed", seedBytes(seedLength), name, true,
    ["decapsulateKey", "decapsulateBits"]);
  const pub = await crypto.subtle.getPublicKey(
    priv, ["encapsulateKey", "encapsulateBits"]);
  return {
    pub: JSON.stringify(await crypto.subtle.exportKey("jwk", pub)),
    priv: JSON.stringify(await crypto.subtle.exportKey("jwk", priv)),
  };
}
async function modernDsa(name) {
  const priv = await crypto.subtle.importKey(
    "raw-seed", seedBytes(32), name, true, ["sign"]);
  const pub = await crypto.subtle.getPublicKey(priv, ["verify"]);
  return {
    pub: JSON.stringify(await crypto.subtle.exportKey("jwk", pub)),
    priv: JSON.stringify(await crypto.subtle.exportKey("jwk", priv)),
  };
}
async function nodePair(algorithm, privJwk, pubJwk, privUsages, pubUsages) {
  const priv = await importFixed(algorithm, privJwk, privUsages);
  const pub = await importFixed(algorithm, pubJwk, pubUsages);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", priv);
  const spki = await crypto.subtle.exportKey("spki", pub);
  const privateKey = createPrivateKey({
    key: Buffer.from(pkcs8), format: "der", type: "pkcs8",
  });
  const publicKey = createPublicKey({
    key: Buffer.from(spki), format: "der", type: "spki",
  });
  return {
    priv: JSON.stringify(privateKey.export({ format: "jwk" })),
    pub: JSON.stringify(publicKey.export({ format: "jwk" })),
  };
}
async function generatedShape(algorithm, usages) {
  const pair = await crypto.subtle.generateKey(algorithm, true, usages);
  return {
    pub: shape(await crypto.subtle.exportKey("jwk", pair.publicKey)),
    priv: shape(await crypto.subtle.exportKey("jwk", pair.privateKey)),
  };
}

async function importCases() {
  const out = {};
  const edPub = KEYS.ed25519.pub;
  const edPriv = KEYS.ed25519.priv;
  const xPub = KEYS.x25519.pub;
  const xPriv = KEYS.x25519.priv;
  const ecPub = KEYS.ec256.pub;
  const ecPriv = KEYS.ec256.priv;
  const rsaPub = KEYS.rsa.pub;
  const rsaPriv = KEYS.rsa.priv;
  const edAlg = "Ed25519";
  const ecdsaAlg = { name: "ECDSA", namedCurve: "P-256" };
  const rsaAlg = { name: "RSA-OAEP", hash: "SHA-256" };
  const case_ = async (name, fn) => {
    out[name] = await attempt(fn);
  };
  const importJwk = async (alg, jwk, extractable = true, usages = ["verify"]) => {
    const key = await crypto.subtle.importKey("jwk", jwk, alg, extractable, usages);
    return { type: key.type, usages: key.usages };
  };

  await case_("edGoodOps", () =>
    importJwk(edAlg, { ...edPub, key_ops: ["verify"], ext: true }, true, ["verify"]));
  await case_("edNoOps", () =>
    importJwk(edAlg, { ...edPub, ext: true }, true, ["verify"]));
  await case_("edOpsMissingCrvMismatch", () =>
    importJwk(edAlg, { ...edPub, key_ops: ["sign"], crv: "X25519" }));
  await case_("edUseBadNoOps", () =>
    importJwk(edAlg, { ...edPub, use: "enc" }));
  await case_("edUseBadNoUsageNoOps", () =>
    importJwk(edAlg, { ...edPub, use: "enc" }, true, []));
  await case_("edUseGoodNoUsageNoOps", () =>
    importJwk(edAlg, { ...edPub, use: "sig" }, true, []));
  await case_("edUseBadOpsDup", () =>
    importJwk(edAlg, { ...edPub, use: "enc", key_ops: ["verify", "verify"] }));
  await case_("edUseBadNoUsageOpsGood", () =>
    importJwk(edAlg, { ...edPub, use: "enc", key_ops: ["verify"] }, true, []));
  await case_("edUseGoodOpsBogus", () =>
    importJwk(edAlg, { ...edPub, use: "sig", key_ops: ["verify", "bogus"] }));
  await case_("edOpsBogusNoUse", () =>
    importJwk(edAlg, { ...edPub, key_ops: ["verify", "bogus"] }));
  await case_("edKeyOpsStringExtFalse", () =>
    importJwk(edAlg, { ...edPub, key_ops: "verify", ext: false }));
  await case_("edKeyOpsSymbol", () =>
    importJwk(edAlg, { ...edPub, key_ops: [Symbol("x")] }));
  await case_("edExtFalseBadUsage", () =>
    importJwk(edAlg, { ...edPub, ext: false }, true, ["encrypt"]));
  await case_("edExtFalseCrvMismatch", () =>
    importJwk(edAlg, { ...edPub, ext: false, crv: "X25519" }));
  await case_("edExtFalseUnknownAlg", () =>
    importJwk("bogus", { ...edPub, ext: false }, true, ["sign"]));
  await case_("edAlgBadCrvMismatch", () =>
    importJwk(edAlg, { ...edPub, alg: "nope", crv: "X25519" }));
  await case_("edAlgBadGoodCrv", () =>
    importJwk(edAlg, { ...edPub, alg: "nope" }));
  await case_("edAlgNumber", () =>
    importJwk(edAlg, { ...edPub, alg: 23 }));
  await case_("edAlgEd25519", () =>
    importJwk(edAlg, { ...edPub, alg: "Ed25519" }));
  await case_("edAlgDSA", () =>
    importJwk(edAlg, { ...edPub, alg: "EdDSA" }));
  await case_("edKtyBadOpsMissing", () =>
    importJwk(edAlg, { ...edPub, kty: "EC", key_ops: ["sign"], crv: "X25519" }));
  await case_("edPrivEmptyUsagesBadX", () =>
    importJwk(edAlg, { ...edPriv, x: "AA" }, false, []));
  await case_("edPrivEmptyUsagesGood", () =>
    importJwk(edAlg, { ...edPriv, key_ops: ["verify"] }, false, []));

  await case_("xPrivUseOps", () =>
    importJwk("X25519", { ...xPriv, use: "enc", key_ops: ["deriveKey"] },
      true, ["deriveKey"]));
  await case_("xPubUseEmptyOps", () =>
    importJwk("X25519", { ...xPub, use: "enc", key_ops: [] }, true, []));
  await case_("xAlgBad", () =>
    importJwk("X25519", { ...xPub, alg: "nope" }, true, []));

  await case_("ecKeyOpsDupUseBad", () =>
    importJwk(ecdsaAlg,
      { ...ecPub, use: "enc", key_ops: ["verify", "verify"] }));
  await case_("ecUseBadNoOps", () =>
    importJwk(ecdsaAlg, { ...ecPub, use: "enc" }));
  await case_("ecUseBadOpsFooNoUsage", () =>
    importJwk(ecdsaAlg, { ...ecPub, use: "sig", key_ops: ["foo"] }, true, []));
  await case_("ecAlgES384", () =>
    importJwk(ecdsaAlg, { ...ecPub, alg: "ES384" }));
  await case_("ecAlgBad", () =>
    importJwk(ecdsaAlg, { ...ecPub, alg: "nope" }));
  await case_("ecAlgBadOpsMissing", () =>
    importJwk(ecdsaAlg, { ...ecPub, alg: "nope", key_ops: ["sign"] }));
  await case_("ecEcdhAlgIgnored", () =>
    importJwk({ name: "ECDH", namedCurve: "P-256" },
      { ...ecPub, alg: "nope" }, true, []));

  await case_("rsaUseBadNoOps", () =>
    importJwk(rsaAlg, { ...rsaPub, use: "sig" }, true, ["encrypt"]));
  await case_("rsaUseBadOpsDup", () =>
    importJwk(rsaAlg,
      { ...rsaPub, use: "sig", key_ops: ["encrypt", "encrypt"] },
      true, ["encrypt"]));
  await case_("rsaUseBadNoUsage", () =>
    importJwk(rsaAlg, { ...rsaPub, use: "sig" }, true, []));
  await case_("rsaAlgBad", () =>
    importJwk(rsaAlg, { ...rsaPub, alg: "nope" }, true, ["encrypt"]));
  await case_("rsaAlgBadMissingN", () =>
    importJwk(rsaAlg, { ...rsaPub, alg: "nope", n: undefined }, true, ["encrypt"]));
  await case_("rsaAlgHashMismatch", () =>
    importJwk(rsaAlg, { ...rsaPub, alg: "RSA-OAEP-384" }, true, ["encrypt"]));
  await case_("rsaAlgWrongFamilySameHash", () =>
    importJwk(rsaAlg, { ...rsaPub, alg: "RS256" }, true, ["encrypt"]));
  await case_("rsaKtyBad", () =>
    importJwk(rsaAlg, { ...rsaPub, kty: "EC" }, true, ["encrypt"]));
  await case_("rsaKtyBadOpsMissing", () =>
    importJwk(rsaAlg, { ...rsaPub, kty: "EC", key_ops: ["decrypt"] },
      true, ["encrypt"]));
  await case_("rsaPrivOth", () =>
    importJwk(rsaAlg, { ...rsaPriv, oth: [] }, true, ["decrypt"]));
  await case_("rsaPrivOthUseBad", () =>
    importJwk(rsaAlg, { ...rsaPriv, oth: [], use: "sig" }, true, ["decrypt"]));

  // Web IDL coercion: Symbol-valued `use`/`alg`, and non-array `oth`.
  await case_("edSymAlg", () =>
    importJwk(edAlg, { ...edPub, alg: Symbol("a") }));
  await case_("edSymUse", () =>
    importJwk(edAlg, { ...edPub, use: Symbol("a") }));
  await case_("xSymAlg", () =>
    importJwk("X25519", { ...xPub, alg: Symbol("a") }, true, []));
  await case_("ecdhSymUse", () =>
    importJwk({ name: "ECDH", namedCurve: "P-256" },
      { ...ecPub, use: Symbol("a") }, true, []));
  await case_("rsaSymAlg", () =>
    importJwk(rsaAlg, { ...rsaPub, alg: Symbol("a") }, true, ["encrypt"]));
  await case_("othString", () =>
    importJwk(rsaAlg, { ...rsaPriv, oth: "x" }, true, ["decrypt"]));
  await case_("othNull", () =>
    importJwk(rsaAlg, { ...rsaPriv, oth: null }, true, ["decrypt"]));
  await case_("othObject", () =>
    importJwk(rsaAlg, { ...rsaPriv, oth: {} }, true, ["decrypt"]));

  // Missing/null/unknown HashAlgorithm fields.
  await case_("rsaImportNoHash", () =>
    importJwk({ name: "RSA-OAEP" }, rsaPub, true, ["encrypt"]));
  await case_("rsaImportHashNull", () =>
    importJwk({ name: "RSA-OAEP", hash: null }, rsaPub, true, ["encrypt"]));
  await case_("rsaImportHashEmptyObj", () =>
    importJwk({ name: "RSA-OAEP", hash: {} }, rsaPub, true, ["encrypt"]));
  await case_("rsaImportHashEmptyStr", () =>
    importJwk({ name: "RSA-OAEP", hash: "" }, rsaPub, true, ["encrypt"]));
  await case_("rsaImportHashSha224", () =>
    importJwk({ name: "RSA-OAEP", hash: "SHA-224" }, rsaPub, true, ["encrypt"]));
  await case_("rsaGenNoHash", () =>
    crypto.subtle.generateKey(
      { name: "RSA-OAEP", modulusLength: 1024,
        publicExponent: new Uint8Array([1, 0, 1]) },
      true, ["encrypt"]).then(() => "generated"));
  await case_("rsaGenNoHashBadUsage", () =>
    crypto.subtle.generateKey(
      { name: "RSA-OAEP", modulusLength: 1024,
        publicExponent: new Uint8Array([1, 0, 1]) },
      true, ["sign"]).then(() => "generated"));
  await case_("hmacImportNoHash", () =>
    crypto.subtle.importKey("raw", new Uint8Array(16), { name: "HMAC" },
      true, ["sign"]));
  await case_("hmacImportJwkNoHash", () =>
    crypto.subtle.importKey("jwk",
      { kty: "oct", k: b64url(seedBytes(16)) }, { name: "HMAC" },
      true, ["sign"]));
  await case_("hmacImportHashNull", () =>
    crypto.subtle.importKey("raw", new Uint8Array(16),
      { name: "HMAC", hash: null }, true, ["sign"]));
  await case_("hmacGenerateNoHash", () =>
    crypto.subtle.generateKey({ name: "HMAC" }, true, ["sign"])
      .then(() => "generated"));
  await case_("hmacGenerateHashEmptyObj", () =>
    crypto.subtle.generateKey({ name: "HMAC", hash: {} }, true, ["sign"]));
  await case_("hmacGenerateDefaultSha256", async () => {
    const key = await crypto.subtle.generateKey(
      { name: "HMAC", hash: "SHA-256" }, true, ["sign"]);
    return key.algorithm.length;
  });
  await case_("hmacGenerateDefaultMd5", async () => {
    const key = await crypto.subtle.generateKey(
      { name: "HMAC", hash: "MD5" }, true, ["sign"]);
    return key.algorithm.length;
  });
  await case_("hmacImportMd5", async () => {
    const key = await crypto.subtle.importKey(
      "raw", new Uint8Array(16), { name: "HMAC", hash: "MD5" },
      true, ["sign"]);
    return key.algorithm.hash.name;
  });
  await case_("hkdfDeriveNoHash", async () => {
    const key = await crypto.subtle.importKey(
      "raw", new Uint8Array(16), "HKDF", false, ["deriveBits"]);
    const out = await crypto.subtle.deriveBits(
      { name: "HKDF", salt: new Uint8Array(), info: new Uint8Array() },
      key, 128);
    return out.byteLength;
  });
  await case_("pbkdf2DeriveNoHash", async () => {
    const key = await crypto.subtle.importKey(
      "raw", new Uint8Array(16), "PBKDF2", false, ["deriveBits"]);
    const out = await crypto.subtle.deriveBits(
      { name: "PBKDF2", salt: new Uint8Array(), iterations: 1 }, key, 128);
    return out.byteLength;
  });
  await case_("ecdsaSignNoHash", async () => {
    const pair = await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" }, false, ["sign", "verify"]);
    const sig = await crypto.subtle.sign(
      "ECDSA", pair.privateKey, new Uint8Array(8));
    return sig.byteLength;
  });
  await case_("ecdsaSignHashNull", async () => {
    const pair = await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" }, false, ["sign", "verify"]);
    return crypto.subtle.sign(
      { name: "ECDSA", hash: null }, pair.privateKey, new Uint8Array(8));
  });
  await case_("ecdsaSignHashEmptyObj", async () => {
    const pair = await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" }, false, ["sign", "verify"]);
    return crypto.subtle.sign(
      { name: "ECDSA", hash: {} }, pair.privateKey, new Uint8Array(8));
  });

  // Missing OKP x/d public component and EC base64/jwk errors.
  await case_("edMissingX", () =>
    importJwk(edAlg, { kty: "OKP", crv: "Ed25519" }));
  await case_("xMissingX", () =>
    importJwk("X25519", { kty: "OKP", crv: "X25519" }, true, []));
  await case_("ecBadX", () =>
    importJwk(ecdsaAlg, { ...ecPub, x: "!!!" }));
  await case_("ecBadY", () =>
    importJwk(ecdsaAlg, { ...ecPub, y: "!!!" }));
  await case_("ecBadD", () =>
    importJwk(ecdsaAlg, { ...ecPriv, d: "!!!" }, true, ["sign"]));
  await case_("ecLeadingZeroX", () =>
    importJwk(ecdsaAlg,
      { ...ecPub, x: leadingZero(ecPub.x), key_ops: ["verify"], ext: true }));

  // RSA modulus/exponent range and allowlist.
  await case_("rsaBits200", () =>
    importJwk(rsaAlg,
      { ...rsaPublicJwk(200), key_ops: ["encrypt"], ext: true },
      true, ["encrypt"]));
  await case_("rsaBits16384", () =>
    importJwk(rsaAlg,
      { ...rsaPublicJwk(16384), key_ops: ["encrypt"], ext: true },
      true, ["encrypt"]));
  await case_("rsaBits16385", () =>
    importJwk(rsaAlg,
      { ...rsaPublicJwk(16385), key_ops: ["encrypt"], ext: true },
      true, ["encrypt"]));
  for (const exponent of [
    ["10", [10]], ["2", [2]], ["0", [0]], ["Huge", [1, 0, 0, 0, 1]],
  ]) {
    await case_(`rsaExp${exponent[0]}`, () =>
      importJwk(rsaAlg,
        { ...rsaPublicJwk(1024, 1, exponent[1]),
          key_ops: ["encrypt"], ext: true },
        true, ["encrypt"]));
  }

  // RSA private CRT parameters are all-or-none.
  for (const field of ["p", "q", "dp", "dq", "qi"]) {
    const jwk = { ...rsaPriv, key_ops: ["decrypt"], ext: true };
    delete jwk[field];
    await case_("rsaPrivMissing" + field.toUpperCase(), () =>
      importJwk(rsaAlg, jwk, true, ["decrypt"]));
  }

  // PKCS8/SPKI invalid input and empty private usages ordering.
  const fixedPriv = await importFixed(
    rsaAlg, rsaPriv, ["decrypt"]);
  const rsaPkcs8 = await crypto.subtle.exportKey("pkcs8", fixedPriv);
  await case_("pkcs8BadEmpty", () =>
    crypto.subtle.importKey(
      "pkcs8", new Uint8Array([1, 2, 3]), rsaAlg, true, []));
  await case_("pkcs8BadUsage", () =>
    crypto.subtle.importKey(
      "pkcs8", new Uint8Array([1, 2, 3]), rsaAlg, true, ["sign"]));
  await case_("pkcs8GoodEmpty", () =>
    crypto.subtle.importKey("pkcs8", rsaPkcs8, rsaAlg, true, []));
  await case_("spkiBadEmpty", () =>
    crypto.subtle.importKey(
      "spki", new Uint8Array([1, 2, 3]), rsaAlg, true, []));
  await case_("spkiBadUsage", () =>
    crypto.subtle.importKey(
      "spki", new Uint8Array([1, 2, 3]), rsaAlg, true, ["sign"]));
  return out;
}
