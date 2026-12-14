// Web Crypto Ed25519 verify under the flag's two modes. Small-order vectors
// come from WPT's eddsa_vectors.js (kSmallOrderTestCases).
const hex = (text) =>
  Uint8Array.from(text.match(/../g).map((part) => parseInt(part, 16)));

const smallOrderVectors = {
  smallKeyAndR: {
    key: "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
    sig: "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a0000000000000000000000000000000000000000000000000000000000000000",
    msg: "8c93255d71dcab10e8f379c26200f3c7bd5f09d9bc3068d3ef4edeb4853022b6",
  },
  smallKey: {
    key: "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
    sig: "f7badec5b8abeaf699583992219b7b223f1df3fbbea919844e3f7c554a43dd43a5bb704786be79fc476f91d3f3f89b03984d8068dcf1bb7dfc6637b45450ac04",
    msg: "9bd9f44f4dcc75bd531b56b2cd280b0bb38fc1cd6d1230e14861d861de092e79",
  },
  smallR: {
    key: "f7badec5b8abeaf699583992219b7b223f1df3fbbea919844e3f7c554a43dd43",
    sig: "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa8c4bd45aecaca5b24fb97bc10ac27ac8751a7dfe1baff8b953ec9f5833ca260e",
    msg: "aebf3f2601a0c8c5d39cc7d8911642f740b78168218da8471772b35f9d35b9ab",
  },
};

const mixedOrder = {
  key: "cdb267ce40c5cd45306fa5d2f29731459387dbf9eb933b7bd5aed9a765b88d4d",
  sig: "9046a64750444938de19f227bb80485e92b83fdb4b6506c160484c016cc1852f87909e14428a7a1d62e9f22f3d3ad7802db02eb2e688b6c52fcd6648a98bd009",
  msg: "9bd9f44f4dcc75bd531b56b2cd280b0bb38fc1cd6d1230e14861d861de092e79",
};

const verifyVector = async (vector, name) => {
  const algorithm = name === "NODE-ED25519"
    ? { name, namedCurve: name }
    : name;
  const key = await crypto.subtle.importKey(
    "raw", hex(vector.key), algorithm, false, ["verify"]);
  return crypto.subtle.verify(algorithm, key, hex(vector.sig), hex(vector.msg));
};

const attempt = async (fn) => {
  try {
    return { ok: true, value: await fn() };
  } catch (error) {
    return { ok: false, error: { name: error?.name, message: error?.message } };
  }
};

export default {
  async fetch() {
    const small = {};
    for (const [name, vector] of Object.entries(smallOrderVectors)) {
      for (const algorithm of ["Ed25519", "NODE-ED25519"]) {
        small[`${name}:${algorithm}`] = await attempt(() =>
          verifyVector(vector, algorithm));
      }
    }
    const mixed = await attempt(() => verifyVector(mixedOrder, "Ed25519"));
    const { publicKey, privateKey } = await crypto.subtle.generateKey(
      "Ed25519", false, ["sign", "verify"]);
    const data = new TextEncoder().encode("hello");
    const signature = new Uint8Array(
      await crypto.subtle.sign("Ed25519", privateKey, data));
    const rawPublic = await crypto.subtle.exportKey("raw", publicKey);
    const legacyKey = await crypto.subtle.importKey(
      "raw", rawPublic,
      { name: "NODE-ED25519", namedCurve: "NODE-ED25519" }, false, ["verify"]);
    const badLengths = {};
    for (const [algorithm, key] of [
      ["Ed25519", publicKey],
      ["NODE-ED25519", legacyKey],
    ]) {
      for (const [label, bad] of [
        ["short", signature.subarray(1)],
        ["long", new Uint8Array([...signature, 0])],
        ["empty", new Uint8Array(0)],
      ]) {
        badLengths[`${algorithm}:${label}`] = await attempt(() =>
          crypto.subtle.verify(algorithm, key, bad, data));
      }
    }
    const valid = await attempt(() =>
      crypto.subtle.verify("Ed25519", publicKey, signature, data));
    return Response.json({ small, mixed, valid, badLengths });
  },
};
