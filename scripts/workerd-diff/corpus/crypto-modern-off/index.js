// Without webcrypto_modern_algorithms the modern interfaces and algorithms
// stay absent or NotSupported, as on workerd.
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
export default {
  async fetch() {
    return Response.json({
      supports: typeof SubtleCrypto.supports,
      encapsulateBits: typeof crypto.subtle.encapsulateBits,
      decapsulateBits: typeof crypto.subtle.decapsulateBits,
      encapsulateKey: typeof crypto.subtle.encapsulateKey,
      decapsulateKey: typeof crypto.subtle.decapsulateKey,
      getPublicKey: typeof crypto.subtle.getPublicKey,
      sha3: await attempt(
        () => crypto.subtle.digest("SHA3-256", new Uint8Array([1, 2, 3]))),
      shake: await attempt(
        () => crypto.subtle.digest(
          { name: "cSHAKE256", outputLength: 256 },
          new Uint8Array([1, 2, 3]))),
      chachaGenerate: await attempt(
        () => crypto.subtle.generateKey(
          { name: "ChaCha20-Poly1305" }, true, ["encrypt"])),
      chachaImportRawSecret: await attempt(
        () => crypto.subtle.importKey(
          "raw-secret", new Uint8Array(32), "ChaCha20-Poly1305", true,
          ["encrypt"])),
      mlKemGenerate: await attempt(
        () => crypto.subtle.generateKey(
          { name: "ML-KEM-768" }, true,
          ["encapsulateBits", "decapsulateBits"])),
      mlDsaGenerate: await attempt(
        () => crypto.subtle.generateKey(
          { name: "ML-DSA-44" }, true, ["sign", "verify"])),
      hybridGenerate: await attempt(
        () => crypto.subtle.generateKey(
          { name: "MLKEM768-X25519" }, true,
          ["encapsulateBits", "decapsulateBits"])),
    });
  },
};
