// Modified by Ryuz Corp (Cello): modern Web Crypto algorithms (#391), gated
// behind `webcrypto_modern_algorithms` in crypto.js.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SHA-3/SHAKE, ChaCha20-Poly1305, ML-KEM, ML-DSA, and MLKEM768-X25519.
//!
//! Only the Rust primitive work lives here: the JS layer in `crypto.js`
//! validates Web IDL arguments, usages, key types, and formats, then calls
//! these ops through the same JSON/typed-array seams the older algorithms use.
use super::*;

use base64::Engine as _;

fn bytes_arg(args: &serde_json::Value, name: &str) -> Result<Vec<u8>> {
    serde_json::from_value(args.get(name).cloned().unwrap_or_default())
        .map_err(|_| anyhow!("invalid {name} bytes"))
}

fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text.trim_end_matches('='))
        .ok()
}

fn b64url_decode_strict(text: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()
}

fn random_bytes(out: &mut [u8]) -> Result<()> {
    getrandom::fill(out).map_err(|_| anyhow!("secure random generation failed"))
}

/// getrandom-backed RNG for randomized ML-DSA signing.
struct SigningRng;

impl ml_dsa::signature::rand_core::TryRng for SigningRng {
    type Error = std::io::Error;

    fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
        let mut bytes = [0u8; 4];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
        let mut bytes = [0u8; 8];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Self::Error> {
        getrandom::fill(dst).map_err(|error| std::io::Error::other(error.to_string()))
    }
}

impl ml_dsa::signature::rand_core::TryCryptoRng for SigningRng {}

/// SHA-3 fixed digests; called from `op_webcrypto_digest`.
pub(super) fn digest(algorithm: &str, data: &[u8]) -> Option<Vec<u8>> {
    use sha3::Digest as _;
    Some(match algorithm {
        "SHA3-256" => sha3::Sha3_256::digest(data).to_vec(),
        "SHA3-384" => sha3::Sha3_384::digest(data).to_vec(),
        "SHA3-512" => sha3::Sha3_512::digest(data).to_vec(),
        _ => return None,
    })
}

fn stream_xof<R: cshake::digest::XofReader>(mut reader: R, out: &mut [u8]) {
    const CHUNK: usize = 64 * 1024;
    for chunk in out.chunks_mut(CHUNK) {
        reader.read(chunk);
    }
}

/// WebCrypto cSHAKE256/TurboSHAKE256 digest op: (name, outputLengthBytes,
/// data) -> Uint8Array. The output store is charged to the isolate's
/// ArrayBuffer budget before allocation, then filled in place in chunks.
pub(super) fn op_webcrypto_xof_digest(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use cshake::digest::{ExtendableOutput, Update};
    let name = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let output_len = args.get(1).uint32_value(scope).unwrap_or(0) as usize;
    let Some(data) = view_bytes(args.get(2)) else {
        return;
    };
    if name != "CSHAKE256" && name != "TURBOSHAKE256" {
        return;
    }
    let budget = backing_store_budget(scope);
    let mut out = match array_buffer_budget::HostStoreBuf::new(budget.as_ref(), output_len) {
        Ok(out) => out,
        Err(array_buffer_budget::HostStoreInitError::Refusal(refusal)) => {
            throw_host_store_refusal(scope, &refusal);
            return;
        }
        Err(array_buffer_budget::HostStoreInitError::Allocation) => {
            let message = v8::String::new(scope, "outputLength is too large").unwrap();
            let exception = v8::Exception::range_error(scope, message);
            scope.throw_exception(exception);
            return;
        }
    };
    let slice = out.as_mut_slice();
    if name == "CSHAKE256" {
        let mut h = cshake::CShake256::new_with_function_name(&[], &[]);
        h.update(&data);
        stream_xof(h.finalize_xof(), slice);
    } else {
        let mut h = turboshake::TurboShake256::default();
        h.update(&data);
        stream_xof(h.finalize_xof(), slice);
    }
    let store = out.into_store().make_shared();
    let buffer = v8::ArrayBuffer::with_backing_store(scope, &store);
    let view = v8::Uint8Array::new(scope, buffer, 0, output_len).unwrap();
    rv.set(view.into());
}

/// `$$chachaEncrypt(key, iv, data, additionalData)` and decrypt. Like AES-GCM,
/// a failed open returns nothing so crypto.js can raise the specified
/// OperationError instead of a host Error.
fn op_webcrypto_chacha(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
    encrypting: bool,
) {
    use chacha20poly1305::aead::{Aead, KeyInit, Payload};
    let (Some(key), Some(iv), Some(data), Some(aad)) = (
        view_bytes(args.get(0)),
        view_bytes(args.get(1)),
        view_bytes(args.get(2)),
        view_bytes(args.get(3)),
    ) else {
        return;
    };
    if key.len() != 32 || iv.len() != 12 {
        return;
    }
    let Ok(cipher) = chacha20poly1305::ChaCha20Poly1305::new_from_slice(&key) else {
        return;
    };
    let Ok(nonce) = chacha20poly1305::Nonce::try_from(&iv[..]) else {
        return;
    };
    let payload = Payload {
        msg: &data,
        aad: &aad,
    };
    let result = if encrypting {
        cipher.encrypt(&nonce, payload)
    } else {
        cipher.decrypt(&nonce, payload)
    };
    if let Ok(out) = result {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

pub(super) fn op_webcrypto_chacha_encrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_chacha(scope, args, rv, true);
}

pub(super) fn op_webcrypto_chacha_decrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_chacha(scope, args, rv, false);
}

// ---- DER helpers ----------------------------------------------------------

fn der_len(len: usize, out: &mut Vec<u8>) {
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let bytes = len.to_be_bytes();
        let first = bytes
            .iter()
            .position(|&b| b != 0)
            .unwrap_or(bytes.len() - 1);
        out.push(0x80 | (bytes.len() - first) as u8);
        out.extend_from_slice(&bytes[first..]);
    }
}

fn der_tlv(tag: u8, content: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    der_len(content.len(), out);
    out.extend_from_slice(content);
}

fn spki_der(public_key: &[u8], oid: &[u8]) -> Vec<u8> {
    let mut oid_tlv = Vec::new();
    der_tlv(0x06, oid, &mut oid_tlv);
    let mut alg_id = Vec::new();
    der_tlv(0x30, &oid_tlv, &mut alg_id);
    let mut bits = Vec::with_capacity(public_key.len() + 1);
    bits.push(0);
    bits.extend_from_slice(public_key);
    let mut bit_tlv = Vec::new();
    der_tlv(0x03, &bits, &mut bit_tlv);
    let mut body = Vec::with_capacity(alg_id.len() + bit_tlv.len());
    body.extend_from_slice(&alg_id);
    body.extend_from_slice(&bit_tlv);
    let mut out = Vec::new();
    der_tlv(0x30, &body, &mut out);
    out
}

fn pkcs8_der(seed: &[u8], oid: &[u8]) -> Vec<u8> {
    let mut oid_tlv = Vec::new();
    der_tlv(0x06, oid, &mut oid_tlv);
    let mut alg_id = Vec::new();
    der_tlv(0x30, &oid_tlv, &mut alg_id);
    let mut inner = Vec::new();
    der_tlv(0x80, seed, &mut inner);
    let mut octet = Vec::new();
    der_tlv(0x04, &inner, &mut octet);
    let mut body = Vec::with_capacity(3 + alg_id.len() + octet.len());
    body.extend_from_slice(&[0x02, 0x01, 0x00]);
    body.extend_from_slice(&alg_id);
    body.extend_from_slice(&octet);
    let mut out = Vec::new();
    der_tlv(0x30, &body, &mut out);
    out
}

fn read_tlv<'a>(data: &'a [u8], pos: &mut usize) -> Option<(u8, &'a [u8])> {
    let tag = *data.get(*pos)?;
    *pos += 1;
    let first = *data.get(*pos)?;
    *pos += 1;
    let len = if first < 0x80 {
        first as usize
    } else {
        let count = (first & 0x7f) as usize;
        if count == 0 || count > 4 {
            return None;
        }
        let mut len = 0usize;
        for _ in 0..count {
            len = (len << 8) | *data.get(*pos)? as usize;
            *pos += 1;
        }
        len
    };
    let end = pos.checked_add(len)?;
    let content = data.get(*pos..end)?;
    *pos = end;
    Some((tag, content))
}

fn parse_spki<'a>(bytes: &'a [u8], oid: &[u8], algorithm: &str) -> Result<&'a [u8]> {
    let mut pos = 0;
    let Some((0x30, seq)) = read_tlv(bytes, &mut pos) else {
        return Err(anyhow!("Invalid SPKI structure."));
    };
    if pos != bytes.len() {
        return Err(anyhow!("Invalid SPKI structure."));
    }
    let mut p = 0;
    let Some((0x30, alg_id)) = read_tlv(seq, &mut p) else {
        return Err(anyhow!("Invalid SPKI AlgorithmIdentifier."));
    };
    let mut q = 0;
    let Some((0x06, oid_bytes)) = read_tlv(alg_id, &mut q) else {
        return Err(anyhow!("Invalid SPKI algorithm OID."));
    };
    if oid_bytes != oid {
        return Err(anyhow!("SPKI algorithm OID does not match {algorithm}."));
    }
    if q != alg_id.len() {
        return Err(anyhow!(
            "SPKI AlgorithmIdentifier for {algorithm} must not have parameters."
        ));
    }
    let Some((0x03, bits)) = read_tlv(seq, &mut p) else {
        return Err(anyhow!("Invalid SPKI subjectPublicKey."));
    };
    if p != seq.len() {
        return Err(anyhow!("Trailing data in SPKI."));
    }
    if bits.first() != Some(&0) {
        return Err(anyhow!("Invalid SPKI subjectPublicKey BIT STRING padding."));
    }
    Ok(&bits[1..])
}

fn parse_pkcs8_seed<'a>(
    bytes: &'a [u8],
    oid: &[u8],
    algorithm: &str,
    seed_len: usize,
) -> Result<&'a [u8]> {
    let mut pos = 0;
    let Some((0x30, seq)) = read_tlv(bytes, &mut pos) else {
        return Err(anyhow!("Invalid PKCS8 structure."));
    };
    if pos != bytes.len() {
        return Err(anyhow!("Invalid PKCS8 structure."));
    }
    let mut p = 0;
    let version_ok = read_tlv(seq, &mut p)
        .is_some_and(|(tag, content)| tag == 0x02 && content.len() == 1 && content[0] == 0);
    if !version_ok {
        return Err(anyhow!("Invalid PKCS8 version."));
    }
    let Some((0x30, alg_id)) = read_tlv(seq, &mut p) else {
        return Err(anyhow!("Invalid PKCS8 AlgorithmIdentifier."));
    };
    let mut q = 0;
    let Some((0x06, oid_bytes)) = read_tlv(alg_id, &mut q) else {
        return Err(anyhow!("Invalid PKCS8 algorithm OID."));
    };
    if oid_bytes != oid {
        return Err(anyhow!("PKCS8 algorithm OID does not match {algorithm}."));
    }
    if q != alg_id.len() {
        return Err(anyhow!(
            "PKCS8 AlgorithmIdentifier for {algorithm} must not have parameters."
        ));
    }
    let Some((0x04, inner)) = read_tlv(seq, &mut p) else {
        return Err(anyhow!("Invalid PKCS8 privateKey."));
    };
    let mut r = 0;
    let Some((tag, seed)) = read_tlv(inner, &mut r) else {
        return Err(anyhow!(
            "Only the seed PKCS8 private key format is supported for {algorithm}."
        ));
    };
    if tag != 0x80 || r != inner.len() {
        return Err(anyhow!(
            "Only the seed PKCS8 private key format is supported for {algorithm}."
        ));
    }
    if seed.len() != seed_len {
        return Err(anyhow!("Invalid {algorithm} seed length in PKCS8."));
    }
    Ok(seed)
}

// ---- JWK helpers ----------------------------------------------------------

fn jwk_pub_bytes(jwk: &serde_json::Value, algorithm: &str) -> Result<Vec<u8>> {
    let text = jwk
        .get("pub")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("JWK for {algorithm} must have \"pub\" field."))?;
    b64url_decode(text).ok_or_else(|| anyhow!("Invalid base64url in JWK \"pub\" for {algorithm}."))
}

fn jwk_priv_bytes(jwk: &serde_json::Value, algorithm: &str) -> Result<Vec<u8>> {
    let text = jwk
        .get("priv")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("JWK for {algorithm} must have \"priv\" field."))?;
    b64url_decode(text).ok_or_else(|| anyhow!("Invalid base64url in JWK \"priv\" for {algorithm}."))
}

fn check_jwk_common(
    jwk: &serde_json::Value,
    algorithm: &str,
    use_value: &str,
    usages: &[String],
    extractable: bool,
    hybrid_style: bool,
) -> Result<()> {
    if jwk.get("kty").and_then(serde_json::Value::as_str) != Some("AKP") {
        if hybrid_style {
            return Err(anyhow!("JWK kty must be AKP."));
        }
        return Err(anyhow!(
            "JWK \"kty\" field must be \"AKP\" for {algorithm}."
        ));
    }
    let alg = match jwk.get("alg").and_then(serde_json::Value::as_str) {
        Some(alg) => alg,
        None => {
            if hybrid_style {
                return Err(anyhow!("JWK must have alg."));
            }
            return Err(anyhow!("JWK \"alg\" field is required for {algorithm}."));
        }
    };
    if alg != algorithm {
        if hybrid_style {
            return Err(anyhow!("JWK alg does not match {algorithm}."));
        }
        return Err(anyhow!(
            "JWK \"alg\" field \"{alg}\" does not match \"{algorithm}\"."
        ));
    }
    if !usages.is_empty() {
        if let Some(use_val) = jwk.get("use").and_then(serde_json::Value::as_str) {
            if use_val != use_value {
                if hybrid_style {
                    return Err(anyhow!("{algorithm} JWK use must be {use_value}."));
                }
                return Err(anyhow!(
                    "JWK \"use\" field must be \"{use_value}\" for {algorithm}."
                ));
            }
        }
    }
    if let Some(ops) = jwk.get("key_ops").and_then(serde_json::Value::as_array) {
        let mut names: Vec<&str> = ops.iter().filter_map(serde_json::Value::as_str).collect();
        names.sort_unstable();
        if names.windows(2).any(|pair| pair[0] == pair[1]) {
            if hybrid_style {
                return Err(anyhow!("{algorithm} JWK key_ops contains duplicates."));
            }
            let duplicate = names.windows(2).find(|p| p[0] == p[1]).unwrap()[0];
            return Err(anyhow!(
                "JWK contains duplicate value \"{duplicate}\", in \"key_ops\"."
            ));
        }
        if hybrid_style {
            for usage in usages {
                if !names.iter().any(|name| name == usage) {
                    return Err(anyhow!("{algorithm} JWK key_ops does not contain {usage}."));
                }
            }
        } else {
            for usage in usages {
                if !names.iter().any(|name| name == usage) {
                    return Err(anyhow!(
                        "\"jwk\" key missing usage \"{usage}\", in \"key_ops\"."
                    ));
                }
            }
        }
    }
    if jwk.get("ext").and_then(serde_json::Value::as_bool) == Some(false) && extractable {
        return Err(anyhow!(
            "JWK ext field for \"{algorithm}\" is set to false but extractable is true"
        ));
    }
    Ok(())
}

// ---- ML-KEM ---------------------------------------------------------------

macro_rules! mlkem_module {
    ($modname:ident, $alg:expr, $dk_path:path, $ek_path:path, $ct_path:path,
     $pk_len:expr, $ct_len:expr, $oid:expr) => {
        mod $modname {
            use super::*;
            use ml_kem::{Decapsulate as _, KeyExport as _};
            type Dk = $dk_path;
            type Ek = $ek_path;
            type Ct = $ct_path;
            const ALG: &str = $alg;
            const PK_LEN: usize = $pk_len;
            const CT_LEN: usize = $ct_len;
            const OID: &[u8] = $oid;

            fn seed_array(seed: &[u8]) -> Result<ml_kem::Seed> {
                ml_kem::Seed::try_from(seed).map_err(|_| {
                    anyhow!(
                        "Invalid {ALG} seed length: expected 64 bytes, got {}",
                        seed.len()
                    )
                })
            }

            pub(super) fn public_from_seed(seed: &[u8]) -> Result<Vec<u8>> {
                let dk = Dk::from_seed(seed_array(seed)?);
                Ok(dk.encapsulation_key().to_bytes().to_vec())
            }

            pub(super) fn generate() -> Result<(Vec<u8>, Vec<u8>)> {
                let mut seed = [0u8; 64];
                random_bytes(&mut seed)?;
                let pk = public_from_seed(&seed)?;
                Ok((seed.to_vec(), pk))
            }

            pub(super) fn import_raw_public(bytes: &[u8]) -> Result<Vec<u8>> {
                if bytes.len() != PK_LEN {
                    return Err(anyhow!(
                        "Invalid {ALG} public key length: expected {PK_LEN} bytes, got {}",
                        bytes.len()
                    ));
                }
                let key = ml_kem::Key::<Ek>::try_from(bytes)
                    .map_err(|_| anyhow!("Failed to parse {ALG} public key"))?;
                let ek = Ek::new(&key).map_err(|_| anyhow!("Failed to parse {ALG} public key"))?;
                Ok(ek.to_bytes().to_vec())
            }

            pub(super) fn import_raw_seed(seed: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
                if seed.len() != 64 {
                    return Err(anyhow!(
                        "Invalid {ALG} seed length: expected 64 bytes, got {}",
                        seed.len()
                    ));
                }
                let pk = public_from_seed(seed)?;
                Ok((seed.to_vec(), pk))
            }

            pub(super) fn import_spki(bytes: &[u8]) -> Result<Vec<u8>> {
                let pk = parse_spki(bytes, OID, ALG)?;
                if pk.len() != PK_LEN {
                    return Err(anyhow!("Failed to parse {ALG} public key from SPKI."));
                }
                let key = ml_kem::Key::<Ek>::try_from(pk)
                    .map_err(|_| anyhow!("Failed to parse {ALG} public key from SPKI."))?;
                Ek::new(&key)
                    .map_err(|_| anyhow!("Failed to parse {ALG} public key from SPKI."))?;
                Ok(pk.to_vec())
            }

            pub(super) fn import_pkcs8(bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
                let seed = parse_pkcs8_seed(bytes, OID, ALG, 64)?;
                import_raw_seed(seed)
            }

            pub(super) fn import_jwk(
                jwk: &serde_json::Value,
                usages: &[String],
                extractable: bool,
            ) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
                let has_priv = jwk.get("priv").is_some_and(|value| !value.is_null());
                check_jwk_common(jwk, ALG, "enc", usages, extractable, false)?;
                if has_priv {
                    let priv_text = jwk
                        .get("priv")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow!("JWK for {ALG} must have \"priv\" field."))?;
                    let seed = b64url_decode_strict(priv_text)
                        .ok_or_else(|| anyhow!("Invalid base64url in JWK \"priv\" for {ALG}."))?;
                    if seed.len() != 64 {
                        return Err(anyhow!("Invalid JWK \"priv\" length for {ALG}."));
                    }
                    let pk = public_from_seed(&seed)?;
                    let pub_text = jwk
                        .get("pub")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow!("JWK for {ALG} private keys must have \"pub\"."))?;
                    let pub_bytes = b64url_decode(pub_text)
                        .ok_or_else(|| anyhow!("Invalid base64url in JWK \"pub\" for {ALG}."))?;
                    if pub_bytes != pk {
                        return Err(anyhow!(
                            "JWK \"pub\" does not match the public key derived from \"priv\"."
                        ));
                    }
                    Ok((pk, Some(seed)))
                } else {
                    let pub_bytes = jwk_pub_bytes(jwk, ALG)?;
                    if pub_bytes.len() != PK_LEN {
                        return Err(anyhow!("Invalid JWK \"pub\" length for {ALG}."));
                    }
                    let key = ml_kem::Key::<Ek>::try_from(pub_bytes.as_slice())
                        .map_err(|_| anyhow!("Failed to parse {ALG} public key from JWK."))?;
                    Ek::new(&key)
                        .map_err(|_| anyhow!("Failed to parse {ALG} public key from JWK."))?;
                    Ok((pub_bytes, None))
                }
            }

            pub(super) fn encapsulate(pk_bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
                let key = ml_kem::Key::<Ek>::try_from(pk_bytes)
                    .map_err(|_| anyhow!("Failed to parse {ALG} public key"))?;
                let ek = Ek::new(&key).map_err(|_| anyhow!("Failed to parse {ALG} public key"))?;
                let mut m = [0u8; 32];
                random_bytes(&mut m)?;
                let m_arr = ml_kem::B32::try_from(m.as_slice())
                    .map_err(|_| anyhow!("invalid {ALG} encapsulation randomness"))?;
                let (ct, shared) = ek.encapsulate_deterministic(&m_arr);
                Ok((shared.to_vec(), ct.to_vec()))
            }

            pub(super) fn decapsulate(seed: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
                let dk = Dk::from_seed(seed_array(seed)?);
                if ciphertext.len() != CT_LEN {
                    return Err(anyhow!(
                        "Invalid ciphertext length for {ALG}: expected {CT_LEN} bytes, got {}",
                        ciphertext.len()
                    ));
                }
                let ct = Ct::try_from(ciphertext).map_err(|_| {
                    anyhow!(
                        "Invalid ciphertext length for {ALG}: expected {CT_LEN} bytes, got {}",
                        ciphertext.len()
                    )
                })?;
                Ok(dk.decapsulate(&ct).to_vec())
            }

            pub(super) fn export_spki(pk: &[u8]) -> Vec<u8> {
                spki_der(pk, OID)
            }

            pub(super) fn export_pkcs8(seed: &[u8]) -> Vec<u8> {
                pkcs8_der(seed, OID)
            }
        }
    };
}

const OID_ML_KEM_768: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x04, 0x02];
const OID_ML_KEM_1024: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x04, 0x03];

mlkem_module!(
    mlkem768,
    "ML-KEM-768",
    ml_kem::ml_kem_768::DecapsulationKey,
    ml_kem::ml_kem_768::EncapsulationKey,
    ml_kem::ml_kem_768::Ciphertext,
    1184,
    1088,
    OID_ML_KEM_768
);
mlkem_module!(
    mlkem1024,
    "ML-KEM-1024",
    ml_kem::ml_kem_1024::DecapsulationKey,
    ml_kem::ml_kem_1024::EncapsulationKey,
    ml_kem::ml_kem_1024::Ciphertext,
    1568,
    1568,
    OID_ML_KEM_1024
);

// ---- MLKEM768-X25519 ------------------------------------------------------

mod hybridkem {
    use super::*;
    use x_wing::kem::{Decapsulate as _, Decapsulator as _, KeyExport as _};
    type Dk = x_wing::DecapsulationKey;
    type Ek = x_wing::EncapsulationKey;
    type Ct = x_wing::Ciphertext;
    const ALG: &str = "MLKEM768-X25519";
    const PK_LEN: usize = 1216;
    const CT_LEN: usize = 1120;

    fn seed_array(seed: &[u8]) -> Result<[u8; 32]> {
        seed.try_into()
            .map_err(|_| anyhow!("MLKEM768-X25519 seed must be 32 bytes."))
    }

    pub(super) fn public_from_seed(seed: &[u8]) -> Result<Vec<u8>> {
        let dk = Dk::from(seed_array(seed)?);
        Ok(dk.encapsulation_key().to_bytes().to_vec())
    }

    pub(super) fn generate() -> Result<(Vec<u8>, Vec<u8>)> {
        let mut seed = [0u8; 32];
        random_bytes(&mut seed)?;
        let pk = public_from_seed(&seed)?;
        Ok((seed.to_vec(), pk))
    }

    pub(super) fn import_raw_public(bytes: &[u8]) -> Result<Vec<u8>> {
        if bytes.len() != PK_LEN {
            return Err(anyhow!("MLKEM768-X25519 public key must be 1216 bytes."));
        }
        Ok(bytes.to_vec())
    }

    pub(super) fn import_raw_seed(seed: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        let seed_arr = seed_array(seed)?;
        let pk = public_from_seed(&seed_arr)?;
        Ok((seed_arr.to_vec(), pk))
    }

    pub(super) fn import_jwk(
        jwk: &serde_json::Value,
        usages: &[String],
        extractable: bool,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
        let has_priv = jwk.get("priv").is_some_and(|value| !value.is_null());
        check_jwk_common(jwk, ALG, "enc", usages, extractable, true)?;
        if has_priv {
            let seed = jwk_priv_bytes(jwk, ALG)?;
            if seed.len() != 32 {
                return Err(anyhow!("Invalid MLKEM768-X25519 JWK priv."));
            }
            let pk = public_from_seed(&seed)?;
            let pub_text = jwk
                .get("pub")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow!("JWK private keys must have pub."))?;
            let pub_bytes = b64url_decode_strict(pub_text)
                .ok_or_else(|| anyhow!("JWK pub does not match priv."))?;
            if pub_bytes != pk {
                return Err(anyhow!("JWK pub does not match priv."));
            }
            Ok((pk, Some(seed)))
        } else {
            let pub_text = jwk
                .get("pub")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow!("Invalid MLKEM768-X25519 JWK pub."))?;
            let pub_bytes = b64url_decode_strict(pub_text)
                .filter(|bytes| bytes.len() == PK_LEN)
                .ok_or_else(|| anyhow!("Invalid MLKEM768-X25519 JWK pub."))?;
            Ok((pub_bytes, None))
        }
    }

    pub(super) fn encapsulate(pk_bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        if pk_bytes.len() != PK_LEN {
            return Err(anyhow!("MLKEM768-X25519 public key must be 1216 bytes."));
        }
        let ek =
            Ek::try_from(pk_bytes).map_err(|_| anyhow!("MLKEM768-X25519 encapsulation failed."))?;
        let mut randomness = [0u8; 64];
        random_bytes(&mut randomness)?;
        let r = ml_kem::array::ArrayN::<u8, 64>::try_from(randomness.as_slice())
            .map_err(|_| anyhow!("MLKEM768-X25519 encapsulation failed."))?;
        let (ct, shared) = ek.encapsulate_deterministic(&r);
        Ok((shared.to_vec(), ct.to_vec()))
    }

    pub(super) fn decapsulate(seed: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
        if ciphertext.len() != CT_LEN {
            return Err(anyhow!("Invalid ciphertext length for MLKEM768-X25519."));
        }
        let dk = Dk::from(seed_array(seed)?);
        let ct = Ct::try_from(ciphertext)
            .map_err(|_| anyhow!("Invalid ciphertext length for MLKEM768-X25519."))?;
        Ok(dk.decapsulate(&ct).to_vec())
    }
}

// ---- ML-DSA ---------------------------------------------------------------

macro_rules! mldsa_module {
    ($modname:ident, $alg:expr, $params:ty, $sig_len:expr, $pk_len:expr,
     $seed_len:expr, $oid:expr) => {
        mod $modname {
            use super::*;
            use ml_dsa::Keypair as _;
            type P = $params;
            type Sk = ml_dsa::SigningKey<P>;
            type Vk = ml_dsa::VerifyingKey<P>;
            type Sig = ml_dsa::Signature<P>;
            const ALG: &str = $alg;
            const SIG_LEN: usize = $sig_len;
            const PK_LEN: usize = $pk_len;
            const SEED_LEN: usize = $seed_len;
            const OID: &[u8] = $oid;

            fn seed_array(seed: &[u8]) -> Result<ml_dsa::Seed> {
                ml_dsa::Seed::try_from(seed).map_err(|_| {
                    anyhow!(
                        "Invalid {ALG} seed length: expected {SEED_LEN} bytes, got {}",
                        seed.len()
                    )
                })
            }

            pub(super) fn public_from_seed(seed: &[u8]) -> Result<Vec<u8>> {
                let sk = Sk::from_seed(&seed_array(seed)?);
                Ok(sk.verifying_key().encode().to_vec())
            }

            pub(super) fn generate() -> Result<(Vec<u8>, Vec<u8>)> {
                let mut seed = [0u8; 32];
                random_bytes(&mut seed)?;
                let pk = public_from_seed(&seed)?;
                Ok((seed.to_vec(), pk))
            }

            pub(super) fn import_raw_public(bytes: &[u8]) -> Result<Vec<u8>> {
                if bytes.len() != PK_LEN {
                    return Err(anyhow!(
                        "Invalid {ALG} public key length: expected {PK_LEN} bytes, got {}",
                        bytes.len()
                    ));
                }
                Ok(bytes.to_vec())
            }

            pub(super) fn import_raw_seed(seed: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
                if seed.len() != SEED_LEN {
                    return Err(anyhow!(
                        "Invalid {ALG} seed length: expected {SEED_LEN} bytes, got {}",
                        seed.len()
                    ));
                }
                let pk = public_from_seed(seed)?;
                Ok((seed.to_vec(), pk))
            }

            pub(super) fn import_spki(bytes: &[u8]) -> Result<Vec<u8>> {
                let pk = parse_spki(bytes, OID, ALG)?;
                if pk.len() != PK_LEN {
                    return Err(anyhow!("Failed to parse {ALG} public key from SPKI."));
                }
                Ok(pk.to_vec())
            }

            pub(super) fn import_pkcs8(bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
                let seed = parse_pkcs8_seed(bytes, OID, ALG, SEED_LEN)?;
                import_raw_seed(seed)
            }

            pub(super) fn import_jwk(
                jwk: &serde_json::Value,
                usages: &[String],
                extractable: bool,
            ) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
                let has_priv = jwk.get("priv").is_some_and(|value| !value.is_null());
                check_jwk_common(jwk, ALG, "sig", usages, extractable, false)?;
                if has_priv {
                    let seed = jwk_priv_bytes(jwk, ALG)?;
                    if seed.len() != SEED_LEN {
                        return Err(anyhow!("Invalid JWK \"priv\" length for {ALG}."));
                    }
                    let pk = public_from_seed(&seed)?;
                    if let Some(pub_text) = jwk.get("pub").and_then(serde_json::Value::as_str) {
                        let pub_bytes = b64url_decode_strict(pub_text).ok_or_else(|| {
                            anyhow!("Invalid base64url in JWK \"pub\" for {ALG}.")
                        })?;
                        if pub_bytes != pk {
                            return Err(anyhow!(
                                "JWK \"pub\" does not match the public key derived from \"priv\"."
                            ));
                        }
                    }
                    Ok((pk, Some(seed)))
                } else {
                    let pub_text = jwk
                        .get("pub")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow!("JWK for {ALG} must have \"pub\" field."))?;
                    let pub_bytes = b64url_decode_strict(pub_text)
                        .ok_or_else(|| anyhow!("Invalid base64url in JWK \"pub\" for {ALG}."))?;
                    if pub_bytes.len() != PK_LEN {
                        return Err(anyhow!("Invalid JWK \"pub\" length for {ALG}."));
                    }
                    Ok((pub_bytes, None))
                }
            }

            pub(super) fn sign(seed: &[u8], data: &[u8], context: &[u8]) -> Result<Vec<u8>> {
                let sk = Sk::from_seed(&seed_array(seed)?);
                let mut rng = SigningRng;
                let sig = sk
                    .expanded_key()
                    .sign_randomized(data, context, &mut rng)
                    .map_err(|_| anyhow!("ML-DSA signing failed"))?;
                let bytes = sig.encode().to_vec();
                if bytes.len() != SIG_LEN {
                    return Err(anyhow!("ML-DSA signing failed"));
                }
                Ok(bytes)
            }

            pub(super) fn verify(
                pk_bytes: &[u8],
                signature: &[u8],
                data: &[u8],
                context: &[u8],
            ) -> bool {
                let Ok(pk_arr) = ml_dsa::EncodedVerifyingKey::<P>::try_from(pk_bytes) else {
                    return false;
                };
                let vk = Vk::decode(&pk_arr);
                let Ok(sig) = Sig::try_from(signature) else {
                    return false;
                };
                vk.verify_with_context(data, context, &sig)
            }

            pub(super) fn export_spki(pk: &[u8]) -> Vec<u8> {
                spki_der(pk, OID)
            }

            pub(super) fn export_pkcs8(seed: &[u8]) -> Vec<u8> {
                pkcs8_der(seed, OID)
            }
        }
    };
}

const OID_ML_DSA_44: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03, 0x11];
const OID_ML_DSA_65: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03, 0x12];
const OID_ML_DSA_87: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03, 0x13];

mldsa_module!(
    mldsa44,
    "ML-DSA-44",
    ml_dsa::MlDsa44,
    2420,
    1312,
    32,
    OID_ML_DSA_44
);
mldsa_module!(
    mldsa65,
    "ML-DSA-65",
    ml_dsa::MlDsa65,
    3309,
    1952,
    32,
    OID_ML_DSA_65
);
mldsa_module!(
    mldsa87,
    "ML-DSA-87",
    ml_dsa::MlDsa87,
    4627,
    2592,
    32,
    OID_ML_DSA_87
);

// ---- Operation dispatch ---------------------------------------------------

fn usages_arg(args: &serde_json::Value) -> Vec<String> {
    args.get("usages")
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn operation(operation: &str, args: &serde_json::Value) -> Result<serde_json::Value> {
    match operation {
        "modern-key-generate" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let (seed, pk) = match algorithm {
                "ML-KEM-768" => mlkem768::generate()?,
                "ML-KEM-1024" => mlkem1024::generate()?,
                "ML-DSA-44" => mldsa44::generate()?,
                "ML-DSA-65" => mldsa65::generate()?,
                "ML-DSA-87" => mldsa87::generate()?,
                "MLKEM768-X25519" => hybridkem::generate()?,
                other => return Err(anyhow!("unsupported key generation algorithm {other}")),
            };
            Ok(serde_json::json!({ "publicKey": pk, "seed": seed }))
        }
        "modern-key-import" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let format = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let usages = usages_arg(args);
            let extractable = args
                .get("extractable")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let is_jwk = format == "jwk";
            let key_bytes = if is_jwk {
                Vec::new()
            } else {
                bytes_arg(args, "key")?
            };
            let jwk = if is_jwk {
                args.get("key").cloned().unwrap_or(serde_json::Value::Null)
            } else {
                serde_json::Value::Null
            };
            let (pk, seed, key_type) = match algorithm {
                "ML-KEM-768" | "ML-KEM-1024" => {
                    if format == "raw-public" {
                        let m = match algorithm {
                            "ML-KEM-768" => mlkem768::import_raw_public(&key_bytes)?,
                            _ => mlkem1024::import_raw_public(&key_bytes)?,
                        };
                        (m, None, "public")
                    } else if format == "raw-seed" {
                        let (s, p) = match algorithm {
                            "ML-KEM-768" => mlkem768::import_raw_seed(&key_bytes)?,
                            _ => mlkem1024::import_raw_seed(&key_bytes)?,
                        };
                        (p, Some(s), "private")
                    } else if format == "spki" {
                        let m = match algorithm {
                            "ML-KEM-768" => mlkem768::import_spki(&key_bytes)?,
                            _ => mlkem1024::import_spki(&key_bytes)?,
                        };
                        (m, None, "public")
                    } else if format == "pkcs8" {
                        let (s, p) = match algorithm {
                            "ML-KEM-768" => mlkem768::import_pkcs8(&key_bytes)?,
                            _ => mlkem1024::import_pkcs8(&key_bytes)?,
                        };
                        (p, Some(s), "private")
                    } else if format == "jwk" {
                        let (p, s) = match algorithm {
                            "ML-KEM-768" => mlkem768::import_jwk(&jwk, &usages, extractable)?,
                            _ => mlkem1024::import_jwk(&jwk, &usages, extractable)?,
                        };
                        let ty = if s.is_some() { "private" } else { "public" };
                        (p, s, ty)
                    } else {
                        return Err(anyhow!(
                            "Unsupported import format \"{format}\" for ML-KEM."
                        ));
                    }
                }
                "ML-DSA-44" | "ML-DSA-65" | "ML-DSA-87" => {
                    if format == "raw-public" {
                        let m = match algorithm {
                            "ML-DSA-44" => mldsa44::import_raw_public(&key_bytes)?,
                            "ML-DSA-65" => mldsa65::import_raw_public(&key_bytes)?,
                            _ => mldsa87::import_raw_public(&key_bytes)?,
                        };
                        (m, None, "public")
                    } else if format == "raw-seed" {
                        let (s, p) = match algorithm {
                            "ML-DSA-44" => mldsa44::import_raw_seed(&key_bytes)?,
                            "ML-DSA-65" => mldsa65::import_raw_seed(&key_bytes)?,
                            _ => mldsa87::import_raw_seed(&key_bytes)?,
                        };
                        (p, Some(s), "private")
                    } else if format == "spki" {
                        let m = match algorithm {
                            "ML-DSA-44" => mldsa44::import_spki(&key_bytes)?,
                            "ML-DSA-65" => mldsa65::import_spki(&key_bytes)?,
                            _ => mldsa87::import_spki(&key_bytes)?,
                        };
                        (m, None, "public")
                    } else if format == "pkcs8" {
                        let (s, p) = match algorithm {
                            "ML-DSA-44" => mldsa44::import_pkcs8(&key_bytes)?,
                            "ML-DSA-65" => mldsa65::import_pkcs8(&key_bytes)?,
                            _ => mldsa87::import_pkcs8(&key_bytes)?,
                        };
                        (p, Some(s), "private")
                    } else if format == "jwk" {
                        let (p, s) = match algorithm {
                            "ML-DSA-44" => mldsa44::import_jwk(&jwk, &usages, extractable)?,
                            "ML-DSA-65" => mldsa65::import_jwk(&jwk, &usages, extractable)?,
                            _ => mldsa87::import_jwk(&jwk, &usages, extractable)?,
                        };
                        let ty = if s.is_some() { "private" } else { "public" };
                        (p, s, ty)
                    } else {
                        return Err(anyhow!(
                            "Unsupported import format \"{format}\" for ML-DSA."
                        ));
                    }
                }
                "MLKEM768-X25519" => {
                    if format == "raw-seed" {
                        let (s, p) = hybridkem::import_raw_seed(&key_bytes)?;
                        (p, Some(s), "private")
                    } else if format == "raw-public" {
                        (hybridkem::import_raw_public(&key_bytes)?, None, "public")
                    } else if format == "jwk" {
                        let (p, s) = hybridkem::import_jwk(&jwk, &usages, extractable)?;
                        let ty = if s.is_some() { "private" } else { "public" };
                        (p, s, ty)
                    } else {
                        return Err(anyhow!(
                            "Unsupported import format \"{format}\" for MLKEM768-X25519."
                        ));
                    }
                }
                other => return Err(anyhow!("unsupported key import algorithm {other}")),
            };
            Ok(serde_json::json!({
                "publicKey": pk,
                "seed": seed,
                "type": key_type,
            }))
        }
        "modern-key-export" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let format = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let public = bytes_arg(args, "publicKey")?;
            let seed = bytes_arg(args, "seed")?;
            let bytes = match (algorithm, format) {
                ("ML-KEM-768", "spki") => mlkem768::export_spki(&public),
                ("ML-KEM-1024", "spki") => mlkem1024::export_spki(&public),
                ("ML-KEM-768", "pkcs8") => mlkem768::export_pkcs8(&seed),
                ("ML-KEM-1024", "pkcs8") => mlkem1024::export_pkcs8(&seed),
                ("ML-DSA-44", "spki") => mldsa44::export_spki(&public),
                ("ML-DSA-65", "spki") => mldsa65::export_spki(&public),
                ("ML-DSA-87", "spki") => mldsa87::export_spki(&public),
                ("ML-DSA-44", "pkcs8") => mldsa44::export_pkcs8(&seed),
                ("ML-DSA-65", "pkcs8") => mldsa65::export_pkcs8(&seed),
                ("ML-DSA-87", "pkcs8") => mldsa87::export_pkcs8(&seed),
                _ => return Err(anyhow!("unsupported key export {algorithm} {format}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        "ml-kem-encapsulate" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let public = bytes_arg(args, "publicKey")?;
            let (shared, ciphertext) = match algorithm {
                "ML-KEM-768" => mlkem768::encapsulate(&public)?,
                "ML-KEM-1024" => mlkem1024::encapsulate(&public)?,
                "MLKEM768-X25519" => hybridkem::encapsulate(&public)?,
                other => return Err(anyhow!("unsupported encapsulation algorithm {other}")),
            };
            Ok(serde_json::json!({ "sharedKey": shared, "ciphertext": ciphertext }))
        }
        "ml-kem-decapsulate" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let seed = bytes_arg(args, "seed")?;
            let ciphertext = bytes_arg(args, "ciphertext")?;
            let shared = match algorithm {
                "ML-KEM-768" => mlkem768::decapsulate(&seed, &ciphertext)?,
                "ML-KEM-1024" => mlkem1024::decapsulate(&seed, &ciphertext)?,
                "MLKEM768-X25519" => hybridkem::decapsulate(&seed, &ciphertext)?,
                other => return Err(anyhow!("unsupported decapsulation algorithm {other}")),
            };
            Ok(serde_json::json!({ "sharedKey": shared }))
        }
        "ml-dsa-sign" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let seed = bytes_arg(args, "seed")?;
            let data = bytes_arg(args, "data")?;
            let context = bytes_arg(args, "context").unwrap_or_default();
            let signature = match algorithm {
                "ML-DSA-44" => mldsa44::sign(&seed, &data, &context)?,
                "ML-DSA-65" => mldsa65::sign(&seed, &data, &context)?,
                "ML-DSA-87" => mldsa87::sign(&seed, &data, &context)?,
                other => return Err(anyhow!("unsupported signature algorithm {other}")),
            };
            Ok(serde_json::json!({ "bytes": signature }))
        }
        "ml-dsa-verify" => {
            let algorithm = args
                .get("algorithm")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let public = bytes_arg(args, "publicKey")?;
            let signature = bytes_arg(args, "signature")?;
            let data = bytes_arg(args, "data")?;
            let context = bytes_arg(args, "context").unwrap_or_default();
            let ok = match algorithm {
                "ML-DSA-44" => mldsa44::verify(&public, &signature, &data, &context),
                "ML-DSA-65" => mldsa65::verify(&public, &signature, &data, &context),
                "ML-DSA-87" => mldsa87::verify(&public, &signature, &data, &context),
                other => return Err(anyhow!("unsupported verification algorithm {other}")),
            };
            Ok(serde_json::json!({ "ok": ok }))
        }
        _ => Err(anyhow!("unsupported crypto operation")),
    }
}
