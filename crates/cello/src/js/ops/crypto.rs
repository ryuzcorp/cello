// Modified by Ryuz Corp (Cello): node:crypto scrypt; AES-KW key wrap/unwrap (upstream #295); raw EC key import/export (upstream #271).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Web Crypto and node:crypto: the key formats and the primitives.
//!
//! The JS layer in `crypto.js` and `node_crypto.js` validates the arguments,
//! so what arrives here is already well formed. This module holds the key
//! formats — SPKI, PKCS#8, JWK, raw — and the operations that use them. It
//! touches V8 only in its ops.
use super::*;

fn crypto_bytes(value: &serde_json::Value, name: &str) -> Result<Vec<u8>> {
    serde_json::from_value(value.get(name).cloned().unwrap_or_default())
        .map_err(|_| anyhow!("invalid {name} bytes"))
}

fn rsa_uint_from_be(bytes: &[u8]) -> rsa::BoxedUint {
    if bytes.is_empty() {
        rsa::BoxedUint::zero()
    } else {
        rsa::BoxedUint::from_be_slice_vartime(bytes)
    }
}

fn rsa_jwk_uint(value: &serde_json::Value, name: &str) -> Result<rsa::BoxedUint> {
    use base64::Engine;
    let encoded = value
        .get(name)
        .and_then(|value| value.as_str())
        .ok_or_else(|| anyhow!("RSA JWK missing {name} parameter"))?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| anyhow!("invalid RSA JWK {name}"))?;
    Ok(rsa_uint_from_be(&bytes))
}

/// Workerd's RSA import validation: modulus bit length is reported per full
/// byte (`RSA_size() * 8`), must be 256..=16k, and the strict-crypto
/// exponent allowlist applies to imported keys. The even-modulus and p == q
/// refusals below stay stricter than workerd.
fn validate_rsa_jwk_params(n: &rsa::BoxedUint, e: &rsa::BoxedUint) -> Result<()> {
    let modulus_length = (n.bit_width_vartime() as usize).div_ceil(8) * 8;
    if !modulus_length.is_multiple_of(8) || !(256..=16384).contains(&modulus_length) {
        return Err(anyhow!(
            "The modulus length must be a multiple of 8 and between 256 and \
             16k, but {modulus_length} was requested."
        ));
    }
    if e.bit_width_vartime() > 32 {
        return Err(anyhow!(
            "The \"publicExponent\" must be either 3 or 65537, but got a \
             number larger than 2^32."
        ));
    }
    let mut exponent: u32 = 0;
    for &byte in e.to_be_bytes_trimmed_vartime().iter() {
        exponent = (exponent << 8) | u32::from(byte);
    }
    if !matches!(exponent, 3 | 17 | 37 | 65537) {
        return Err(anyhow!(
            "Imported RSA key has invalid publicExponent {exponent}."
        ));
    }
    Ok(())
}

fn rsa_jwk_encode(value: &rsa::BoxedUint) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_be_bytes_trimmed_vartime())
}

const RSA_MAX_MODULUS_BITS: usize = 16384;

fn rsa_pss_salt_len(args: &serde_json::Value) -> Result<usize> {
    let raw = args
        .get("saltLength")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    usize::try_from(raw).map_err(|_| anyhow!("RSA-PSS salt length is too large"))
}

fn rsa_pss_validate_salt_len(modulus_bits: usize, hash_len: usize, salt_len: usize) -> Result<()> {
    let em_len = modulus_bits.saturating_sub(1).div_ceil(8);
    let max = em_len
        .checked_sub(hash_len + 2)
        .ok_or_else(|| anyhow!("RSA key is too small for RSA-PSS with this hash"))?;
    if salt_len > max {
        return Err(anyhow!(
            "RSA-PSS salt length exceeds the maximum for this key and hash"
        ));
    }
    Ok(())
}

fn verify_rsa_algorithm_id(algorithm: &rsa::pkcs8::AlgorithmIdentifierRef<'_>) -> Result<()> {
    algorithm.assert_algorithm_oid(RSA_ENCRYPTION_OID)?;
    if algorithm.parameters_any()? != rsa::pkcs8::der::asn1::Null.into() {
        return Err(anyhow!("invalid RSA algorithm parameters"));
    }
    Ok(())
}

fn rsa_public_key_from_pkcs1_value(key: rsa::pkcs1::RsaPublicKeyRef<'_>) -> Result<rsa::PublicKey> {
    let n = rsa_uint_from_be(key.modulus.as_bytes());
    let e = rsa_uint_from_be(key.public_exponent.as_bytes());
    rsa::PublicKey::new_with_size_limits(n, e, 0..=RSA_MAX_MODULUS_BITS).map_err(Into::into)
}

fn rsa_public_key_from_pkcs1(der: &[u8]) -> Result<rsa::PublicKey> {
    let key = rsa::pkcs1::RsaPublicKeyRef::try_from(der)?;
    rsa_public_key_from_pkcs1_value(key)
}

fn rsa_public_key_from_spki(der: &[u8]) -> Result<rsa::PublicKey> {
    use rsa::pkcs8::der::Decode;
    let spki = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)?;
    verify_rsa_algorithm_id(&spki.algorithm)?;
    let body = spki
        .subject_public_key
        .as_bytes()
        .ok_or_else(|| anyhow!("invalid RSA public key"))?;
    let key = rsa::pkcs1::RsaPublicKeyRef::try_from(body)?;
    rsa_public_key_from_pkcs1_value(key)
}

fn rsa_private_key_from_pkcs1_value(
    key: rsa::pkcs1::RsaPrivateKeyRef<'_>,
) -> Result<rsa::PrivateKey> {
    if key.version() != rsa::pkcs1::Version::TwoPrime {
        return Err(anyhow!("multi-prime RSA keys are not supported"));
    }
    let n = rsa_uint_from_be(key.modulus.as_bytes());
    let e = rsa_uint_from_be(key.public_exponent.as_bytes());
    let d = rsa_uint_from_be(key.private_exponent.as_bytes());
    let p = rsa_uint_from_be(key.prime1.as_bytes());
    let q = rsa_uint_from_be(key.prime2.as_bytes());
    if n.bit_width_vartime() as usize > RSA_MAX_MODULUS_BITS {
        return Err(anyhow!("invalid RSA private key"));
    }
    rsa::PrivateKey::from_components_with_wide_primes(n, e, d, vec![p, q]).map_err(Into::into)
}

fn rsa_private_key_from_pkcs1(der: &[u8]) -> Result<rsa::PrivateKey> {
    let key = rsa::pkcs1::RsaPrivateKeyRef::try_from(der)?;
    rsa_private_key_from_pkcs1_value(key)
}

fn rsa_private_key_from_pkcs8(der: &[u8]) -> Result<rsa::PrivateKey> {
    use rsa::pkcs8::der::Decode;
    let info = rsa::pkcs8::PrivateKeyInfoRef::from_der(der)?;
    verify_rsa_algorithm_id(&info.algorithm)?;
    let key = rsa::pkcs1::RsaPrivateKeyRef::try_from(info.private_key)?;
    rsa_private_key_from_pkcs1_value(key)
}

struct RsaOsRng;

impl rand_core::TryRng for RsaOsRng {
    type Error = core::convert::Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
        let mut bytes = [0u8; 4];
        getrandom::fill(&mut bytes).expect("OS random source unavailable");
        Ok(u32::from_le_bytes(bytes))
    }

    fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
        let mut bytes = [0u8; 8];
        getrandom::fill(&mut bytes).expect("OS random source unavailable");
        Ok(u64::from_le_bytes(bytes))
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Self::Error> {
        getrandom::fill(dst).expect("OS random source unavailable");
        Ok(())
    }
}

impl rand_core::TryCryptoRng for RsaOsRng {}

// Primality uses crypto-primes' preset Flavor::Any (BPSW'21: Miller-Rabin
// base 2 followed by a strong Lucas test). That is stronger than the replaced
// rsa 0.9 num-bigint-dig MR(20)+Lucas path and is not FIPS 186-5 Appendix F;
// crypto_primes::fips exists if a caller ever requires that mode.
fn random_rsa_prime(bits: usize, rng: &mut RsaOsRng) -> Result<crypto_bigint::BoxedUint> {
    use crypto_primes::hazmat::{SetBits, SmallFactorsSieveFactory};
    let factory = SmallFactorsSieveFactory::<crypto_bigint::BoxedUint>::new(
        crypto_primes::Flavor::Any,
        bits as u32,
        SetBits::TwoMsb,
    )
    .map_err(|_| anyhow!("RSA modulusLength is too small"))?;
    crypto_primes::sieve_and_find(rng, factory, |_rng, candidate| {
        crypto_primes::is_prime(crypto_primes::Flavor::Any, candidate)
    })
    .map_err(|_| anyhow!("RSA prime generation failed"))?
    .ok_or_else(|| anyhow!("RSA prime generation failed"))
}

fn generate_rsa_key(bits: usize) -> Result<rsa::PrivateKey> {
    use rsa::traits::PublicKeyParts;
    if bits < 128 || !bits.is_multiple_of(2) {
        return Err(anyhow!("unsupported RSA modulus length {bits}"));
    }
    let p_bits = bits / 2;
    let q_bits = bits - p_bits;
    // Keep the prime search on the isolate thread: workerd's single-threaded
    // BoringSSL model means the request's CPU watchdog charges this work, and a
    // cancelled request cannot leave helper threads running behind it.
    let mut rng = RsaOsRng;
    loop {
        let p = random_rsa_prime(p_bits, &mut rng)?;
        let q = random_rsa_prime(q_bits, &mut rng)?;
        if p == q {
            continue;
        }
        let Ok(key) = rsa::PrivateKey::from_p_q(p, q, rsa::BoxedUint::from(65537u64)) else {
            continue;
        };
        if key.n().as_ref().bit_width_vartime() as usize == bits {
            return Ok(key);
        }
    }
}

fn rsa_oaep_label(label: Vec<u8>) -> Result<Option<Vec<u8>>> {
    if label.is_empty() {
        return Ok(None);
    }
    std::str::from_utf8(&label).map_err(|_| anyhow!("RSA-OAEP labels must contain UTF-8 bytes"))?;
    Ok(Some(label))
}

fn digest_bytes(hash: &str, data: &[u8]) -> Result<Vec<u8>> {
    use sha2::Digest as _;
    Ok(match hash {
        "SHA-256" => sha2::Sha256::digest(data).to_vec(),
        "SHA-384" => sha2::Sha384::digest(data).to_vec(),
        "SHA-512" => sha2::Sha512::digest(data).to_vec(),
        other => return Err(anyhow!("unsupported ECDSA hash {other}")),
    })
}

/// Algorithm OIDs, so a parsed key can say what it is. Same constants as
/// Node's, via deno's `ext/node_crypto/keys.rs`.
const RSA_ENCRYPTION_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
const EC_PUBLIC_KEY_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
const SECP256R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7");
const SECP384R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.34");
const SECP521R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.35");

/// The NIST curves cello reads, as (OID, Node's `namedCurve`, JWK `crv`).
const EC_CURVES: &[(rsa::pkcs8::ObjectIdentifier, &str, &str)] = &[
    (SECP256R1_OID, "prime256v1", "P-256"),
    (SECP384R1_OID, "secp384r1", "P-384"),
    (SECP521R1_OID, "secp521r1", "P-521"),
];

/// Run `$body!(crate)` against whichever curve crate `$crv` names. The three
/// crates share an API, so this is the alternative to writing every EC arm
/// out three times.
macro_rules! ec_curve {
    ($crv:expr, $body:ident) => {
        match $crv {
            "P-256" => $body!(p256),
            "P-384" => $body!(p384),
            "P-521" => $body!(p521),
            other => return Err(anyhow!("unsupported EC curve {other}")),
        }
    };
}
const ED25519_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.101.112");
const X25519_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.101.110");
const DSA_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10040.4.1");

/// A key normalized to one DER encoding: PKCS#8 for private, SPKI for public.
/// Every consumer — the sign and verify ops, `toCryptoKey`, export — then
/// reads one shape rather than five.
struct ParsedKey {
    kind: &'static str,
    der: Vec<u8>,
    details: serde_json::Value,
}

/// X25519 has no DER codec in `x25519-dalek`, and both structures are a
/// fixed shape for a 32-byte key, so they are written out directly. Verified
/// against the `x25519_private.pem` / `x25519_public.pem` fixtures.
fn x25519_pkcs8(scalar: &[u8; 32]) -> Vec<u8> {
    let mut der = vec![
        0x30, 0x2e, // SEQUENCE, 46 bytes
        0x02, 0x01, 0x00, // version 0
        0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, // AlgorithmIdentifier, X25519
        0x04, 0x22, 0x04, 0x20, // OCTET STRING(34) wrapping OCTET STRING(32)
    ];
    der.extend_from_slice(scalar);
    der
}

fn x25519_spki(point: &[u8; 32]) -> Vec<u8> {
    let mut der = vec![
        0x30, 0x2a, // SEQUENCE, 42 bytes
        0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, // AlgorithmIdentifier, X25519
        0x03, 0x21, 0x00, // BIT STRING(33), no unused bits
    ];
    der.extend_from_slice(point);
    der
}

/// The 32 bytes of X25519 material inside a PKCS#8 or SPKI document, and the
/// one place that decides a document really is an X25519 key.
///
/// Two failures live here. First, import passes a document through without
/// re-encoding it, so a worker can hand this module a well-formed document
/// that names X25519 around a body of any length. Every consumer wants exactly
/// 32 bytes, and a tail slice on a shorter body panics — which aborts the
/// process, because a Rust panic cannot unwind through the v8
/// `FunctionCallback` frame above it. Returning the array makes the length a
/// property of the value, so no caller has to remember the rule.
///
/// Second, X25519 is the one algorithm in this file with no DER codec of its
/// own, so nothing else checks its algorithm OID. RFC 8410 gives Ed25519 the
/// identical PKCS#8 and SPKI body shape, and every other algorithm's codec
/// (`ed25519_dalek::SigningKey::from_pkcs8_der`, the `p*` curves, `rsa`)
/// rejects a foreign OID for free. Without the check below, `x25519-derive`
/// would accept an Ed25519 signing key and run its seed as a Montgomery
/// scalar, which is the Ed25519/X25519 key-reuse mistake the two algorithms
/// exist apart to prevent.
fn x25519_material(der: &[u8], private: bool) -> Result<[u8; 32]> {
    use rsa::pkcs8::der::Decode;

    let raw = if private {
        let info = rsa::pkcs8::PrivateKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid X25519 private key"))?;
        if info.algorithm.oid != X25519_OID {
            return Err(anyhow!("not an X25519 private key"));
        }
        // RFC 8410 wraps the scalar in a second OCTET STRING inside the
        // PKCS#8 privateKey field, so that header comes off before the
        // length test.
        info.private_key
            .decode_into::<&rsa::pkcs8::der::asn1::OctetStringRef>()
            .map_err(|_| anyhow!("invalid X25519 private key"))?
            .as_bytes()
            .to_vec()
    } else {
        let info = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid X25519 public key"))?;
        if info.algorithm.oid != X25519_OID {
            return Err(anyhow!("not an X25519 public key"));
        }
        info.subject_public_key
            .as_bytes()
            .ok_or_else(|| anyhow!("invalid X25519 public key"))?
            .to_vec()
    };
    raw.as_slice()
        .try_into()
        .map_err(|_| anyhow!("an X25519 key must be 32 bytes"))
}

/// The JWK `crv` for a parsed EC key, from the `namedCurve` its details
/// already carry.
fn ec_jwk_crv(parsed: &ParsedKey) -> Result<&'static str> {
    let named = parsed.details["namedCurve"]
        .as_str()
        .ok_or_else(|| anyhow!("EC key has no named curve"))?;
    EC_CURVES
        .iter()
        .find(|(_, node, _)| *node == named)
        .map(|(.., crv)| *crv)
        .ok_or_else(|| anyhow!("unsupported EC curve {named}"))
}

/// PEM armour: 64-character base64 lines between the labelled delimiters.
fn pem_wrap(label: &str, bytes: &[u8]) -> String {
    use base64::Engine;
    let body = base64::engine::general_purpose::STANDARD.encode(bytes);
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in body.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).unwrap());
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn base64url(value: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value)
}

fn jwk_bytes(value: &serde_json::Value, kty: &str, name: &str) -> Result<Vec<u8>> {
    use base64::Engine;
    let encoded = value
        .get(name)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("{kty} JWK missing {name} parameter"))?;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| anyhow!("invalid JWK {name}"))
}

/// Salt length OpenSSL uses for a PBES2 export, which is what Node inherits.
const PBES2_SALT_LEN: usize = 8;
/// PBKDF2 iteration count OpenSSL uses for a PBES2 export. Node inherits it,
/// so an encrypted key cello writes costs a reader the same as a Node one.
///
/// This is far weaker than the scrypt cost `pkcs5` reaches for on its own, and
/// deliberately so: an encrypted key is only as strong as the reader that has
/// to open it, and every Node and OpenSSL reader expects these parameters. Do
/// not raise it to harden the KDF -- that hardens cello's keys against cello
/// alone and desyncs the format from the one the ecosystem writes.
const PBES2_ITERATIONS: u32 = 2048;

/// PBES2 parameters for an encrypted PKCS#8 export.
///
/// `pkcs8::PrivateKeyInfo::encrypt` picks scrypt at its recommended cost
/// (2^15 rounds over 32 MiB) and AES-256-CBC, and it ignores the cipher the
/// caller asked for. Node derives with PBKDF2-HMAC-SHA256 over 2048
/// iterations and honours the cipher, so cello builds the parameters itself.
/// The scrypt default also made an export cost seconds, which is why the two
/// crypto suites were slow.
///
/// The cipher name arrives lower-cased from `node_crypto.js`, which is also
/// where an unwritable cipher is refused. A name that reaches the fallback
/// arm here is a bug on that side, not caller input.
fn pbes2_parameters(
    cipher: &str,
    salt: &[u8],
    iv: &[u8; 16],
) -> Result<pkcs8::pkcs5::pbes2::Parameters> {
    use pkcs8::pkcs5::pbes2::{EncryptionScheme, Parameters, Pbkdf2Params};

    let encryption = match cipher {
        "aes-128-cbc" => EncryptionScheme::Aes128Cbc { iv: *iv },
        "aes-192-cbc" => EncryptionScheme::Aes192Cbc { iv: *iv },
        "aes-256-cbc" => EncryptionScheme::Aes256Cbc { iv: *iv },
        other => return Err(anyhow!("unsupported cipher {other}")),
    };
    let kdf = Pbkdf2Params::hmac_sha256(PBES2_ITERATIONS, salt)
        .map_err(|_| anyhow!("invalid PBKDF2 parameters"))?;
    Ok(Parameters {
        kdf: kdf.into(),
        encryption,
    })
}

/// Identify an already-normalized PKCS#8 or SPKI blob and describe it. Node
/// reports `asymmetricKeyType` and `asymmetricKeyDetails` from exactly this.
fn describe_key(der: &[u8], private: bool) -> Result<ParsedKey> {
    use rsa::pkcs8::der::Decode;
    use rsa::traits::PublicKeyParts;

    let (algorithm, curve) = if private {
        let info = rsa::pkcs8::PrivateKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid PKCS#8 private key"))?;
        (info.algorithm.oid, info.algorithm.parameters_oid().ok())
    } else {
        let info = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid SPKI public key"))?;
        (info.algorithm.oid, info.algorithm.parameters_oid().ok())
    };

    match algorithm {
        RSA_ENCRYPTION_OID => {
            // Node reports the modulus length and exponent, so the key has to
            // be parsed rather than merely recognized.
            let (modulus, exponent) = if private {
                let key = rsa_private_key_from_pkcs8(der)
                    .map_err(|_| anyhow!("invalid RSA private key"))?;
                (
                    (key.n().as_ref().bit_width_vartime() as usize).div_ceil(8) * 8,
                    key.e().clone(),
                )
            } else {
                let key =
                    rsa_public_key_from_spki(der).map_err(|_| anyhow!("invalid RSA public key"))?;
                (
                    (key.n().as_ref().bit_width_vartime() as usize).div_ceil(8) * 8,
                    key.e().clone(),
                )
            };
            Ok(ParsedKey {
                kind: "rsa",
                der: der.to_vec(),
                details: serde_json::json!({
                    "modulusLength": modulus,
                    "publicExponent": exponent.to_string_radix_vartime(10),
                }),
            })
        }
        EC_PUBLIC_KEY_OID => {
            // Resolve the curve from the key, so every later operation uses
            // the matching implementation instead of assuming P-256.
            let curve = curve.ok_or_else(|| anyhow!("EC key has no named curve"))?;
            let named = EC_CURVES
                .iter()
                .find(|(oid, ..)| *oid == curve)
                .ok_or_else(|| anyhow!("unsupported EC curve {curve}"))?
                .1;
            Ok(ParsedKey {
                kind: "ec",
                der: der.to_vec(),
                details: serde_json::json!({ "namedCurve": named }),
            })
        }
        ED25519_OID => Ok(ParsedKey {
            kind: "ed25519",
            der: der.to_vec(),
            details: serde_json::json!({}),
        }),
        DSA_OID => {
            use dsa::pkcs8::DecodePrivateKey;
            use dsa::pkcs8::DecodePublicKey;
            use dsa::Components;
            let sizes = |components: &Components| {
                (
                    components.p().as_ref().bit_width_vartime(),
                    components.q().as_ref().bit_width_vartime(),
                )
            };
            let (modulus, divisor) = if private {
                let key = dsa::SigningKey::from_pkcs8_der(der)
                    .map_err(|_| anyhow!("invalid DSA private key"))?;
                sizes(key.verifying_key().components())
            } else {
                let key = dsa::VerifyingKey::from_public_key_der(der)
                    .map_err(|_| anyhow!("invalid DSA public key"))?;
                sizes(key.components())
            };
            Ok(ParsedKey {
                kind: "dsa",
                der: der.to_vec(),
                details: serde_json::json!({
                    "modulusLength": modulus,
                    "divisorLength": divisor,
                }),
            })
        }
        X25519_OID => {
            // Classify by the OID *and* the body. Import passes a document
            // through without re-encoding it, so without this call a
            // well-formed PKCS#8 naming X25519 around an empty OCTET STRING
            // becomes a `ParsedKey` of kind x25519 that holds no key, and
            // every consumer then has to re-check a length the type claims.
            x25519_material(der, private)?;
            Ok(ParsedKey {
                kind: "x25519",
                der: der.to_vec(),
                details: serde_json::json!({}),
            })
        }
        other => Err(anyhow!(
            "unsupported key algorithm {other}; cello implements RSA, EC P-256 and Ed25519"
        )),
    }
}

/// PEM label -> the DER structure inside it. Node keys the whole import off
/// this, because the label is the only self-description a PEM file carries.
fn pem_structure(label: &str) -> Result<&'static str> {
    Ok(match label {
        "PRIVATE KEY" => "pkcs8",
        "RSA PRIVATE KEY" => "pkcs1",
        "EC PRIVATE KEY" => "sec1",
        "DSA PRIVATE KEY" => "dsa-traditional",
        "PUBLIC KEY" => "spki",
        "RSA PUBLIC KEY" => "pkcs1-public",
        // Handled before this point, where the passphrase is in scope.
        "ENCRYPTED PRIVATE KEY" => "pkcs8",
        other => return Err(anyhow!("unsupported PEM label \"{other}\"")),
    })
}

/// Re-encode any accepted private structure as PKCS#8, and any public one as
/// SPKI.
fn normalize_key(der: &[u8], structure: &str) -> Result<(Vec<u8>, bool)> {
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::pkcs8::EncodePublicKey;
    match structure {
        "pkcs8" => Ok((der.to_vec(), true)),
        "spki" => Ok((der.to_vec(), false)),
        "pkcs1" => {
            let key = rsa_private_key_from_pkcs1(der)
                .map_err(|_| anyhow!("invalid PKCS#1 RSA private key"))?;
            Ok((key.to_pkcs8_der()?.as_bytes().to_vec(), true))
        }
        "pkcs1-public" => {
            let key = rsa_public_key_from_pkcs1(der)
                .map_err(|_| anyhow!("invalid PKCS#1 RSA public key"))?;
            Ok((key.to_public_key_der()?.as_bytes().to_vec(), false))
        }
        // OpenSSL's traditional DSA key: a bare SEQUENCE of six INTEGERs
        // with no algorithm identifier, so it has to be read field by field
        // and rebuilt as PKCS#8. Same shape deno parses.
        "dsa-traditional" => {
            use dsa::pkcs8::der::asn1::UintRef;
            use dsa::pkcs8::der::{Decode, Reader, SliceReader};
            use dsa::pkcs8::EncodePrivateKey;
            let mut reader =
                SliceReader::new(der).map_err(|_| anyhow!("invalid DSA private key"))?;
            let key = reader
                .sequence(|seq| -> Result<_, dsa::pkcs8::der::Error> {
                    let _version = UintRef::decode(seq)?;
                    let mut field = || -> Result<Vec<u8>, dsa::pkcs8::der::Error> {
                        Ok(UintRef::decode(seq)?.as_bytes().to_vec())
                    };
                    let (p, q, g, y, x) = (field()?, field()?, field()?, field()?, field()?);
                    let bad = || {
                        dsa::pkcs8::der::Error::from(dsa::pkcs8::der::Tag::Sequence.value_error())
                    };
                    let p_uint = dsa::BoxedUint::from_be_slice_vartime(&p);
                    let q_uint = dsa::BoxedUint::from_be_slice_vartime(&q);
                    let g_uint = dsa::BoxedUint::from_be_slice_vartime(&g);
                    let precision = p_uint.bits_precision();
                    let y_uint = dsa::BoxedUint::from_be_slice(&y, precision).map_err(|_| bad())?;
                    let x_uint = dsa::BoxedUint::from_be_slice(&x, precision).map_err(|_| bad())?;
                    let components = dsa::Components::from_components(p_uint, q_uint, g_uint)
                        .map_err(|_| bad())?;
                    let verifying = dsa::VerifyingKey::from_components(components, y_uint)
                        .map_err(|_| bad())?;
                    dsa::SigningKey::from_components(verifying, x_uint).map_err(|_| bad())
                })
                .map_err(|_| anyhow!("invalid DSA private key"))?;
            Ok((key.to_pkcs8_der()?.as_bytes().to_vec(), true))
        }
        "sec1" => {
            // SEC1 names no algorithm, so P-256 is the only reading cello has.
            let key = p256::SecretKey::from_sec1_der(der)
                .map_err(|_| anyhow!("invalid SEC1 EC private key (cello implements P-256)"))?;
            Ok((
                p256::pkcs8::EncodePrivateKey::to_pkcs8_der(&key)?
                    .as_bytes()
                    .to_vec(),
                true,
            ))
        }
        other => Err(anyhow!("unsupported key structure \"{other}\"")),
    }
}

/// Node does not trust the caller's `type` for DER input — it sniffs, so the
/// same PKCS#1 blob imports whether the caller says `pkcs1`, `pkcs8` or
/// `sec1`. `crypto-keys-test.js` asserts exactly that ("All three of these
/// variations should work, despite the type being different"), so the stated
/// structure is only a hint about which decoder to try first.
fn normalize_key_sniffing(der: &[u8], stated: Option<&str>, want_private: bool) -> Result<Vec<u8>> {
    // `pkcs8` is exact; every other hint falls back. The suite pins both
    // halves: a PKCS#8 blob imports whether it is called pkcs1, pkcs8 or
    // sec1, but a PKCS#1 blob called `pkcs8` must fail -- "just like with
    // Node.js ... tho oddly sec1 is ok. Silly software."
    let candidates: &[&str] = match (want_private, stated) {
        (true, Some("pkcs8")) => &["pkcs8"],
        (true, _) => &["pkcs8", "pkcs1", "sec1"],
        (false, _) => &["spki", "pkcs1-public"],
    };
    let mut order: Vec<&str> = stated
        .into_iter()
        .filter(|s| candidates.contains(s))
        .collect();
    order.extend(candidates.iter().filter(|s| Some(**s) != stated));

    let mut last = None;
    for structure in order {
        // A structure that decodes but yields the wrong visibility is not a
        // match either, so validate all the way through identification.
        if let Ok((der, is_private)) = normalize_key(der, structure) {
            if is_private == want_private && describe_key(&der, is_private).is_ok() {
                return Ok(der);
            }
        }
        last = Some(structure);
    }
    let _ = last;
    // Node's wording, which the suite matches on exactly.
    Err(anyhow!("Failed to parse private key"))
}

/// A JWK becomes the same normalized DER, so JWK input costs nothing extra
/// downstream.
fn key_from_jwk(jwk: &serde_json::Value, want_private: bool, webcrypto: bool) -> Result<Vec<u8>> {
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::pkcs8::EncodePublicKey;
    let kty = jwk
        .get("kty")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let curve = jwk.get("crv").and_then(serde_json::Value::as_str);
    // A curve-bearing kty with no `crv` is a malformed JWK, not an
    // unsupported one, and Node distinguishes the two by message.
    if matches!(kty, "EC" | "OKP") && curve.is_none() {
        return Err(anyhow!("{kty} JWK missing crv parameter"));
    }
    match (kty, curve) {
        ("RSA", _) => {
            let n = rsa_jwk_uint(jwk, "n")?;
            let e = rsa_jwk_uint(jwk, "e")?;
            if webcrypto {
                validate_rsa_jwk_params(&n, &e)?;
            }
            if want_private {
                use rsa::traits::PrivateKeyParts;
                // The CRT parameters are all-or-none, as in workerd, and
                // must match the values the key computes. The d-only form
                // stays refused because cello's RSA implementation needs the
                // factors.
                let d = rsa_jwk_uint(jwk, "d")?;
                let crt_fields = ["p", "q", "dp", "dq", "qi"];
                let present = crt_fields
                    .iter()
                    .filter(|field| jwk.get(**field).is_some())
                    .count();
                if present == 0 {
                    return Err(anyhow!("RSA JWK missing p parameter"));
                }
                if present != 5 {
                    return Err(anyhow!(
                        "Invalid RSA private key in JSON Web Key; if one \
                         Prime Factor or CRT Exponent/Coefficient parameter \
                         is present, then they must all be present (\"p\", \
                         \"q\", \"dp\", \"dq\", \"qi\")."
                    ));
                }
                let p = rsa_jwk_uint(jwk, "p")?;
                let q = rsa_jwk_uint(jwk, "q")?;
                let dp = rsa_jwk_uint(jwk, "dp")?;
                let dq = rsa_jwk_uint(jwk, "dq")?;
                let qi = rsa_jwk_uint(jwk, "qi")?;
                let mut key =
                    rsa::PrivateKey::from_components_with_wide_primes(n, e, d, vec![p, q])?;
                key.precompute()?;
                let missing_crt = || anyhow!("RSA key has no CRT parameters");
                if key.dp().ok_or_else(missing_crt)? != &dp {
                    return Err(anyhow!("RSA JWK dp does not match key"));
                }
                if key.dq().ok_or_else(missing_crt)? != &dq {
                    return Err(anyhow!("RSA JWK dq does not match key"));
                }
                if key.crt_coefficient().ok_or_else(missing_crt)? != qi {
                    return Err(anyhow!("RSA JWK qi does not match key"));
                }
                Ok(key.to_pkcs8_der()?.as_bytes().to_vec())
            } else {
                let key = rsa::PublicKey::new_with_size_limits(n, e, 0..=RSA_MAX_MODULUS_BITS)?;
                Ok(key.to_public_key_der()?.as_bytes().to_vec())
            }
        }
        ("EC", Some(crv)) => {
            // x and y are checked even for a private key, and before d,
            // because that is the order Web Crypto reports an invalid JWK in:
            // the point is validated before the private scalar so a JWK with
            // both broken reports the coordinates (workerd #8770).
            let field_len = match crv {
                "P-256" => 32,
                "P-384" => 48,
                "P-521" => 66,
                _ => return Err(anyhow!("unsupported EC curve {crv}")),
            };
            let pad_coordinate = |bytes: Vec<u8>, error: String| -> Result<Vec<u8>> {
                let start = bytes
                    .iter()
                    .position(|byte| *byte != 0)
                    .unwrap_or(bytes.len());
                let trimmed = &bytes[start..];
                if trimmed.len() > field_len {
                    return Err(anyhow!("{error}"));
                }
                let mut padded = vec![0u8; field_len];
                padded[field_len - trimmed.len()..].copy_from_slice(trimmed);
                Ok(padded)
            };
            let x = pad_coordinate(
                jwk_bytes(jwk, "EC", "x")?,
                format!("invalid {crv} JWK public point"),
            )?;
            let y = pad_coordinate(
                jwk_bytes(jwk, "EC", "y")?,
                format!("invalid {crv} JWK public point"),
            )?;
            macro_rules! import {
                ($c:ident) => {{
                    let mut sec1 = Vec::with_capacity(1 + x.len() + y.len());
                    sec1.push(0x04); // uncompressed point
                    sec1.extend_from_slice(&x);
                    sec1.extend_from_slice(&y);
                    let public = $c::PublicKey::from_sec1_bytes(&sec1)
                        .map_err(|_| anyhow!("invalid {} JWK public point", crv))?;
                    if want_private {
                        let d = pad_coordinate(
                            jwk_bytes(jwk, "EC", "d")?,
                            format!("invalid {crv} JWK private scalar"),
                        )?;
                        let key = $c::SecretKey::from_slice(&d)
                            .map_err(|_| anyhow!("invalid {} JWK private scalar", crv))?;
                        // x and y are not decoration: a JWK whose public
                        // point does not match its scalar describes two
                        // different keys, and signing with it would produce
                        // signatures nobody can verify against the x/y the
                        // caller believes they imported.
                        use $c::elliptic_curve::sec1::ToSec1Point;
                        let point = key.public_key().to_sec1_point(false);
                        if point.x().map(|v| v.as_slice()) != Some(x.as_slice())
                            || point.y().map(|v| v.as_slice()) != Some(y.as_slice())
                        {
                            return Err(anyhow!(
                                "{} JWK private key is inconsistent with its public point",
                                crv
                            ));
                        }
                        $c::pkcs8::EncodePrivateKey::to_pkcs8_der(&key)?
                            .as_bytes()
                            .to_vec()
                    } else {
                        $c::pkcs8::EncodePublicKey::to_public_key_der(&public)?
                            .as_bytes()
                            .to_vec()
                    }
                }};
            }
            Ok(ec_curve!(crv, import))
        }
        ("OKP", Some("X25519")) => {
            // x25519-dalek has no DER codec, so the 32 raw bytes are wrapped
            // by hand. Both structures are fixed-shape for this algorithm:
            // PKCS#8 carries the scalar in an OCTET STRING inside an OCTET
            // STRING, SPKI the public point as a BIT STRING.
            let x = jwk_bytes(jwk, "OKP", "x")?;
            let point: [u8; 32] = x
                .as_slice()
                .try_into()
                .map_err(|_| anyhow!("X25519 JWK public key must be 32 bytes"))?;
            if want_private {
                let d = jwk_bytes(jwk, "OKP", "d")?;
                let seed: [u8; 32] = d
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("X25519 JWK private key must be 32 bytes"))?;
                Ok(x25519_pkcs8(&seed))
            } else {
                Ok(x25519_spki(&point))
            }
        }
        ("OKP", Some("Ed25519")) => {
            let x = jwk_bytes(jwk, "OKP", "x")?;
            let point: [u8; 32] = x
                .as_slice()
                .try_into()
                .map_err(|_| anyhow!("Ed25519 JWK public key must be 32 bytes"))?;
            if want_private {
                let d = jwk_bytes(jwk, "OKP", "d")?;
                let seed: [u8; 32] = d
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("Ed25519 JWK private key must be 32 bytes"))?;
                let key = ed25519_dalek::SigningKey::from_bytes(&seed);
                use ed25519_dalek::pkcs8::EncodePrivateKey;
                Ok(key.to_pkcs8_der()?.as_bytes().to_vec())
            } else {
                let key = ed25519_dalek::VerifyingKey::from_bytes(&point)
                    .map_err(|_| anyhow!("invalid Ed25519 JWK public key"))?;
                use ed25519_dalek::pkcs8::EncodePublicKey;
                Ok(key.to_public_key_der()?.as_bytes().to_vec())
            }
        }
        _ => Err(anyhow!(
            "JWK {} key import is not implemented for this key type",
            if want_private { "private" } else { "public" }
        )),
    }
}

/// The small-order Ed25519 points, including their non-canonical encodings,
/// with the sign bit ignored. The list is libsodium's ge25519_has_small_order
/// table, as workerd's `webcrypto_ed25519_spec_verify` check uses it.
const SMALL_ORDER_ED25519_POINTS: [[u8; 32]; 7] = [
    // 0 (order 4)
    [
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ],
    // 1 (order 1)
    [
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ],
    // order 8
    [
        0x26, 0xe8, 0x95, 0x8f, 0xc2, 0xb2, 0x27, 0xb0, 0x45, 0xc3, 0xf4, 0x89, 0xf2, 0xef, 0x98,
        0xf0, 0xd5, 0xdf, 0xac, 0x05, 0xd3, 0xc6, 0x33, 0x39, 0xb1, 0x38, 0x02, 0x88, 0x6d, 0x53,
        0xfc, 0x05,
    ],
    // order 8
    [
        0xc7, 0x17, 0x6a, 0x70, 0x3d, 0x4d, 0xd8, 0x4f, 0xba, 0x3c, 0x0b, 0x76, 0x0d, 0x10, 0x67,
        0x0f, 0x2a, 0x20, 0x53, 0xfa, 0x2c, 0x39, 0xcc, 0xc6, 0x4e, 0xc7, 0xfd, 0x77, 0x92, 0xac,
        0x03, 0x7a,
    ],
    // p - 1 (order 2)
    [
        0xec, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0x7f,
    ],
    // p, a non-canonical 0 (order 4)
    [
        0xed, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0x7f,
    ],
    // p + 1, a non-canonical 1 (order 1)
    [
        0xee, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0x7f,
    ],
];

fn is_small_order_ed25519_point(point: &[u8]) -> bool {
    point.len() == 32
        && SMALL_ORDER_ED25519_POINTS
            .iter()
            .any(|candidate| point[..31] == candidate[..31] && (point[31] & 0x7f) == candidate[31])
}

fn crypto_operation(operation: &str, args: &serde_json::Value) -> Result<serde_json::Value> {
    match operation {
        "hmac-sign" => {
            use hmac::Mac;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(|value| value.as_str())
                .unwrap_or("SHA-256");
            if !hash.eq_ignore_ascii_case("SHA-256") && !hash.eq_ignore_ascii_case("SHA256") {
                return Err(anyhow!("unsupported HMAC hash"));
            }
            let mut mac = <hmac::Hmac<sha2::Sha256> as hmac::KeyInit>::new_from_slice(&key)
                .map_err(|_| anyhow!("invalid HMAC key"))?;
            mac.update(&data);
            Ok(serde_json::json!({ "bytes": mac.finalize().into_bytes().to_vec() }))
        }
        // ECDH. Web Crypto's deriveBits returns the raw shared secret -- the
        // x coordinate of the shared point -- with no KDF applied. Its length
        // is the curve's field size, which is why a null `length` is
        // answerable at all.
        "ecdh-derive" => {
            let private = crypto_bytes(args, "private")?;
            let public = crypto_bytes(args, "public")?;
            let crv = ec_jwk_crv(&describe_key(&private, true)?)?;
            if crv != ec_jwk_crv(&describe_key(&public, false)?)? {
                return Err(anyhow!("ECDH keys are on different curves"));
            }
            macro_rules! derive {
                ($c:ident) => {{
                    use $c::pkcs8::DecodePrivateKey;
                    use $c::pkcs8::DecodePublicKey;
                    let secret = $c::SecretKey::from_pkcs8_der(&private)
                        .map_err(|_| anyhow!("invalid ECDH private key"))?;
                    let point = $c::PublicKey::from_public_key_der(&public)
                        .map_err(|_| anyhow!("invalid ECDH public key"))?;
                    $c::elliptic_curve::ecdh::diffie_hellman(
                        secret.to_nonzero_scalar(),
                        point.as_affine(),
                    )
                    .raw_secret_bytes()
                    .to_vec()
                }};
            }
            Ok(serde_json::json!({ "bytes": ec_curve!(crv, derive) }))
        }
        // X25519 key agreement, the Secure Curves half of `deriveBits`. The
        // secret is the raw 32-byte point with no KDF applied, so it answers
        // a null `length` the same way `ecdh-derive` does for a NIST curve.
        // The two ops stay separate because X25519 has no `namedCurve` and no
        // `elliptic_curve` codec, so nothing in the macro above applies.
        "x25519-derive" => {
            let private = crypto_bytes(args, "private")?;
            let public = crypto_bytes(args, "public")?;
            let secret = x25519_dalek::StaticSecret::from(x25519_material(&private, true)?);
            let point = x25519_dalek::PublicKey::from(x25519_material(&public, false)?);
            let shared = secret.diffie_hellman(&point);
            // A low-order peer point drives the result to all zeroes, which
            // carries none of our scalar: both sides would agree on a secret
            // the attacker also knows. Web Crypto names this failure, so it
            // must not reach the caller as bytes.
            if !shared.was_contributory() {
                return Err(anyhow!("X25519 derived a non-contributory shared secret"));
            }
            Ok(serde_json::json!({ "bytes": shared.as_bytes().to_vec() }))
        }
        "ed25519-sign" => {
            use ed25519_dalek::pkcs8::DecodePrivateKey;
            use ed25519_dalek::Signer;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let key = ed25519_dalek::SigningKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("invalid Ed25519 PKCS#8 key"))?;
            Ok(serde_json::json!({ "bytes": key.sign(&data).to_bytes().to_vec() }))
        }
        "p256-sign" => {
            use p256::ecdsa::signature::Signer;
            use p256::pkcs8::DecodePrivateKey;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let key = p256::ecdsa::SigningKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("invalid P-256 PKCS#8 key"))?;
            let signature: p256::ecdsa::Signature = key.sign(&data);
            Ok(serde_json::json!({ "bytes": signature.to_bytes().to_vec() }))
        }
        // JWT verification is the reason these exist: RS256 and ES256 are what
        // token issuers sign with (denoland/celld#124). Both take an SPKI
        // public key, matching `importKey("spki", ...)`.
        // node:crypto's one-shot sign()/verify(). Web Crypto's ops above take
        // raw r||s for ECDSA; Node defaults to DER, so these are separate
        // entry points rather than flags on those.
        "ed25519-verify" => {
            use ed25519_dalek::pkcs8::DecodePublicKey;
            use ed25519_dalek::Verifier;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let key = ed25519_dalek::VerifyingKey::from_public_key_der(&key)
                .map_err(|_| anyhow!("invalid Ed25519 SPKI key"))?;
            let strict = args
                .get("strict")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if strict
                && (is_small_order_ed25519_point(&key.to_bytes())
                    || signature
                        .get(..32)
                        .is_some_and(is_small_order_ed25519_point))
            {
                return Ok(serde_json::json!({ "ok": false }));
            }
            let ok = ed25519_dalek::Signature::from_slice(&signature)
                .map(|signature| key.verify(&data, &signature).is_ok())
                .unwrap_or(false);
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-pkcs1-sign" => {
            use rsa::signature::{RandomizedSigner, SignatureEncoding};
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key =
                rsa_private_key_from_pkcs8(&key).map_err(|_| anyhow!("invalid RSA private key"))?;
            macro_rules! sign {
                ($hash:ty) => {
                    rsa::pkcs1v15::SigningKey::<$hash>::new(key)
                        // PKCS#1 v1.5 produces the same signature with or
                        // without randomness. The RNG blinds the private-key
                        // operation, so its timing does not expose the key.
                        .try_sign_with_rng(&mut crate::OsRng, &data)
                        .map_err(|_| anyhow!("RSA signing failed"))?
                        .to_vec()
                };
            }
            let bytes = match hash {
                "SHA-256" => sign!(sha2::Sha256),
                "SHA-384" => sign!(sha2::Sha384),
                "SHA-512" => sign!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA sign hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        // Node's ECDSA signatures are DER by default (`dsaEncoding`), where
        // Web Crypto's are raw r||s.
        "ec-sign-der" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let digest = digest_bytes(hash, &data)?;
            let parsed = describe_key(&key, true)?;
            let crv = ec_jwk_crv(&parsed)?;
            macro_rules! sign {
                ($c:ident) => {{
                    use $c::ecdsa::signature::hazmat::PrehashSigner;
                    use $c::pkcs8::DecodePrivateKey;
                    let secret = $c::SecretKey::from_pkcs8_der(&key)
                        .map_err(|_| anyhow!("invalid {crv} PKCS#8 key"))?;
                    let key = $c::ecdsa::SigningKey::from_slice(secret.to_bytes().as_slice())
                        .map_err(|_| anyhow!("invalid {crv} signing key"))?;
                    let signature: $c::ecdsa::Signature = key
                        .sign_prehash(&digest)
                        .map_err(|_| anyhow!("could not sign with {crv}"))?;
                    signature.to_der().as_bytes().to_vec()
                }};
            }
            Ok(serde_json::json!({ "bytes": ec_curve!(crv, sign) }))
        }
        "ec-verify-der" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let digest = digest_bytes(hash, &data)?;
            let parsed = describe_key(&key, false)?;
            let crv = ec_jwk_crv(&parsed)?;
            macro_rules! verify {
                ($c:ident) => {{
                    use $c::ecdsa::signature::hazmat::PrehashVerifier;
                    use $c::elliptic_curve::sec1::ToSec1Point;
                    use $c::pkcs8::DecodePublicKey;
                    let public = $c::PublicKey::from_public_key_der(&key)
                        .map_err(|_| anyhow!("invalid {crv} SPKI key"))?;
                    let point = public.to_sec1_point(false);
                    let key = $c::ecdsa::VerifyingKey::from_sec1_bytes(point.as_bytes())
                        .map_err(|_| anyhow!("invalid {crv} verifying key"))?;
                    $c::ecdsa::DerSignature::try_from(signature.as_slice())
                        .ok()
                        .and_then(|signature| $c::ecdsa::Signature::try_from(signature).ok())
                        .map(|signature| key.verify_prehash(&digest, &signature).is_ok())
                        .unwrap_or(false)
                }};
            }
            let ok = ec_curve!(crv, verify);
            Ok(serde_json::json!({ "ok": ok }))
        }
        "p256-verify" => {
            use p256::ecdsa::signature::Verifier;
            use p256::pkcs8::DecodePublicKey;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let key = p256::ecdsa::VerifyingKey::from_public_key_der(&key)
                .map_err(|_| anyhow!("invalid P-256 SPKI key"))?;
            // WebCrypto passes ECDSA signatures as raw r||s, not DER.
            let ok = p256::ecdsa::Signature::from_slice(&signature)
                .map(|signature| key.verify(&data, &signature).is_ok())
                .unwrap_or(false);
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-pkcs1-verify" => {
            use rsa::signature::Verifier;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256")
                .to_string();
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA SPKI key"))?;
            macro_rules! verify {
                ($hash:ty) => {{
                    let key = rsa::pkcs1v15::VerifyingKey::<$hash>::new(key);
                    rsa::pkcs1v15::Signature::from_bytes_with_max_len(
                        signature.as_slice(),
                        RSA_MAX_MODULUS_BITS.div_ceil(8),
                    )
                    .map(|signature| key.verify(&data, &signature).is_ok())
                    .unwrap_or(false)
                }};
            }
            let ok = match hash.as_str() {
                "SHA-256" => verify!(sha2::Sha256),
                "SHA-384" => verify!(sha2::Sha384),
                "SHA-512" => verify!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA verify hash {other}")),
            };
            Ok(serde_json::json!({ "ok": ok }))
        }
        // Web Crypto RSA-PSS. Both halves take the caller's salt length:
        // verification with a different salt than the signer used must fail,
        // as it does on workerd.
        "rsa-pss-sign" => {
            use rsa::signature::RandomizedSigner;
            use rsa::signature::SignatureEncoding;
            use rsa::traits::PublicKeyParts;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let salt_len = rsa_pss_salt_len(args)?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key =
                rsa_private_key_from_pkcs8(&key).map_err(|_| anyhow!("invalid RSA private key"))?;
            let modulus_bits = key.n().as_ref().bit_width_vartime() as usize;
            macro_rules! sign {
                ($hash:ty, $hash_len:expr) => {{
                    rsa_pss_validate_salt_len(modulus_bits, $hash_len, salt_len)?;
                    let signing = rsa::pss::SigningKey::<$hash>::new_with_salt_len(key, salt_len);
                    signing
                        .try_sign_with_rng(&mut crate::OsRng, &data)
                        .map_err(|_| anyhow!("RSA-PSS signing failed"))?
                        .to_vec()
                }};
            }
            let bytes = match hash {
                "SHA-256" => sign!(sha2::Sha256, 32),
                "SHA-384" => sign!(sha2::Sha384, 48),
                "SHA-512" => sign!(sha2::Sha512, 64),
                other => return Err(anyhow!("unsupported RSA sign hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        "rsa-pss-verify" => {
            use rsa::signature::Verifier;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256")
                .to_string();
            let salt_len = args
                .get("saltLength")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let salt_len = usize::try_from(salt_len).unwrap_or(usize::MAX);
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA SPKI key"))?;
            macro_rules! verify {
                ($hash:ty) => {{
                    let key = rsa::pss::VerifyingKey::<$hash>::new_with_salt_len(key, salt_len);
                    rsa::pss::Signature::from_bytes_with_max_len(
                        signature.as_slice(),
                        RSA_MAX_MODULUS_BITS.div_ceil(8),
                    )
                    .map(|signature| key.verify(&data, &signature).is_ok())
                    .unwrap_or(false)
                }};
            }
            let ok = match hash.as_str() {
                "SHA-256" => verify!(sha2::Sha256),
                "SHA-384" => verify!(sha2::Sha384),
                "SHA-512" => verify!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA verify hash {other}")),
            };
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-oaep-encrypt" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let label = crypto_bytes(args, "label")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA public key"))?;
            let label = rsa_oaep_label(label)?;
            macro_rules! encrypt {
                ($digest:ty) => {{
                    let padding = match label.clone() {
                        Some(label) => rsa::Oaep::<$digest>::new_with_label(label),
                        None => rsa::Oaep::<$digest>::new(),
                    };
                    key.encrypt(&mut crate::OsRng, padding, &data)?
                }};
            }
            let bytes = match hash {
                "SHA-1" => encrypt!(sha1::Sha1),
                "SHA-256" => encrypt!(sha2::Sha256),
                "SHA-384" => encrypt!(sha2::Sha384),
                "SHA-512" => encrypt!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA-OAEP hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        "rsa-oaep-decrypt" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let label = crypto_bytes(args, "label")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key =
                rsa_private_key_from_pkcs8(&key).map_err(|_| anyhow!("invalid RSA private key"))?;
            let label = rsa_oaep_label(label)?;
            // The plain decrypt API omits RSA blinding. Use the randomized
            // API so repeated attacker-controlled ciphertexts do not expose
            // the private key through operation timing.
            macro_rules! decrypt {
                ($digest:ty) => {{
                    let padding = match label.clone() {
                        Some(label) => rsa::Oaep::<$digest>::new_with_label(label),
                        None => rsa::Oaep::<$digest>::new(),
                    };
                    key.decrypt_blinded(&mut crate::OsRng, padding, &data)?
                }};
            }
            let bytes = match hash {
                "SHA-1" => decrypt!(sha1::Sha1),
                "SHA-256" => decrypt!(sha2::Sha256),
                "SHA-384" => decrypt!(sha2::Sha384),
                "SHA-512" => decrypt!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA-OAEP hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        // AES key wrap (RFC 3394) for Web Crypto's AES-KW `wrapKey` and
        // `unwrapKey`. One AES block at a time through the `aes` crate's
        // block API, exactly the primitive the RFC is written against; the
        // IV check on unwrap is the integrity signal `wrapKey` round-trips
        // must fail with.
        "aes-kw-wrap" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            Ok(serde_json::json!({ "bytes": aes_kw_wrap(&key, &data)? }))
        }
        "aes-kw-unwrap" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            Ok(serde_json::json!({ "bytes": aes_kw_unwrap(&key, &data)? }))
        }
        // `createPublicKey` / `createPrivateKey`. Accepts every input shape
        // Node does — PEM, bare DER with a stated structure, or a JWK — and
        // answers with one normalized DER plus what Node reports as
        // `asymmetricKeyType` and `asymmetricKeyDetails`.
        "asym-key-import" => {
            let format = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("pem");
            let want_private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            let webcrypto = args
                .get("webcrypto")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let (der, is_private) = if format == "jwk" {
                let jwk = args.get("key").ok_or_else(|| anyhow!("missing JWK"))?;
                (key_from_jwk(jwk, want_private, webcrypto)?, want_private)
            } else if format == "raw" {
                let key = crypto_bytes(args, "key")?;
                let curve = args
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                // An EC public key's `raw` form is the SEC1 point,
                // uncompressed or compressed (upstream #271). The curve
                // cannot be read off the bytes and arrives in `namedCurve`.
                // Only a public key has a `raw` form, so `visibility` is
                // not consulted.
                if curve == "ec" {
                    let named = args
                        .get("namedCurve")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default();
                    macro_rules! import_ec {
                        ($c:ident) => {{
                            use $c::pkcs8::EncodePublicKey;
                            let key = $c::PublicKey::from_sec1_bytes(&key)
                                .map_err(|_| anyhow!("invalid {named} public key"))?;
                            key.to_public_key_der()
                                .map_err(|_| anyhow!("invalid {named} public key"))?
                                .as_bytes()
                                .to_vec()
                        }};
                    }
                    (ec_curve!(named, import_ec), false)
                } else {
                    // Web Crypto's `raw` format for the Secure Curves: a public
                    // key is its 32-byte point, with no structure around it. The
                    // curve therefore cannot be read off the bytes and arrives in
                    // `type`.
                    let point: [u8; 32] = key
                        .as_slice()
                        .try_into()
                        .map_err(|_| anyhow!("a {curve} raw public key must be 32 bytes"))?;
                    let der = match curve {
                        "X25519" => x25519_spki(&point),
                        "Ed25519" => {
                            use ed25519_dalek::pkcs8::EncodePublicKey;
                            // Unlike X25519, an Ed25519 point has to decompress
                            // to a curve point, so a bad one fails here.
                            ed25519_dalek::VerifyingKey::from_bytes(&point)
                                .map_err(|_| anyhow!("invalid Ed25519 public key"))?
                                .to_public_key_der()?
                                .as_bytes()
                                .to_vec()
                        }
                        other => return Err(anyhow!("cannot import a raw {other} key")),
                    };
                    (der, false)
                }
            } else {
                let key = crypto_bytes(args, "key")?;
                let stated = args.get("type").and_then(serde_json::Value::as_str);
                let passphrase = args
                    .get("passphrase")
                    .filter(|value| !value.is_null())
                    .map(|_| crypto_bytes(args, "passphrase"))
                    .transpose()?;
                if format == "pem" {
                    let text = std::str::from_utf8(&key)
                        .map_err(|_| anyhow!("PEM key is not valid UTF-8"))?;
                    if text.contains("ENCRYPTED PRIVATE KEY") {
                        let passphrase = passphrase
                            .ok_or_else(|| anyhow!("Passphrase required for encrypted key"))?;
                        let (_, document) = pkcs8::SecretDocument::from_pem(text)
                            .map_err(|_| anyhow!("invalid PEM key"))?;
                        let sealed =
                            pkcs8::EncryptedPrivateKeyInfoRef::try_from(document.as_bytes())
                                .map_err(|_| anyhow!("Failed to decrypt private key"))?;
                        let document = sealed
                            .decrypt(&passphrase)
                            .map_err(|_| anyhow!("Failed to decrypt private key"))?;
                        (document.as_bytes().to_vec(), true)
                    } else {
                        let (label, document) = rsa::pkcs8::Document::from_pem(text)
                            .map_err(|_| anyhow!("invalid PEM key"))?;
                        normalize_key(document.as_bytes(), pem_structure(label)?)?
                    }
                } else if let Ok(sealed) =
                    pkcs8::EncryptedPrivateKeyInfoRef::try_from(key.as_slice())
                {
                    // An encrypted PKCS#8 blob is its own structure, so it is
                    // recognized before the sniffer runs: the sniffer would
                    // read it as an unknown key and report a parse failure
                    // rather than a missing or wrong passphrase.
                    let passphrase = passphrase
                        .ok_or_else(|| anyhow!("Passphrase required for encrypted key"))?;
                    let document = sealed
                        .decrypt(&passphrase)
                        .map_err(|_| anyhow!("Failed to decrypt private key"))?;
                    (document.as_bytes().to_vec(), true)
                } else {
                    (
                        normalize_key_sniffing(&key, stated, want_private)?,
                        want_private,
                    )
                }
            };

            if is_private != want_private {
                return Err(anyhow!(
                    "expected a {} key, got a {} key",
                    if want_private { "private" } else { "public" },
                    if is_private { "private" } else { "public" }
                ));
            }
            let parsed = describe_key(&der, is_private)?;
            if webcrypto && format != "jwk" && parsed.kind == "rsa" {
                use rsa::traits::PublicKeyParts;
                let (n, e) = if is_private {
                    let key = rsa_private_key_from_pkcs8(&der)?;
                    (key.n().as_ref().clone(), key.e().clone())
                } else {
                    let key = rsa_public_key_from_spki(&der)?;
                    (key.n().as_ref().clone(), key.e().clone())
                };
                validate_rsa_jwk_params(&n, &e)?;
            }
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "der": parsed.der,
                "details": parsed.details,
            }))
        }
        // `createPublicKey(privateKeyObject)`: derive the public half from an
        // already-normalized PKCS#8 key, so the caller never re-parses.
        "asym-key-public-from-private" => {
            use rsa::pkcs8::EncodePublicKey;
            let der = crypto_bytes(args, "der")?;
            let parsed = describe_key(&der, true)?;
            let public = match parsed.kind {
                "rsa" => {
                    let key = rsa_private_key_from_pkcs8(&der)
                        .map_err(|_| anyhow!("invalid RSA private key"))?;
                    rsa::PublicKey::from(&key)
                        .to_public_key_der()?
                        .as_bytes()
                        .to_vec()
                }
                "ec" => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! public_from_private {
                        ($c:ident) => {{
                            use $c::pkcs8::DecodePrivateKey;
                            let key = $c::SecretKey::from_pkcs8_der(&der)
                                .map_err(|_| anyhow!("invalid {crv} private key"))?;
                            key.public_key().to_public_key_der()?.as_bytes().to_vec()
                        }};
                    }
                    ec_curve!(crv, public_from_private)
                }
                "ed25519" => {
                    use ed25519_dalek::pkcs8::DecodePrivateKey;
                    use ed25519_dalek::pkcs8::EncodePublicKey;
                    let key = ed25519_dalek::SigningKey::from_pkcs8_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 private key"))?;
                    key.verifying_key().to_public_key_der()?.as_bytes().to_vec()
                }
                "x25519" => {
                    let secret = x25519_dalek::StaticSecret::from(x25519_material(&der, true)?);
                    x25519_spki(x25519_dalek::PublicKey::from(&secret).as_bytes())
                }
                other => return Err(anyhow!("cannot derive a public key for {other}")),
            };
            let parsed = describe_key(&public, false)?;
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "der": parsed.der,
                "details": parsed.details,
            }))
        }
        // `generateKeyPairSync`. Answers in the same normalized encodings as
        // import — PKCS#8 and SPKI — so the two paths share everything
        // downstream.
        "asym-key-generate" => {
            use ed25519_dalek::pkcs8::EncodePublicKey as _;
            use p256::pkcs8::EncodePrivateKey as _;
            let kind = args
                .get("type")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow!("missing key type"))?;
            let mut rng = crate::OsRng;
            let (private, public) = match kind {
                "rsa" => {
                    let bits = args
                        .get("modulusLength")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| anyhow!("missing modulusLength"))?
                        as usize;
                    let mut key = generate_rsa_key(bits)?;
                    key.precompute()?;
                    let public = rsa::PublicKey::from(&key);
                    (
                        key.to_pkcs8_der()?.as_bytes().to_vec(),
                        public.to_public_key_der()?.as_bytes().to_vec(),
                    )
                }
                "ec" => {
                    use p256::elliptic_curve::Generate as _;
                    // The JS layer maps Node's curve aliases and rejects
                    // anything not in EC_CURVES before reaching here.
                    let crv = args
                        .get("namedCurve")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("P-256");
                    macro_rules! generate {
                        ($c:ident) => {{
                            let key = $c::SecretKey::generate_from_rng(&mut rng);
                            (
                                $c::pkcs8::EncodePrivateKey::to_pkcs8_der(&key)?
                                    .as_bytes()
                                    .to_vec(),
                                $c::pkcs8::EncodePublicKey::to_public_key_der(&key.public_key())?
                                    .as_bytes()
                                    .to_vec(),
                            )
                        }};
                    }
                    ec_curve!(crv, generate)
                }
                "ed25519" => {
                    use ed25519_dalek::pkcs8::EncodePrivateKey as _;
                    // No `generate` on this build of ed25519-dalek (its
                    // `rand_core` feature is off); the seed is 32 random
                    // bytes either way.
                    let mut seed = [0u8; 32];
                    rand::Rng::fill_bytes(&mut rng, &mut seed);
                    let key = ed25519_dalek::SigningKey::from_bytes(&seed);
                    (
                        key.to_pkcs8_der()?.as_bytes().to_vec(),
                        key.verifying_key().to_public_key_der()?.as_bytes().to_vec(),
                    )
                }
                "x25519" => {
                    let secret = x25519_dalek::StaticSecret::random_from_rng(&mut rng);
                    let public = x25519_dalek::PublicKey::from(&secret);
                    (
                        x25519_pkcs8(&secret.to_bytes()),
                        x25519_spki(public.as_bytes()),
                    )
                }
                other => return Err(anyhow!("cannot generate a {other} key pair")),
            };
            let described = describe_key(&private, true)?;
            Ok(serde_json::json!({
                "keyType": described.kind,
                "privateDer": private,
                "publicDer": public,
                "details": described.details,
            }))
        }
        // Re-encode a normalized key into one of Node's export structures.
        // Import converts every structure *to* PKCS#8/SPKI; this is the
        // inverse, and `generateKeyPairSync`'s encoding options need it.
        "asym-key-reencode" => {
            use rsa::pkcs1::EncodeRsaPrivateKey as _;
            use rsa::pkcs1::EncodeRsaPublicKey as _;
            let der = crypto_bytes(args, "der")?;
            let private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            let structure = args
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(if private { "pkcs8" } else { "spki" });
            let described = describe_key(&der, private)?;
            // A passphrase turns the export into encrypted PKCS#8, whatever
            // structure was asked for -- that is the only structure the
            // encryption wrapper defines.
            if let Some(passphrase) = args
                .get("passphrase")
                .filter(|value| !value.is_null())
                .map(|_| crypto_bytes(args, "passphrase"))
                .transpose()?
            {
                if !private {
                    return Err(anyhow!("only a private key can be encrypted"));
                }
                let info = pkcs8::PrivateKeyInfoRef::try_from(der.as_slice())
                    .map_err(|_| anyhow!("invalid PKCS#8 private key"))?;
                let cipher = args
                    .get("cipher")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| anyhow!("an encrypted export needs a cipher"))?;
                use rand::Rng as _;
                let mut salt = [0u8; PBES2_SALT_LEN];
                let mut iv = [0u8; 16];
                crate::OsRng.fill_bytes(&mut salt);
                crate::OsRng.fill_bytes(&mut iv);
                let params = pbes2_parameters(cipher, &salt, &iv)?;
                let document = info
                    .encrypt_with_params(params, &passphrase)
                    .map_err(|_| anyhow!("could not encrypt the private key"))?;
                let pem = args
                    .get("format")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|format| format == "pem");
                return Ok(if pem {
                    serde_json::json!({
                        "pem": pem_wrap("ENCRYPTED PRIVATE KEY", document.as_bytes()),
                    })
                } else {
                    serde_json::json!({ "der": document.as_bytes() })
                });
            }
            let (label, bytes) = match (structure, described.kind) {
                ("pkcs8", _) => ("PRIVATE KEY", der.clone()),
                ("spki", _) => ("PUBLIC KEY", der.clone()),
                ("pkcs1", "rsa") if private => {
                    let key = rsa_private_key_from_pkcs8(&der)?;
                    ("RSA PRIVATE KEY", key.to_pkcs1_der()?.as_bytes().to_vec())
                }
                ("pkcs1", "rsa") => {
                    let key = rsa_public_key_from_spki(&der)?;
                    ("RSA PUBLIC KEY", key.to_pkcs1_der()?.as_bytes().to_vec())
                }
                ("sec1", "ec") if private => {
                    use p256::elliptic_curve::sec1::ToSec1Point;
                    use p256::pkcs8::DecodePrivateKey;
                    let key = p256::SecretKey::from_pkcs8_der(&der)?;
                    let _ = key.public_key().to_sec1_point(false);
                    ("EC PRIVATE KEY", key.to_sec1_der()?.to_vec())
                }
                (structure, kind) => {
                    return Err(anyhow!("cannot export a {kind} key as {structure}"))
                }
            };
            let pem = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|format| format == "pem");
            if pem {
                Ok(serde_json::json!({ "pem": pem_wrap(label, &bytes) }))
            } else {
                Ok(serde_json::json!({ "der": bytes }))
            }
        }
        // The inverse of the `raw` import above: the 32-byte point inside an
        // Ed25519 or X25519 SPKI document. Web Crypto's `raw` export of a
        // Secure Curves public key is those bytes, not the document holding
        // them, and a peer that receives 44 bytes of SPKI where it expects a
        // point fails far from here.
        "asym-key-raw-public" => {
            let der = crypto_bytes(args, "der")?;
            let parsed = describe_key(&der, false)?;
            let point = match parsed.kind {
                "x25519" => x25519_material(&der, false)?.to_vec(),
                "ed25519" => {
                    use ed25519_dalek::pkcs8::DecodePublicKey;
                    ed25519_dalek::VerifyingKey::from_public_key_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 public key"))?
                        .to_bytes()
                        .to_vec()
                }
                // An EC public key exports as its uncompressed SEC1 point,
                // not its SPKI document (upstream #271).
                "ec" => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export_raw {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePublicKey;
                            let key = $c::PublicKey::from_public_key_der(&der)
                                .map_err(|_| anyhow!("invalid {crv} public key"))?;
                            key.to_sec1_point(false).as_bytes().to_vec()
                        }};
                    }
                    ec_curve!(crv, export_raw)
                }
                other => return Err(anyhow!("cannot export a {other} key as raw")),
            };
            Ok(serde_json::json!({ "bytes": point }))
        }
        // Export a normalized key back out. `jwk` is the shape `toCryptoKey`
        // and Node's `export({format:"jwk"})` both want.
        "asym-key-export" => {
            let der = crypto_bytes(args, "der")?;
            let private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            let parsed = describe_key(&der, private)?;
            let jwk = match (parsed.kind, private) {
                ("rsa", false) => {
                    use rsa::traits::PublicKeyParts;
                    let key = rsa_public_key_from_spki(&der)?;
                    serde_json::json!({
                        "kty": "RSA",
                        "n": rsa_jwk_encode(key.n().as_ref()),
                        "e": rsa_jwk_encode(key.e()),
                    })
                }
                ("rsa", true) => {
                    use rsa::traits::{PrivateKeyParts, PublicKeyParts};
                    let key = rsa_private_key_from_pkcs8(&der)?;
                    // The CRT parameters are part of the JWK, not an
                    // optimization detail: Node emits all of dp, dq and qi.
                    let missing = || anyhow!("RSA key has no CRT parameters");
                    serde_json::json!({
                        "kty": "RSA",
                        "n": rsa_jwk_encode(key.n().as_ref()),
                        "e": rsa_jwk_encode(key.e()),
                        "d": rsa_jwk_encode(key.d()),
                        "p": rsa_jwk_encode(key.primes()[0].as_ref()),
                        "q": rsa_jwk_encode(key.primes()[1].as_ref()),
                        "dp": rsa_jwk_encode(key.dp().ok_or_else(missing)?),
                        "dq": rsa_jwk_encode(key.dq().ok_or_else(missing)?),
                        "qi": rsa_jwk_encode(&key.crt_coefficient().ok_or_else(missing)?),
                    })
                }
                ("ec", false) => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePublicKey;
                            let key = $c::PublicKey::from_public_key_der(&der)?;
                            let point = key.to_sec1_point(false);
                            serde_json::json!({
                                "kty": "EC",
                                "crv": crv,
                                "x": base64url(point.x().ok_or_else(|| anyhow!("no x"))?),
                                "y": base64url(point.y().ok_or_else(|| anyhow!("no y"))?),
                            })
                        }};
                    }
                    ec_curve!(crv, export)
                }
                ("ec", true) => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePrivateKey;
                            let key = $c::SecretKey::from_pkcs8_der(&der)?;
                            let point = key.public_key().to_sec1_point(false);
                            serde_json::json!({
                                "kty": "EC",
                                "crv": crv,
                                "x": base64url(point.x().ok_or_else(|| anyhow!("no x"))?),
                                "y": base64url(point.y().ok_or_else(|| anyhow!("no y"))?),
                                "d": base64url(&key.to_bytes()),
                            })
                        }};
                    }
                    ec_curve!(crv, export)
                }
                ("x25519", _) => {
                    let raw = x25519_material(&der, private)?;
                    let mut jwk = serde_json::json!({ "kty": "OKP", "crv": "X25519" });
                    if private {
                        let secret = x25519_dalek::StaticSecret::from(raw);
                        jwk["x"] = serde_json::Value::String(base64url(
                            x25519_dalek::PublicKey::from(&secret).as_bytes(),
                        ));
                        jwk["d"] = serde_json::Value::String(base64url(&raw));
                    } else {
                        jwk["x"] = serde_json::Value::String(base64url(&raw));
                    }
                    jwk
                }
                ("ed25519", false) => {
                    use ed25519_dalek::pkcs8::DecodePublicKey;
                    let key = ed25519_dalek::VerifyingKey::from_public_key_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 public key"))?;
                    serde_json::json!({
                        "alg": "EdDSA",
                        "kty": "OKP",
                        "crv": "Ed25519",
                        "x": base64url(key.as_bytes()),
                    })
                }
                ("ed25519", true) => {
                    use ed25519_dalek::pkcs8::DecodePrivateKey;
                    let key = ed25519_dalek::SigningKey::from_pkcs8_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 private key"))?;
                    serde_json::json!({
                        "alg": "EdDSA",
                        "kty": "OKP",
                        "crv": "Ed25519",
                        "x": base64url(key.verifying_key().as_bytes()),
                        "d": base64url(&key.to_bytes()),
                    })
                }
                ("dsa", _) => return Err(anyhow!("Key type is invalid for JWK export")),
                (other, _) => return Err(anyhow!("cannot export {other} as JWK")),
            };
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "jwk": jwk,
                "details": parsed.details,
            }))
        }
        other => super::crypto_modern::operation(other, args),
    }
}

pub(super) fn op_crypto_operation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let operation = args.get(0).to_rust_string_lossy(scope);
    // An undecodable argument used to become `Value::Null`, and the operation
    // then ran against it. Every field lookup missed, so the caller was told
    // its key bytes were invalid when the real fault was the argument object
    // itself. Name the argument instead.
    let input: serde_json::Value =
        match serde_json::from_str(&args.get(1).to_rust_string_lossy(scope)) {
            Ok(input) => input,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("crypto: the argument object is not JSON: {error}"),
                )
            }
        };
    match crypto_operation(&operation, &input) {
        Ok(value) => {
            let json = value.to_string();
            rv.set(v8::String::new(scope, &json).unwrap().into());
        }
        Err(error) => {
            let message = v8::String::new(scope, &format!("crypto: {error}")).unwrap();
            let exception = v8::Exception::error(scope, message);
            scope.throw_exception(exception);
        }
    }
}

/// Fill an existing integer typed array in-place. JS performs the WebCrypto
/// type and 65,536-byte quota checks before entering this host op.
pub(super) fn op_webcrypto_random(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(args.get(0)) else {
        return;
    };
    let Some(buffer) = view.buffer(scope) else {
        return;
    };
    let store = buffer.get_backing_store();
    let offset = view.byte_offset();
    let len = view.byte_length();
    let bytes = unsafe {
        std::slice::from_raw_parts_mut(store[offset..offset + len].as_ptr() as *mut u8, len)
    };
    if getrandom::fill(bytes).is_err() {
        let message = v8::String::new(scope, "secure random generation failed").unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    }
}

// `crc::Crc::new` builds a 256-entry lookup table by value — 1 KiB for a
// `Crc<u32>`, 2 KiB for a `Crc<u64>`. Constructed inside `op_webcrypto_digest`,
// that table is rebuilt for every chunk an S3-uploading Worker checksums
// through `DigestStream`. `Crc::new` is a `const fn`, so a `static` initializer
// is a const context and the table is built at compile time instead. A
// `LazyLock` would also hoist the build out of the call, but it adds an atomic
// guard check to every use that a plain `static` does not need.
static CRC32: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
static CRC32C: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);
static CRC64NVME: crc::Crc<u64> = crc::Crc::<u64>::new(&crc::CRC_64_NVME);

/// WebCrypto digest: (algorithm, ArrayBufferView) -> Uint8Array.
pub(super) fn op_webcrypto_digest(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use sha2::Digest;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(bytes) = view_bytes(args.get(1)) else {
        return;
    };
    let digest = match algorithm.as_str() {
        "MD5" => md5::Md5::digest(&bytes).to_vec(),
        // Not digests, but DigestStream accepts them: the AWS SDKs and S3
        // checksum with these, so a Worker computing an upload checksum
        // needs them. Big-endian, as the checksum headers carry them.
        "CRC32" => CRC32.checksum(&bytes).to_be_bytes().to_vec(),
        "CRC32C" => CRC32C.checksum(&bytes).to_be_bytes().to_vec(),
        "CRC64NVME" => CRC64NVME.checksum(&bytes).to_be_bytes().to_vec(),
        "SHA-1" => sha1::Sha1::digest(&bytes).to_vec(),
        "SHA-224" => sha2::Sha224::digest(&bytes).to_vec(),
        "SHA-256" => sha2::Sha256::digest(&bytes).to_vec(),
        "SHA-384" => sha2::Sha384::digest(&bytes).to_vec(),
        "SHA-512" => sha2::Sha512::digest(&bytes).to_vec(),
        "SHA3-256" | "SHA3-384" | "SHA3-512" => {
            let Some(out) = super::crypto_modern::digest(&algorithm, &bytes) else {
                return;
            };
            out
        }
        _ => return,
    };
    webcrypto_return_bytes(scope, rv, &digest);
}

// Signing and verification must accept the same HMAC hashes. Separate match
// tables let MD5 and SHA-224 reach signing while verification returned no JS
// value, so keep the set in one dispatcher and supply only the operation.
macro_rules! dispatch_hmac_digest {
    ($name:expr, $operation:ident) => {
        match $name {
            "MD5" => $operation!(md5::Md5),
            "SHA-1" => $operation!(sha1::Sha1),
            "SHA-224" => $operation!(sha2::Sha224),
            "SHA-256" => $operation!(sha2::Sha256),
            "SHA-384" => $operation!(sha2::Sha384),
            "SHA-512" => $operation!(sha2::Sha512),
            _ => return,
        }
    };
}

pub(super) fn op_webcrypto_hmac_sign(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use hmac::Mac;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(key) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(data) = view_bytes(args.get(2)) else {
        return;
    };
    macro_rules! sign {
        ($digest:ty) => {{
            let Ok(mut mac) = <hmac::Hmac<$digest> as hmac::KeyInit>::new_from_slice(&key) else {
                return;
            };
            mac.update(&data);
            mac.finalize().into_bytes().to_vec()
        }};
    }
    let signature = dispatch_hmac_digest!(algorithm.as_str(), sign);
    webcrypto_return_bytes(scope, rv, &signature);
}

/// The digest bound `hmac::Hmac` carries: a digest whose core exposes the
/// eager, block-level API. Naming it once keeps the two KDF signatures below
/// readable, because `pbkdf2::pbkdf2_hmac` and `hkdf::Hkdf` both spell out the
/// same eight lines. Every digest `dispatch_digest!` routes — MD5, SHA-1 and
/// the four SHA-2 sizes — satisfies it, and a digest that did not would fail
/// to compile at the macro rather than fall back to something slower.
///
/// `hmac::SimpleHmac` needs only `Digest + BlockSizeUser` and would let this
/// bound go away, but it drives the digest through the generic `Digest`
/// wrapper instead of the core, which is why it is the slower of the two.
/// `op_webcrypto_hmac_sign` and `op_webcrypto_hmac_verify` in this file
/// already use `Hmac`.
///
/// A bare `trait EagerDigest: CoreProxy where Self::Core: ...` does not work:
/// a where-clause on a trait definition constrains implementors but is not
/// elaborated for callers, so `D: EagerDigest` alone would not discharge the
/// bound at the `pbkdf2_hmac` and `Hkdf` call sites. Carrying the two KDF
/// entry points as trait methods discharges it inside the impl instead, which
/// is the only reason this is a trait with methods rather than an alias.
/// Host-side ceiling for scrypt's `128·N·r·p` working memory: 256 MiB.
///
/// The JS layer only checks `128·N·r` against a caller-supplied `maxmem`
/// (which reaches `Number.MAX_SAFE_INTEGER`), so `scryptSync` with a huge
/// `N` and a huge `maxmem` made the crate `alloc_zeroed` gigabytes outside
/// the V8 heap and the backing-store budget. 256 MiB is eight times Node's
/// 32 MiB default `maxmem` — room for interactive-login strengths
/// (N=2^20, r=8, p=1 needs 128 MiB) — while keeping one op well under the
/// isolate's external budget. scrypt's work scales with its memory, so the
/// ceiling bounds CPU alongside allocation, whatever `maxmem` says.
const SCRYPT_MAX_MEMORY: u64 = 256 * 1024 * 1024;

/// Longest derived key the host KDFs will materialize: 1 MiB.
///
/// HKDF can never need more (RFC 5869 caps output at 255×hashLen, ~16 KiB
/// for SHA-512); scrypt and PBKDF2 have no structural ceiling and the JS
/// `keylen` validation admits up to 2^31-1, so a direct `$$` call would
/// `vec!` gigabytes before the budget sees the allocation. 1 MiB is
/// sixty-four times the largest HKDF output.
const MAX_KDF_KEYLEN: usize = 1024 * 1024;

trait EagerDigest {
    /// RFC 5869's expansion ceiling for this digest: 255×hashLen.
    fn hkdf_max() -> usize;

    fn pbkdf2_into(password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]);

    /// `None` only when `out` is longer than the 255×hashLen of RFC 5869.
    fn hkdf_into(ikm: &[u8], salt: &[u8], info: &[u8], out: &mut [u8]) -> Option<()>;
}

impl<D: hmac::EagerHash> EagerDigest for D {
    fn hkdf_max() -> usize {
        255 * <D as hmac::digest::OutputSizeUser>::output_size()
    }

    fn pbkdf2_into(password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
        pbkdf2::pbkdf2_hmac::<D>(password, salt, iterations, out);
    }

    fn hkdf_into(ikm: &[u8], salt: &[u8], info: &[u8], out: &mut [u8]) -> Option<()> {
        hkdf::Hkdf::<D>::new(Some(salt), ikm).expand(info, out).ok()
    }
}

/// PBKDF2 (RFC 2898) for node:crypto, over the `pbkdf2` crate.
///
/// This was a hand-rolled loop, justified in its own comment as avoiding an
/// extra dependency. That justification was false: `pbkdf2` already reaches
/// this build through `pkcs5`, which this file uses for encrypted PKCS#8, so
/// the crate was compiled either way and only the `Cargo.toml` line was
/// missing. The loop re-derived the HMAC key schedule from the password and
/// allocated a `Vec` on every one of the 100,000-plus iterations a real
/// caller asks for; the crate primes one HMAC and clones the primed state per
/// iteration, which is about twice as fast.
fn pbkdf2_kdf<D: EagerDigest>(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    keylen: usize,
) -> Option<Vec<u8>> {
    // The JS layer caps `keylen` at 2^31-1, and the op is also reachable
    // directly: allocate at most the host ceiling before touching memory.
    if keylen > MAX_KDF_KEYLEN {
        return None;
    }
    let mut out = vec![0u8; keylen];
    D::pbkdf2_into(password, salt, iterations, &mut out);
    Some(out)
}

/// HKDF (RFC 5869) for node:crypto, over the `hkdf` crate, which reaches this
/// build through `elliptic-curve` for the same reason.
///
/// `None` means the caller asked for more than the 255×hashLen RFC 5869
/// defines. The hand-rolled version counted output blocks in a `u8` starting
/// at 1 and trusted a comment saying the JS layer capped the length. The cap
/// is real — `getHkdf` in `node_crypto.js` throws a `RangeError` above
/// 255×hashLen — but it admits exactly 255×hashLen, and the old loop
/// incremented the counter once more after emitting block 255. So an ordinary
/// `hkdfSync(hash, ikm, salt, info, 255 * hashLen)` overflowed the counter: a
/// panic under `debug-assertions`, and a silent wrap without them. Returning
/// the length check from the KDF instead of asserting it in a doc comment
/// keeps the ops correct whatever JS does, which matters because the ops are
/// own properties of the user's `globalThis` and only non-enumerable.
fn hkdf_kdf<D: EagerDigest>(
    ikm: &[u8],
    salt: &[u8],
    info: &[u8],
    length: usize,
) -> Option<Vec<u8>> {
    // `expand` refuses a length above 255×hashLen, but only after the
    // caller below allocated it: check first, so a direct `$$` call with
    // a gigabyte length is refused before touching memory.
    if length > D::hkdf_max() {
        return None;
    }
    let mut out = vec![0u8; length];
    D::hkdf_into(ikm, salt, info, &mut out)?;
    Some(out)
}

/// Routes a digest name to a KDF instantiated over that digest. `None` is an
/// unknown name, which leaves the calling op's return value unset. This list
/// must stay equal to `getHashes()` in `node_crypto.js`: that function is
/// what the JS layer validates a caller's digest name against, so a name it
/// advertises but this macro omits becomes an `undefined` return.
macro_rules! dispatch_digest {
    ($name:expr, $fn:ident, ($($arg:expr),*)) => {
        match $name {
            "MD5" => Some($fn::<md5::Md5>($($arg),*)),
            "SHA-1" => Some($fn::<sha1::Sha1>($($arg),*)),
            "SHA-224" => Some($fn::<sha2::Sha224>($($arg),*)),
            "SHA-256" => Some($fn::<sha2::Sha256>($($arg),*)),
            "SHA-384" => Some($fn::<sha2::Sha384>($($arg),*)),
            "SHA-512" => Some($fn::<sha2::Sha512>($($arg),*)),
            _ => None,
        }
    };
}

/// `$$pbkdf2(algorithm, password, salt, iterations, keylen)` -> Uint8Array
pub(super) fn op_node_pbkdf2(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let algorithm = args.get(0).to_rust_string_lossy(scope);
    let Some(password) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(salt) = view_bytes(args.get(2)) else {
        return;
    };
    let iterations = args.get(3).uint32_value(scope).unwrap_or(0).max(1);
    let keylen = args.get(4).uint32_value(scope).unwrap_or(0) as usize;
    let out = dispatch_digest!(
        algorithm.as_str(),
        pbkdf2_kdf,
        (&password, &salt, iterations, keylen)
    );
    // The outer `Option` is an unknown digest, the inner one a key length
    // past the host ceiling. Both leave the return value unset, which is
    // what every other reject in these ops does.
    if let Some(Some(out)) = out {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

/// `$$hkdf(algorithm, ikm, salt, info, length)` -> Uint8Array
pub(super) fn op_node_hkdf(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let algorithm = args.get(0).to_rust_string_lossy(scope);
    let Some(ikm) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(salt) = view_bytes(args.get(2)) else {
        return;
    };
    let Some(info) = view_bytes(args.get(3)) else {
        return;
    };
    let length = args.get(4).uint32_value(scope).unwrap_or(0) as usize;
    // The outer `Option` is an unknown digest, the inner one is a length above
    // 255xhashLen. Both leave the return value unset, which is what every
    // other reject in these ops does.
    let out = dispatch_digest!(algorithm.as_str(), hkdf_kdf, (&ikm, &salt, &info, length));
    if let Some(Some(out)) = out {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

/// scrypt (RFC 7914) for node:crypto, over the `scrypt` crate.
///
/// Like `pbkdf2`, the crate already reaches this build through `pkcs5`,
/// which this file uses for encrypted PKCS#8, so only the `Cargo.toml`
/// line is new. `None` is an invalid parameter set: `N` is not a power of
/// two above one, `r` or `p` is zero, or the parameters overflow the
/// crate's internal sizes. The JS layer validates all of these first and
/// reports `ERR_CRYPTO_INVALID_SCRYPT_PARAMS`, so `None` here is the same
/// belt-and-braces as `hkdf_kdf`'s: the ops are reachable from the user's
/// `globalThis` whatever the JS layer does.
fn scrypt_kdf(
    password: &[u8],
    salt: &[u8],
    n: u32,
    r: u32,
    p: u32,
    keylen: usize,
) -> Option<Vec<u8>> {
    if n <= 1 || !n.is_power_of_two() || r == 0 || p == 0 {
        return None;
    }
    // The host ceiling, whatever `maxmem` the caller passed: 128·N·r·p
    // bytes with checked arithmetic, so an overflowing shape is refused
    // rather than wrapping past the check. Guard before the empty-key
    // shortcut below — the crate still runs the full ROMix for it.
    let memory = (n as u64)
        .checked_mul(r as u64)
        .and_then(|memory| memory.checked_mul(p as u64))
        .and_then(|memory| memory.checked_mul(128));
    if memory.is_none_or(|memory| memory > SCRYPT_MAX_MEMORY) {
        return None;
    }
    if keylen > MAX_KDF_KEYLEN {
        return None;
    }
    if keylen == 0 {
        // Node derives an empty key; the crate refuses an empty output.
        return Some(Vec::new());
    }
    let params = scrypt::Params::new(n.trailing_zeros() as u8, r, p).ok()?;
    let mut out = vec![0u8; keylen];
    scrypt::scrypt(password, salt, &params, &mut out).ok()?;
    Some(out)
}

/// `$$scrypt(password, salt, n, r, p, keylen)` -> Uint8Array
pub(super) fn op_node_scrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let Some(password) = view_bytes(args.get(0)) else {
        return;
    };
    let Some(salt) = view_bytes(args.get(1)) else {
        return;
    };
    let n = args.get(2).uint32_value(scope).unwrap_or(0);
    let r = args.get(3).uint32_value(scope).unwrap_or(0);
    let p = args.get(4).uint32_value(scope).unwrap_or(0);
    let keylen = args.get(5).uint32_value(scope).unwrap_or(0) as usize;
    if let Some(out) = scrypt_kdf(&password, &salt, n, r, p, keylen) {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

#[cfg(test)]
mod scrypt_tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// RFC 7914 section 12, vector 1. Node and Python's `hashlib` agree.
    #[test]
    fn empty_password_and_salt() {
        let out = scrypt_kdf(b"", b"", 16, 1, 1, 64).unwrap();
        assert_eq!(
            hex(&out),
            "77d6576238657b203b19ca42c18a0497f16b4844e3074ae8dfdffa3fede21442\
             fcd0069ded0948f8326a753a0fc81f17e8d3e0fb2e0d3628cf35e20c38d18906"
        );
    }

    /// RFC 7914 section 12, vector 2.
    #[test]
    fn password_and_nacl() {
        let out = scrypt_kdf(b"password", b"NaCl", 1024, 8, 16, 64).unwrap();
        assert_eq!(
            hex(&out),
            "fdbabe1c9d3472007856e7190d01e9fe7c6ad7cbc8237830e77376634b373162\
             2eaf30d92e22a3886ff109279d9830dac727afb94a83ee6d8360cbdfa2cc0640"
        );
    }

    /// Node's defaults (N=16384, r=8, p=1), the shape password hashing
    /// asks for. Ground truth from Node itself.
    #[test]
    fn node_defaults() {
        let out = scrypt_kdf(b"password", b"salt", 16384, 8, 1, 32).unwrap();
        assert_eq!(
            hex(&out),
            "745731af4484f323968969eda289aeee005b5903ac561e64a5aca121797bf773"
        );
    }

    /// The smallest valid `N`.
    #[test]
    fn smallest_cost() {
        let out = scrypt_kdf(b"p", b"s", 2, 1, 1, 32).unwrap();
        assert_eq!(
            hex(&out),
            "48b0d2a8a3272611984c50ebd630af52e187db3433930c3b74d0889935944cf3"
        );
    }

    /// Node derives an empty key for keylen 0.
    #[test]
    fn empty_key() {
        let out = scrypt_kdf(b"password", b"salt", 16384, 8, 1, 0).unwrap();
        assert!(out.is_empty());
    }

    /// Shapes the JS layer refuses with `ERR_CRYPTO_INVALID_SCRYPT_PARAMS`
    /// never reach the crate: the op refuses them too.
    #[test]
    fn invalid_parameters() {
        for (n, r, p) in [(0, 8, 1), (1, 8, 1), (100, 8, 1), (16, 0, 1), (16, 8, 0)] {
            assert!(
                scrypt_kdf(b"password", b"salt", n, r, p, 32).is_none(),
                "n={n} r={r} p={p} derived a key"
            );
        }
    }

    /// The finding's attack: a huge `N` with a huge `maxmem` passes the JS
    /// check (`128*N*r <= maxmem`) and used to `alloc_zeroed` gigabytes.
    /// 2^24 with r=8 needs 16 GiB; the host refuses past 256 MiB.
    #[test]
    fn host_ceiling_refuses_huge_memory() {
        assert!(scrypt_kdf(b"password", b"salt", 1 << 24, 8, 1, 32).is_none());
        // 128 * 2^18 * 8 = 256 MiB exactly: admitted (and runs).
        assert!(scrypt_kdf(b"password", b"salt", 1 << 18, 8, 1, 32).is_some());
        // One more doubling: 512 MiB, refused without allocating.
        assert!(scrypt_kdf(b"password", b"salt", 1 << 19, 8, 1, 32).is_none());
        // Parallelization multiplies memory too: 2^18 with p=8 is 2 GiB.
        assert!(scrypt_kdf(b"password", b"salt", 1 << 18, 8, 8, 32).is_none());
        // An overflowing shape wraps nothing: refused, not admitted.
        assert!(scrypt_kdf(b"password", b"salt", u32::MAX, u32::MAX, u32::MAX, 32).is_none());
    }

    /// A gigabyte `keylen` allocates nothing: refused before the `vec!`.
    #[test]
    fn host_ceiling_refuses_huge_keylen() {
        assert!(scrypt_kdf(b"password", b"salt", 16, 1, 1, 1 << 30).is_none());
        assert!(scrypt_kdf(b"password", b"salt", 16, 1, 1, MAX_KDF_KEYLEN).is_some());
    }
}

#[cfg(test)]
mod kdf_ceiling_tests {
    use super::*;

    /// `keylen` past the host ceiling allocates nothing, however the op is
    /// reached: the JS layer admits up to 2^31-1 and the ops are reachable
    /// directly from `globalThis`.
    #[test]
    fn pbkdf2_refuses_huge_keylen() {
        assert!(pbkdf2_kdf::<sha2::Sha256>(b"password", b"salt", 1, 1 << 30).is_none());
        assert!(pbkdf2_kdf::<sha2::Sha256>(b"password", b"salt", 1, MAX_KDF_KEYLEN).is_some());
    }

    /// HKDF output is structurally capped at 255xhashLen; a direct `$$`
    /// call with a gigabyte length used to allocate before `expand` said
    /// no. Now the length is checked first.
    #[test]
    fn hkdf_refuses_huge_length_before_allocating() {
        assert!(hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", 1 << 30).is_none());
        assert!(
            hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", 8160).is_some(),
            "255x32 must still derive"
        );
        assert!(
            hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", 8161).is_none(),
            "255x32 + 1 must not"
        );
    }
}

#[cfg(test)]
mod aes_kw_tests {
    use super::*;

    const KEK: [u8; 16] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f,
    ];

    /// RFC 3394 section 4.1, both directions: the guards must keep the
    /// valid vectors working.
    #[test]
    fn section_4_1_round_trip() {
        let key_data = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        let wrapped = aes_kw_wrap(&KEK, &key_data).expect("wrap 4.1");
        assert_eq!(
            wrapped,
            [
                0x1f, 0xa6, 0x8b, 0x0a, 0x81, 0x12, 0xb4, 0x47, 0xae, 0xf3, 0x4b, 0xd8, 0xfb, 0x5a,
                0x7b, 0x82, 0x9d, 0x3e, 0x86, 0x23, 0x71, 0xd2, 0xcf, 0xe5,
            ]
        );
        assert_eq!(aes_kw_unwrap(&KEK, &wrapped).expect("unwrap 4.1"), key_data);
    }

    /// RFC 3394 needs two plaintext semiblocks: one (8 bytes) is not
    /// wrappable, and its 16-byte wrap output is not unwrappable.
    #[test]
    fn single_semiblock_is_rejected() {
        let wrap_err = aes_kw_wrap(&KEK, &[0x42; 8]).unwrap_err();
        assert!(
            wrap_err.to_string().contains("at least 16"),
            "wrap 8 bytes: {wrap_err}"
        );
        let unwrap_err = aes_kw_unwrap(&KEK, &[0x42; 16]).unwrap_err();
        assert!(
            unwrap_err.to_string().contains("at least 24"),
            "unwrap 16 bytes: {unwrap_err}"
        );
    }

    /// Lengths outside the RFC shape stay rejected even past the minimum.
    #[test]
    fn non_multiples_stay_rejected() {
        assert!(aes_kw_wrap(&KEK, &[0x42; 20]).is_err());
        assert!(aes_kw_unwrap(&KEK, &[0x42; 28]).is_err());
    }
}

/// Constant-time equality for equal-length byte views. The JS surfaces own
/// their distinct argument and length errors; one native primitive owns the
/// security property both APIs promise.
pub(super) fn op_timing_safe_equal(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use subtle::ConstantTimeEq;
    let (Some(left), Some(right)) = (view_bytes(args.get(0)), view_bytes(args.get(1))) else {
        return;
    };
    rv.set(v8::Boolean::new(scope, bool::from(left.ct_eq(&right))).into());
}

pub(super) fn op_webcrypto_hmac_verify(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use hmac::Mac;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(key) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(signature) = view_bytes(args.get(2)) else {
        return;
    };
    let Some(data) = view_bytes(args.get(3)) else {
        return;
    };
    macro_rules! verify {
        ($digest:ty) => {{
            let Ok(mut mac) = <hmac::Hmac<$digest> as hmac::KeyInit>::new_from_slice(&key) else {
                return;
            };
            mac.update(&data);
            mac.verify_slice(&signature).is_ok()
        }};
    }
    let valid = dispatch_hmac_digest!(algorithm.as_str(), verify);
    rv.set(v8::Boolean::new(scope, valid).into());
}

/// AES-GCM for the Web Crypto ops.
///
/// Web Crypto permits any non-empty IV length; 96 bits is the recommendation,
/// not the rule. A 96-bit IV goes through the audited `aes-gcm` AEAD: the
/// crate's types fix the tag length, so the full 16-byte tag is truncated to
/// the caller's prefix. For a 4- or 8-byte tag the crate cannot verify a
/// truncated tag directly, so the plaintext is recovered with the counter and
/// re-encrypted through the crate, whose GHASH then authenticates it.
///
/// Any other IV length cannot be expressed in the crate's type, so it is
/// implemented here over the same `aes` and `ghash` crates, following NIST
/// SP 800-38D section 7.2 for J0 and the counter. Workerd accepts every length
/// (the sweep measured 1 through 65536-byte IVs and 4- and 8-byte tags).
///
/// An empty IV and an unsupported tag length are rejected in the JS layer, by
/// name, before reaching here; the guards below keep the op safe to call
/// directly.
fn webcrypto_aes_gcm(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>> {
    if iv.is_empty() || !matches!(tag_size, 4 | 8 | 12 | 13 | 14 | 15 | 16) {
        return None;
    }
    match key.len() {
        16 => webcrypto_aes_gcm_with::<aes::Aes128>(
            key,
            iv,
            additional_data,
            data,
            tag_size,
            encrypting,
        ),
        32 => webcrypto_aes_gcm_with::<aes::Aes256>(
            key,
            iv,
            additional_data,
            data,
            tag_size,
            encrypting,
        ),
        _ => None,
    }
}

/// One key size of [`webcrypto_aes_gcm`]: the block cipher is the only part
/// the AES key length changes.
fn webcrypto_aes_gcm_with<C>(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::KeyInit
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    if iv.len() == 12 {
        return webcrypto_aes_gcm_96::<C>(key, iv, additional_data, data, tag_size, encrypting);
    }

    use aes::cipher::KeyInit;
    use ghash::universal_hash::UniversalHash;
    use subtle::ConstantTimeEq;

    let cipher = <C as KeyInit>::new_from_slice(key).ok()?;

    // H = E_K(0^128) keys GHASH; J0 is the initial counter block.
    let mut h = ghash::Key::default();
    cipher.encrypt_block(&mut h);
    let ghash = ghash::GHash::new(&h);
    let mut j0 = ghash::Block::default();
    {
        let mut hash = ghash.clone();
        hash.update_padded(iv);
        let mut length = ghash::Block::default();
        length[8..].copy_from_slice(&((iv.len() as u64) * 8).to_be_bytes());
        hash.update(&[length]);
        j0.copy_from_slice(&hash.finalize());
    }

    // The tag mask is the keystream block at J0 itself.
    let mut mask = j0;
    cipher.encrypt_block(&mut mask);

    let tag_for = |body: &[u8]| -> ghash::Tag {
        let mut hash = ghash.clone();
        hash.update_padded(additional_data);
        hash.update_padded(body);
        let mut lengths = ghash::Block::default();
        lengths[..8].copy_from_slice(&((additional_data.len() as u64) * 8).to_be_bytes());
        lengths[8..].copy_from_slice(&((body.len() as u64) * 8).to_be_bytes());
        hash.update(&[lengths]);
        let mut tag = hash.finalize();
        for (byte, mask) in tag.iter_mut().zip(mask.iter()) {
            *byte ^= *mask;
        }
        tag
    };

    if encrypting {
        let mut out = data.to_vec();
        ctr32_apply(&cipher, &j0, &mut out)?;
        let tag = tag_for(&out);
        out.extend_from_slice(&tag[..tag_size]);
        Some(out)
    } else {
        let split = data.len().checked_sub(tag_size)?;
        let (body, provided) = data.split_at(split);
        let expected = tag_for(body);
        // The tag comparison is constant time: no early exit on a mismatch.
        if expected[..tag_size].ct_eq(provided).unwrap_u8() == 0 {
            return None;
        }
        let mut out = body.to_vec();
        ctr32_apply(&cipher, &j0, &mut out)?;
        Some(out)
    }
}

/// The 96-bit-IV arm, through the audited AEAD. The crate's tag types start at
/// 12 bytes; a shorter tag keeps the crate for the GHASH and compares the
/// truncated prefix in constant time.
fn webcrypto_aes_gcm_96<C>(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::KeyInit
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    use aes_gcm::aead::consts::{U12, U13, U14, U15, U16};
    use aes_gcm::aead::{AeadInOut, KeyInit};
    use subtle::ConstantTimeEq;

    let nonce = aes_gcm::Nonce::<U12>::try_from(iv).ok()?;
    if encrypting {
        let cipher = aes_gcm::AesGcm::<C, U12, U16>::new_from_slice(key).ok()?;
        let mut out = data.to_vec();
        let tag = cipher
            .encrypt_inout_detached(&nonce, additional_data, out.as_mut_slice().into())
            .ok()?;
        out.extend_from_slice(&tag[..tag_size]);
        return Some(out);
    }

    let split = data.len().checked_sub(tag_size)?;
    let (body, provided) = data.split_at(split);
    if tag_size >= 12 {
        macro_rules! open {
            ($tag_size:ty) => {{
                let cipher = aes_gcm::AesGcm::<C, U12, $tag_size>::new_from_slice(key).ok()?;
                let tag = aes_gcm::Tag::<$tag_size>::try_from(provided).ok()?;
                let mut out = body.to_vec();
                cipher
                    .decrypt_inout_detached(
                        &nonce,
                        additional_data,
                        out.as_mut_slice().into(),
                        &tag,
                    )
                    .ok()?;
                Some(out)
            }};
        }
        return match tag_size {
            12 => open!(U12),
            13 => open!(U13),
            14 => open!(U14),
            15 => open!(U15),
            _ => open!(U16),
        };
    }

    // A 4- or 8-byte tag: recover the plaintext with the counter, then let the
    // crate authenticate the ciphertext by re-encrypting it, and compare the
    // tag's truncated prefix in constant time.
    let cipher = <C as KeyInit>::new_from_slice(key).ok()?;
    let mut j0 = ghash::Block::default();
    j0[..12].copy_from_slice(iv);
    j0[15] = 1;
    let mut plaintext = body.to_vec();
    ctr32_apply(&cipher, &j0, &mut plaintext)?;
    let gcm = aes_gcm::AesGcm::<C, U12, U16>::new_from_slice(key).ok()?;
    let mut check = plaintext.clone();
    let tag = gcm
        .encrypt_inout_detached(&nonce, additional_data, check.as_mut_slice().into())
        .ok()?;
    if tag[..tag_size].ct_eq(provided).unwrap_u8() == 0 {
        return None;
    }
    Some(plaintext)
}

/// XORs `buffer` with the GCM counter-mode keystream, which starts one block
/// past J0. The counter is the low 32 bits, big-endian; a wrap is refused
/// rather than silently reusing a keystream (SP 800-38D caps a message far
/// below that anyway).
fn ctr32_apply<C>(cipher: &C, j0: &ghash::Block, buffer: &mut [u8]) -> Option<()>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    let mut counter = *j0;
    let mut block = ghash::Block::default();
    for chunk in buffer.chunks_mut(16) {
        let low = u32::from_be_bytes([counter[12], counter[13], counter[14], counter[15]]);
        counter[12..].copy_from_slice(&low.checked_add(1)?.to_be_bytes());
        block.copy_from_slice(&counter);
        cipher.encrypt_block(&mut block);
        for (byte, mask) in chunk.iter_mut().zip(block.iter()) {
            *byte ^= *mask;
        }
    }
    Some(())
}

/// The AES modes the ops accept. The set is closed here, so a mode name is
/// checked once on the way in and every later `match` is exhaustive. The
/// earlier shape compared the name against a string literal at each branch,
/// which let the three places that knew the set drift apart.
#[derive(Clone, Copy)]
enum AesMode {
    Gcm,
    /// GCM reports a failure by returning nothing and the block modes report
    /// a cause, so the two answer to different callers and cannot share one
    /// branch.
    Block(AesBlockMode),
}

#[derive(Clone, Copy)]
enum AesBlockMode {
    Cbc,
    Ctr,
}

impl AesMode {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "AES-GCM" => Self::Gcm,
            "AES-CBC" => Self::Block(AesBlockMode::Cbc),
            "AES-CTR" => Self::Block(AesBlockMode::Ctr),
            _ => return None,
        })
    }
}

/// AES-CBC with PKCS#7 padding, and AES-CTR. Both take 128- or 256-bit keys,
/// and CTR is its own inverse, so `encrypting` only matters for CBC.
///
/// The counter block belongs to the caller, and incrementing it in place is
/// an easy and invisible mistake. This function cannot make it: `iv` is a
/// copy the op already took out of V8, so the caller's block is not reachable
/// from here.
///
/// `mode` cannot name AES-GCM, because `AesBlockMode` does not hold it. The
/// GCM path therefore cannot arrive here by mistake, and this function needs
/// no arm to refuse it.
fn webcrypto_aes_block_mode(
    mode: AesBlockMode,
    key: &[u8],
    iv: &[u8],
    data: &[u8],
    encrypting: bool,
) -> Result<Vec<u8>> {
    if let AesBlockMode::Ctr = mode {
        use ctr::cipher::{KeyIvInit, StreamCipher};
        if iv.len() != 16 {
            return Err(anyhow!("AES-CTR requires a 16-byte counter block"));
        }
        let mut out = data.to_vec();
        macro_rules! run {
            ($aes:ty) => {{
                let mut cipher = ctr::Ctr128BE::<$aes>::new_from_slices(key, iv)
                    .map_err(|_| anyhow!("invalid AES-CTR key or counter"))?;
                cipher.apply_keystream(&mut out);
            }};
        }
        match key.len() {
            16 => run!(aes::Aes128),
            32 => run!(aes::Aes256),
            other => {
                return Err(anyhow!(
                    "AES-CTR requires a 128- or 256-bit key, got {other} bytes"
                ))
            }
        }
        return Ok(out);
    }
    use cbc::cipher::block_padding::Pkcs7;
    use cbc::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit};
    if iv.len() != 16 {
        return Err(anyhow!("AES-CBC requires a 16-byte IV"));
    }
    macro_rules! run {
        ($aes:ty) => {{
            if encrypting {
                cbc::Encryptor::<$aes>::new_from_slices(key, iv)
                    .map_err(|_| anyhow!("invalid AES-CBC key or IV"))?
                    .encrypt_padded_vec::<Pkcs7>(data)
            } else {
                cbc::Decryptor::<$aes>::new_from_slices(key, iv)
                    .map_err(|_| anyhow!("invalid AES-CBC key or IV"))?
                    .decrypt_padded_vec::<Pkcs7>(data)
                    .map_err(|_| anyhow!("AES-CBC decryption failed"))?
            }
        }};
    }
    match key.len() {
        16 => Ok(run!(aes::Aes128)),
        32 => Ok(run!(aes::Aes256)),
        other => Err(anyhow!(
            "AES-CBC requires a 128- or 256-bit key, got {other} bytes"
        )),
    }
}

/// One AES block under `key`, in the direction named. The `aes` crate's
/// block API is the RFC 3394 primitive directly; ECB never appears because
/// no multi-block mode is built here.
fn aes_kw_block(key: &[u8], block: &mut [u8; 16], encrypt: bool) -> Result<()> {
    use aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, KeyInit};
    macro_rules! run {
        ($aes:ty) => {{
            let cipher = <$aes>::new_from_slice(key)
                .map_err(|_| anyhow!("AES-KW requires a 128-, 192- or 256-bit key"))?;
            let mut input = aes::Block::from(*block);
            if encrypt {
                cipher.encrypt_block(&mut input);
            } else {
                cipher.decrypt_block(&mut input);
            }
            block.copy_from_slice(&input);
        }};
    }
    match key.len() {
        16 => run!(aes::Aes128),
        24 => run!(aes::Aes192),
        32 => run!(aes::Aes256),
        other => {
            return Err(anyhow!(
                "AES-KW requires a 128-, 192- or 256-bit key, got {} bits",
                other * 8
            ));
        }
    }
    Ok(())
}

/// RFC 3394 section 2.2.1 key wrap. `data` is two or more 64-bit semiblocks
/// (any wrapped key is at least 16 bytes); the output prepends the
/// integrity-checked IV the unwrap step verifies.
fn aes_kw_wrap(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    if data.len() < 16 || !data.len().is_multiple_of(8) {
        return Err(anyhow!(
            "AES-KW data must be a multiple of 8 bytes of at least 16"
        ));
    }
    let mut blocks: Vec<[u8; 8]> = data.as_chunks::<8>().0.to_vec();
    // The default IV of RFC 3394 section 2.2.3.1.
    let mut a: [u8; 8] = [0xA6; 8];
    let n = blocks.len() as u64;
    for j in 0..6u64 {
        for (i, pi) in blocks.iter_mut().enumerate() {
            let mut block = [0u8; 16];
            block[..8].copy_from_slice(&a);
            block[8..].copy_from_slice(pi);
            aes_kw_block(key, &mut block, true)?;
            let t = n * j + i as u64 + 1;
            for (k, byte) in t.to_be_bytes().iter().enumerate() {
                block[k] ^= byte;
            }
            a.copy_from_slice(&block[..8]);
            pi.copy_from_slice(&block[8..]);
        }
    }
    let mut out = Vec::with_capacity(8 + data.len());
    out.extend_from_slice(&a);
    for pi in &blocks {
        out.extend_from_slice(pi);
    }
    Ok(out)
}

/// RFC 3394 section 2.2.2 key unwrap. An IV mismatch fails: the wrapped
/// key was not wrapped with this KEK, or was corrupted. The input is the
/// wrap output, so the two-semiblock minimum arrives here as three.
fn aes_kw_unwrap(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    if data.len() < 24 || !data.len().is_multiple_of(8) {
        return Err(anyhow!(
            "AES-KW data must be a multiple of 8 bytes of at least 24"
        ));
    }
    let (iv, rest) = data.split_at(8);
    let mut a: [u8; 8] = iv
        .try_into()
        .map_err(|_| anyhow!("AES-KW data is truncated"))?;
    let mut blocks: Vec<[u8; 8]> = rest.as_chunks::<8>().0.to_vec();
    let n = blocks.len() as u64;
    for j in (0..6u64).rev() {
        for (i, pi) in blocks.iter_mut().enumerate().rev() {
            let t = n * j + i as u64 + 1;
            let mut a_xor = a;
            for (k, byte) in t.to_be_bytes().iter().enumerate() {
                a_xor[k] ^= byte;
            }
            let mut block = [0u8; 16];
            block[..8].copy_from_slice(&a_xor);
            block[8..].copy_from_slice(pi);
            aes_kw_block(key, &mut block, false)?;
            a.copy_from_slice(&block[..8]);
            pi.copy_from_slice(&block[8..]);
        }
    }
    if a != [0xA6; 8] {
        return Err(anyhow!("AES-KW unwrap integrity check failed"));
    }
    let mut out = Vec::with_capacity(rest.len());
    for pi in &blocks {
        out.extend_from_slice(pi);
    }
    Ok(out)
}

/// `$$aesEncrypt(mode, key, iv, data, additionalData, tagBytes)` and its
/// decrypt counterpart return a Uint8Array. The last two arguments apply only
/// to AES-GCM, so one typed-array op pair still serves all three AES modes.
fn op_webcrypto_aes(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
    encrypting: bool,
) {
    let mode = args.get(0).to_rust_string_lossy(scope);
    let (Some(key), Some(iv), Some(data), Some(additional_data)) = (
        view_bytes(args.get(1)),
        view_bytes(args.get(2)),
        view_bytes(args.get(3)),
        view_bytes(args.get(4)),
    ) else {
        return;
    };
    let tag_size = args.get(5).uint32_value(scope).unwrap_or(16) as usize;
    let throw = |scope: &mut v8::PinScope, error: anyhow::Error| {
        let message = v8::String::new(scope, &format!("crypto: {error}")).unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    };
    let Some(parsed) = AesMode::parse(&mode) else {
        throw(scope, anyhow!("unsupported AES mode: {mode}"));
        return;
    };
    match parsed {
        // AES-GCM keeps reporting a failure by returning nothing, because
        // `crypto.js` turns that into the `OperationError` the Web Crypto
        // specification names. A host `Error` thrown from here would replace a
        // specified DOMException with an unspecified one. The block modes have
        // no such JS-side error, so they report the cause instead of returning
        // `undefined` for the JS layer to misread.
        AesMode::Gcm => {
            if let Some(out) =
                webcrypto_aes_gcm(&key, &iv, &additional_data, &data, tag_size, encrypting)
            {
                webcrypto_return_bytes(scope, rv, &out);
            }
        }
        AesMode::Block(block) => {
            match webcrypto_aes_block_mode(block, &key, &iv, &data, encrypting) {
                Ok(out) => webcrypto_return_bytes(scope, rv, &out),
                Err(error) => throw(scope, error),
            }
        }
    }
}

pub(super) fn op_webcrypto_aes_encrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_aes(scope, args, rv, true);
}

pub(super) fn op_webcrypto_aes_decrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_aes(scope, args, rv, false);
}

#[cfg(test)]
mod aes_gcm_tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// Workerd 1.20261121.1 (BoringSSL) ground truth for a 16-byte key of
    /// ones, additional data `aad`, plaintext `payload`, across the IV and tag
    /// lengths the crate's fixed-type API could not express. The sweep measured
    /// 4-, 1-, 3-, 12-, 33- and 24-byte IVs.
    #[test]
    fn nonstandard_iv_and_tag_lengths_match_workerd() {
        let key = [1u8; 16];
        let aad = b"aad";
        let plaintext = b"payload";
        let cases: [(&[u8], usize, &str); 8] = [
            // 96-bit IVs go through the audited AEAD, including the truncated
            // 4- and 8-byte tags it does not type directly.
            (&[2; 12], 4, "2385690fa94f22d18d4735"),
            (&[2; 12], 8, "2385690fa94f22d18d4735ddda1cf3"),
            (
                &[1, 2, 3, 4],
                16,
                "3880f3824d8d193356080e79449511685fe5d7dd3cf293",
            ),
            (&[9], 4, "8b3b2c56b27569d70c09e4"),
            (&[1, 2, 3], 8, "5c022e80f7b7d045ba6252917b0604"),
            (&[7; 12], 12, "3f8771ddf09b6f721a7f957cfc3f5183a8b2a0"),
            (&[5; 24], 13, "cb3c612acb0e7aecdcc39fe3a6e02911566917b0"),
            (
                &[3; 33],
                16,
                "5a3a8db2261328fba19a583932c707c161f646233b7411",
            ),
        ];
        for (iv, tag_size, expected) in cases {
            let sealed =
                webcrypto_aes_gcm(&key, iv, aad, plaintext, tag_size, true).expect("encrypt");
            assert_eq!(hex(&sealed), expected, "iv {} tag {tag_size}", iv.len());
            let opened =
                webcrypto_aes_gcm(&key, iv, aad, &sealed, tag_size, false).expect("decrypt");
            assert_eq!(opened, plaintext);
            let mut corrupt = sealed.clone();
            corrupt[0] ^= 1;
            assert!(
                webcrypto_aes_gcm(&key, iv, aad, &corrupt, tag_size, false).is_none(),
                "a flipped ciphertext bit passed authentication"
            );
        }
    }

    /// NIST SP 800-38D test case 1: the all-zero key and 96-bit IV with empty
    /// input and 128-bit tag. This is the path the previous implementation
    /// already used, kept as the regression anchor for the port.
    #[test]
    fn nist_empty_vector() {
        let sealed = webcrypto_aes_gcm(&[0; 16], &[0; 12], b"", b"", 16, true).expect("encrypt");
        assert_eq!(hex(&sealed), "58e2fccefa7e3061367f1d57a4e7455a");
    }

    /// Shapes the JS layer refuses never reach the op, and the op refuses them
    /// too: an empty IV, a key of the wrong size, an out-of-range tag, and a
    /// ciphertext shorter than its own tag.
    #[test]
    fn invalid_inputs_are_refused() {
        assert!(webcrypto_aes_gcm(&[0; 16], b"", b"", b"x", 16, true).is_none());
        assert!(webcrypto_aes_gcm(&[0; 15], b"iv", b"", b"x", 16, true).is_none());
        assert!(webcrypto_aes_gcm(&[0; 16], b"iv", b"", b"x", 5, true).is_none());
        assert!(webcrypto_aes_gcm(&[0; 16], b"iv", b"", b"x", 16, false).is_none());
    }
}
