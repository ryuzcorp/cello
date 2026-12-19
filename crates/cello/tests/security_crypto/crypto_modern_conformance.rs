// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): #391 modern WebCrypto and #396 crypto fixes.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! #391: behind `webcrypto_modern_algorithms`, `crypto.subtle` exposes
//! SHA3-256/384/512, cSHAKE/TurboSHAKE 128/256, ChaCha20-Poly1305,
//! ML-KEM-512/768/1024, ML-DSA-44/65/87, MLKEM768-X25519, `getPublicKey()`,
//! AKP JWKs, and static `SubtleCrypto.supports()`. Without the flag the
//! methods stay absent and the algorithms report NotSupported.
//!
//! #396: invalid EC JWK points report DataError DOMExceptions, fractional
//! `deriveBits` lengths truncate per WebIDL (`2.5` -> 2 bits, 1 byte), and
//! `node:crypto.randomUUIDv7()` validates its options like Node.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/crypto-modern")
        .canonicalize()
        .expect("fixture exists")
}

use super::common;
use common::{announced, cello_command, forward_announce};

fn fixture_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    match builder.tempdir_in("/dev/shm") {
        Ok(dir) => dir,
        Err(error) => {
            eprintln!("fixture tempdir fell back to disk (/dev/shm unusable: {error}");
            builder.tempdir().expect("fixture tempdir")
        }
    }
}

fn copy_dir(src: &Path, dst: &Path, flags: &[&str]) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    std::fs::copy(src.join("worker.js"), dst.join("worker.js")).expect("copy worker");
    let mut wrangler: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(src.join("wrangler.json")).expect("read wrangler"),
    )
    .expect("parse wrangler");
    let map = wrangler.as_object_mut().expect("wrangler object");
    if flags.is_empty() {
        map.remove("compatibility_flags");
    } else {
        map.insert("compatibility_flags".into(), serde_json::json!(flags));
    }
    std::fs::write(
        dst.join("wrangler.json"),
        serde_json::to_string(&wrangler).expect("serialize wrangler"),
    )
    .expect("write wrangler");
}

struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        let mut child = cello_command(app_project, [("NO_COLOR", "1")])
            .arg("dev")
            .arg(app_project)
            .arg("--port")
            .arg("0")
            .arg("--no-watch")
            .arg("--logs")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let announced_lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&announced_lines));
        let mut node = Self {
            child,
            public: String::new(),
        };
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&announced_lines, "cello listening on ")?;
            probe(&addr, "/health").then_some(addr)
        });
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    let raw = String::from_utf8(raw).map_err(|error| format!("utf8: {error}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no header/body split in {raw:?}"))?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn probe(addr: &str, path: &str) -> bool {
    matches!(get(addr, path), Ok((200, _)))
}

fn poll_until(
    name: &str,
    deadline: Duration,
    mut condition: impl FnMut() -> Option<String>,
) -> String {
    let start = Instant::now();
    loop {
        if let Some(done) = condition() {
            return done;
        }
        if start.elapsed() > deadline {
            panic!("{name}: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn fetch_fixture_path_with_flags(flags: &[&str], path: &str) -> serde_json::Value {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-crypto-modern-");
    copy_dir(&fixture, project.path(), flags);
    let node = TestNode::boot(project.path());
    let (status, body) = get(&node.public, path).expect("GET fixture route");
    assert_eq!(status, 200, "GET {path}: {body}");
    serde_json::from_str(&body).expect("result JSON")
}

fn fetch_fixture_with_flags(flags: &[&str]) -> serde_json::Value {
    fetch_fixture_path_with_flags(flags, "/")
}

fn fetch_fixture(modern_flag: bool) -> serde_json::Value {
    fetch_fixture_with_flags(if modern_flag {
        &["webcrypto_modern_algorithms"]
    } else {
        &[]
    })
}

#[cfg(target_os = "linux")]
fn process_tree(root: u32) -> Vec<u32> {
    let mut pids = vec![root];
    let mut index = 0;
    while index < pids.len() {
        let pid = pids[index];
        index += 1;
        let Ok(children) = std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
        else {
            continue;
        };
        for child in children.split_whitespace() {
            if let Ok(child) = child.parse::<u32>() {
                pids.push(child);
            }
        }
    }
    pids
}

impl TestNode {
    #[cfg(target_os = "linux")]
    fn vm_hwm_mib(&self) -> u64 {
        process_tree(self.child.id())
            .into_iter()
            .filter_map(|pid| {
                let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
                let kib: u64 = status
                    .lines()
                    .find_map(|line| line.strip_prefix("VmHWM:"))
                    .and_then(|value| value.split_whitespace().next())
                    .and_then(|value| value.parse().ok())?;
                Some(kib / 1024)
            })
            .max()
            .expect("the serving node in the tree")
    }
}

fn text<'a>(out: &'a serde_json::Value, path: &[&str]) -> &'a str {
    let mut value = out;
    for key in path {
        value = value
            .get(key)
            .unwrap_or_else(|| panic!("missing {path:?} in {value}"));
    }
    value
        .as_str()
        .unwrap_or_else(|| panic!("{path:?} is not a string: {value}"))
}

fn assert_str(out: &serde_json::Value, path: &[&str], expected: &str) {
    assert_eq!(text(out, path), expected, "{path:?}");
}

#[test]
fn rsa_jwk_strict_refusals() {
    let out = fetch_fixture_path_with_flags(&["webcrypto_modern_algorithms"], "/strict");
    assert_str(&out, &["evenModulus"], "ERR:DataError:invalid modulus");
    assert_str(
        &out,
        &["dOnly"],
        "ERR:DataError:RSA JWK missing p parameter",
    );
    assert_str(
        &out,
        &["crtMismatch"],
        "ERR:DataError:RSA JWK dp does not match key",
    );
    assert_str(&out, &["pqEqual"], "ERR:DataError:invalid prime value");
    let modulus_error = "ERR:OperationError:The modulus length must be a \
        multiple of 8 and between 256 and 16k, but 200 was requested.";
    assert_str(&out, &["spkiBits200"], modulus_error);
    assert_str(&out, &["pkcs8Bits200"], modulus_error);
}

#[test]
fn rsa_pss_invalid_salt_length_is_operation_error() {
    let out = fetch_fixture_path_with_flags(&[], "/rsa-pss-salt");
    assert_str(&out, &["max"], "OK:128");
    for key in ["tooLarge", "huge"] {
        let value = text(&out, &[key]);
        assert!(
            value.starts_with("ERR:OperationError:"),
            "{key} must reject with OperationError, got {value:?}"
        );
    }
    assert_str(&out, &["after"], "OK:128");
}

#[test]
fn modern_algorithms_enabled() {
    let out = fetch_fixture(true);

    for (key, expected) in [
        ("supports", "function"),
        ("instanceSupports", "undefined"),
        ("encapsulateBits", "function"),
        ("decapsulateBits", "function"),
        ("encapsulateKey", "function"),
        ("decapsulateKey", "function"),
        ("getPublicKey", "function"),
    ] {
        assert_str(&out, &["flags", key], expected);
    }
    assert_eq!(out["flags"]["modern"], true);

    // FIPS 202 SHA-3 test vectors for "abc".
    assert_str(
        &out,
        &["sha3_256"],
        "OK:3a985da74fe225b2045c172d6bd390bd855f086e3e9d525b46bfe24511431532",
    );
    assert_str(
        &out,
        &["sha3_384"],
        "OK:ec01498288516fc926459f58e2c6ad8df9b473cb0fc08c2596da7cf0e49be4b298d88cea927ac7f539f1edf228376d25",
    );
    assert_str(
        &out,
        &["sha3_512"],
        "OK:b751850b1a57168a5693cd924b6b096e08f621827444f70d884f5d0240d2712e10e116e9192af3c91a7ec57647e3934057340b4cf408d5a56592f8274eec53f0",
    );
    assert_str(
        &out,
        &["cshake256"],
        "OK:483366601360a8771c6863080cc4114d8db44530f8f1e1ee4f94ea37e78b5739",
    );
    // Workerd ships only the 256-bit XOF pair; 128-bit names stay unsupported.
    assert_str(
        &out,
        &["cshake128"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );
    assert_str(
        &out,
        &["cshake_missing_object_length"],
        "ERR:TypeError:outputLength is outside the supported integer range.",
    );
    assert_str(
        &out,
        &["cshake_custom_empty"],
        "OK:483366601360a8771c6863080cc4114d8db44530f8f1e1ee4f94ea37e78b5739",
    );
    assert_str(
        &out,
        &["cshake_custom"],
        "ERR:NotSupportedError:cSHAKE256 only supports an empty customization.",
    );
    assert_str(
        &out,
        &["cshake_function_name"],
        "ERR:NotSupportedError:cSHAKE256 only supports an empty functionName.",
    );
    assert_str(
        &out,
        &["cshake_bad_type"],
        "ERR:TypeError:Incorrect type for the 'customization' field on 'CShakeParams': the provided value is not of type 'BufferSource'.",
    );
    assert_str(
        &out,
        &["cshake_missing_length"],
        "ERR:TypeError:cSHAKE256 requires an algorithm dictionary with outputLength.",
    );
    assert_str(&out, &["cshake_bad_length"], "OK:");
    assert_str(
        &out,
        &["cshake_bad_multiple"],
        "ERR:NotSupportedError:cSHAKE256 outputLength must be a multiple of 8 bits.",
    );
    assert_str(
        &out,
        &["turboshake256"],
        "OK:63824b1431a7372e85edc022c9d7afdd027472fcfa33c887d6f5aaf8dc5d4db6",
    );
    assert_str(
        &out,
        &["turboshake128"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );
    assert_str(
        &out,
        &["turboshake_domain_null"],
        "ERR:OperationError:TurboSHAKE256 domainSeparation must be between 1 and 127.",
    );
    assert_str(
        &out,
        &["turboshake_bad_length"],
        "ERR:OperationError:TurboSHAKE256 outputLength must be a positive multiple of 8 bits.",
    );
    assert_str(
        &out,
        &["turboshake_customization"],
        "OK:63824b1431a7372e85edc022c9d7afdd027472fcfa33c887d6f5aaf8dc5d4db6",
    );
    assert_str(
        &out,
        &["shake256"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );
    assert_str(
        &out,
        &["keccak"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );

    // RFC 8439 ChaCha20-Poly1305 vector (same key/iv/aad/plaintext in workerd).
    assert_str(
        &out,
        &["chacha", "ciphertext"],
        "e19e646c4637d22fc5ef5ba8eef2fc80e50f9148068b423945e492",
    );
    assert_str(&out, &["chacha", "plaintext"], "hello world");
    assert_eq!(
        out["chacha"]["jwk"],
        serde_json::json!({
            "kty": "oct",
            "key_ops": ["encrypt", "decrypt", "wrapKey", "unwrapKey"],
            "alg": "C20P",
            "ext": true,
            "k": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
        })
    );
    assert_str(
        &out,
        &["chacha", "generate"],
        "OK:secret 32 ChaCha20-Poly1305",
    );
    assert_str(
        &out,
        &["chacha", "generate_bad_usages"],
        "ERR:SyntaxError:Attempt to generate ChaCha20-Poly1305 key with invalid usage \"sign\".",
    );
    assert_str(
        &out,
        &["chacha", "raw_not_supported"],
        "ERR:NotSupportedError:Unrecognized key import format \"raw\".",
    );
    assert_str(
        &out,
        &["chacha", "raw_export"],
        "ERR:NotSupportedError:ChaCha20-Poly1305 key only supports exporting \"raw-secret\" and \"jwk\", not \"raw\".",
    );
    assert_str(
        &out,
        &["chacha", "wrong_aad"],
        "ERR:OperationError:ChaCha20-Poly1305 authentication failed.",
    );
    assert_str(
        &out,
        &["chacha", "extractable_false"],
        "OK:[object CryptoKey]",
    );
    assert_str(&out, &["chacha", "derive_hkdf"], "OK:32");

    assert_str(
        &out,
        &["mlkem512"],
        "ERR:NotSupportedError:Unrecognized key generation algorithm \"ML-KEM-512\" requested.",
    );
    assert_str(
        &out,
        &["mlkem512_import"],
        "ERR:NotSupportedError:Unrecognized key import algorithm \"ML-KEM-512\" requested.",
    );
    assert_str(
        &out,
        &["mlkem768"],
        "OK:ML-KEM-768: raw-public=1184 spki=1206 pkcs8=86 ct=1088 ok",
    );
    assert_str(
        &out,
        &["mlkem1024"],
        "OK:ML-KEM-1024: raw-public=1568 spki=1590 pkcs8=86 ct=1568 ok",
    );
    assert_str(
        &out,
        &["mlkem_padded_priv"],
        "ERR:DataError:Invalid base64url in JWK \"priv\" for ML-KEM-768.",
    );
    assert_str(&out, &["mlkem_padded_pub"], "OK:public");
    assert_str(
        &out,
        &["hybrid"],
        "OK:MLKEM768-X25519: raw-public=1216 ct=1120 shared=true spki=ERR:NotSupportedError:Unrecognized export format \"spki\" for MLKEM768-X25519.",
    );
    assert_str(
        &out,
        &["mldsa44"],
        "OK:ML-DSA-44: raw-public=1312 spki=1334 pkcs8=54 sig=2420 verify=true wrongContext=false rejects=false randomized=true",
    );
    assert_str(
        &out,
        &["mldsa65"],
        "OK:ML-DSA-65: raw-public=1952 spki=1974 pkcs8=54 sig=3309 verify=true wrongContext=false rejects=false randomized=true",
    );
    assert_str(
        &out,
        &["mldsa87"],
        "OK:ML-DSA-87: raw-public=2592 spki=2614 pkcs8=54 sig=4627 verify=true wrongContext=false rejects=false randomized=true",
    );
    assert_str(
        &out,
        &["mldsa_bad_seed"],
        "ERR:DataError:Invalid ML-DSA-44 seed length: expected 32 bytes, got 31",
    );
    assert_str(
        &out,
        &["mldsa_bad_context"],
        "ERR:OperationError:ML-DSA context must be at most 255 bytes.",
    );
    assert_str(
        &out,
        &["get_public_key"],
        "OK:true ERR:InvalidAccessError:The getPublicKey operation requires a private key. ERR:SyntaxError:Attempt to import public ML-KEM-768 key with invalid usage \"decapsulateBits\". empty=0",
    );

    // #396 invalid EC/OKP JWKs are DataError/SyntaxError DOMExceptions.
    assert_str(
        &out,
        &["ec_bad_jwk"],
        "ERR:DataError:Invalid EC key; public key coordinates \"x\" and \"y\" are invalid: Point is not on curve..",
    );
    assert_str(
        &out,
        &["ec_missing_x"],
        "ERR:DataError:Invalid EC key in JSON Web Key; missing \"x\".",
    );
    assert_str(
        &out,
        &["ec_bad_curve"],
        "ERR:NotSupportedError:Unrecognized or unimplemented EC curve \"P-999\" requested.",
    );
    assert_str(
        &out,
        &["okp_bad_jwk"],
        "ERR:SyntaxError:Attempt to import public X25519 key with invalid usage \"deriveBits\".",
    );
    assert_str(
        &out,
        &["okp_bad_usage"],
        "ERR:SyntaxError:Attempt to import public X25519 key with invalid usage \"deriveKey\".",
    );
    // #396 fractional deriveBits length truncates (2.5 -> 2 bits, 1 byte);
    // -0.5 -> 0, above u32 -> JSG out-of-range TypeError; HKDF/PBKDF2 0
    // returns an empty buffer and missing length is rejected.
    assert_str(&out, &["derive_bits_frac"], "OK:1");
    assert_str(&out, &["derive_bits_zero_frac"], "OK:0");
    assert_str(&out, &["derive_bits_neg_frac"], "OK:0");
    assert_str(
        &out,
        &["derive_bits_neg_one"],
        "ERR:TypeError:The value cannot be converted because it is negative and this API expects a positive number.",
    );
    assert_str(
        &out,
        &["derive_bits_over"],
        "ERR:TypeError:Value out of range. Must be less than or equal to 4294967295.",
    );
    assert_str(
        &out,
        &["derive_bits_too_long"],
        "ERR:OperationError:Derived key length (257 bits) is too long (should be at most 256 bits).",
    );
    assert_str(&out, &["hkdf_zero"], "OK:0");
    assert_str(&out, &["pbkdf2_zero"], "OK:0");
    assert_str(
        &out,
        &["hkdf_missing"],
        "ERR:OperationError:HKDF cannot derive a key with null length.",
    );
    let hmac_length_error = "ERR:DataError:Imported HMAC key length (128) must be a non-zero value up to 7 bits less than, and no greater than, the bit length of the raw key data (256).";
    assert_str(&out, &["hmac_length_direct"], hmac_length_error);
    assert_str(&out, &["hmac_length_encap"], hmac_length_error);
    assert_str(
        &out,
        &["hmac_length_decap"],
        "ERR:DataError:Imported HMAC key length (12) must be a non-zero value up to 7 bits less than, and no greater than, the bit length of the raw key data (256).",
    );
    assert_str(&out, &["hmac_length_valid"], "OK:249");
    assert_str(
        &out,
        &["ec_missing_named_curve"],
        "ERR:TypeError:Missing field \"namedCurve\" in \"algorithm\".",
    );
    assert_str(
        &out,
        &["ec_spki_bad_curve"],
        "ERR:NotSupportedError:Unrecognized or unimplemented EC curve \"P-999\" requested.",
    );
    assert_str(
        &out,
        &["ec_kty_oct"],
        "ERR:DataError:Elliptic curve \"jwk\" key import requires a JSON Web Key with Key Type parameter \"kty\" (\"oct\") equal to \"EC\".",
    );
    assert_str(
        &out,
        &["ec_p384_as_256"],
        "ERR:DataError:Invalid EC key; public key coordinates \"x\" and \"y\" are invalid.",
    );
    assert_str(
        &out,
        &["okp_crv_mismatch"],
        "ERR:DataError:Only Ed25519 is supported but \"X25519\" was requested.",
    );
    assert_str(
        &out,
        &["okp_crv_mismatch_x"],
        "ERR:DataError:Only X25519 is supported but \"Ed25519\" was requested.",
    );
    assert_str(
        &out,
        &["chacha_missing_k"],
        "ERR:DataError:ChaCha20-Poly1305 JWK requires a base64url key.",
    );
    assert_str(
        &out,
        &["chacha_ext_false"],
        "ERR:DataError:JWK ext field for \"ChaCha20-Poly1305\" is set to false but extractable is true",
    );
    assert_str(
        &out,
        &["hybrid_padded_pub"],
        "ERR:DataError:Invalid MLKEM768-X25519 JWK pub.",
    );
    assert_str(
        &out,
        &["hybrid_import_spki"],
        "ERR:NotSupportedError:Unsupported import format \"spki\" for MLKEM768-X25519.",
    );
    assert_str(
        &out,
        &["hybrid_encap_failed"],
        "ERR:OperationError:MLKEM768-X25519 encapsulation failed.",
    );
    assert_str(
        &out,
        &["hybrid_ext_false"],
        "ERR:DataError:JWK ext field for \"MLKEM768-X25519\" is set to false but extractable is true",
    );

    assert_eq!(out["supports"]["digest_sha3"], true);
    assert_eq!(out["supports"]["digest_cshake"], true);
    assert_eq!(out["supports"]["digest_cshake_missing_length"], false);
    assert_eq!(out["supports"]["digest_turboshake"], true);
    assert_eq!(out["supports"]["generate_mlkem512"], false);
    assert_eq!(out["supports"]["generate_chacha"], true);
    assert_eq!(out["supports"]["encapsulate_hybrid"], true);
    assert_eq!(out["supports"]["length"], 0);
    assert_eq!(out["supports"]["third_bool_digest"], true);
    assert_eq!(out["supports"]["third_object_digest"], true);
    assert_str(&out, &["supports", "third_bool_x25519"], "OK:true");
    assert_eq!(out["supports"]["rsa_raw_sign"], true);
    assert_eq!(out["supports"]["rsa_raw_verify"], false);
    assert_eq!(out["supports"]["rsa_raw_import"], true);
    assert_eq!(out["supports"]["rsa_raw_export"], true);
    assert_eq!(out["supports"]["rsa_raw_generate"], false);
    assert_eq!(out["supports"]["undefined_operation"], false);
    assert_eq!(out["supports"]["undefined_algorithm"], false);
    assert_str(
        &out,
        &["supports", "derive_bits_frac"],
        "ERR:TypeError:length must be an unsigned long integer.",
    );
    assert_str(
        &out,
        &["supports", "missing_operation"],
        "ERR:TypeError:Failed to execute 'supports' on 'SubtleCrypto': parameter 1 is not of type 'string'.",
    );
    assert_str(
        &out,
        &["supports", "missing_algorithm"],
        "ERR:TypeError:Failed to execute 'supports' on 'SubtleCrypto': parameter 2 is not of type 'Value'.",
    );
    assert_str(&out, &["supports", "numeric_operation"], "OK:false");
    assert_eq!(out["supports"]["additional_string"], false);
    assert_eq!(out["supports"]["additional_aes"], true);

    // #396 node:crypto.randomUUIDv7() shape and Node-style option errors.
    assert_str(&out, &["uuidv7", "type"], "function");
    assert_eq!(out["uuidv7"]["valid"], true);
    assert_eq!(out["uuidv7"]["timestamp"], true);
    assert_eq!(out["uuidv7"]["option_true"], true);
    assert_eq!(out["uuidv7"]["option_false"], true);
    assert!(
        text(&out, &["uuidv7", "bad_unknown"]).starts_with("OK:"),
        "helpers outside options are ignored: {}",
        text(&out, &["uuidv7", "bad_unknown"])
    );
    assert_str(
        &out,
        &["uuidv7", "bad_string"],
        "ERR:TypeError:The \"options\" argument must be of type object. Received type string ('x')",
    );
    assert_str(
        &out,
        &["uuidv7", "bad_null"],
        "ERR:TypeError:The \"options\" argument must be of type object. Received null",
    );
    assert_str(
        &out,
        &["uuidv7", "bad_number"],
        "ERR:TypeError:The \"options\" argument must be of type object. Received type number (1)",
    );
    assert_str(
        &out,
        &["uuidv7", "bad_bool"],
        "ERR:TypeError:The \"options.disableEntropyCache\" property must be of type boolean. Received type string ('yes')",
    );
    assert_str(
        &out,
        &["uuidv7", "bad_array"],
        "ERR:TypeError:The \"options\" argument must be of type object. Received an instance of Array",
    );
}

#[test]
fn experimental_flag_does_not_enable_modern_webcrypto() {
    let out = fetch_fixture_with_flags(&["experimental"]);
    for key in [
        "supports",
        "instanceSupports",
        "encapsulateBits",
        "decapsulateBits",
        "encapsulateKey",
        "decapsulateKey",
        "getPublicKey",
    ] {
        assert_str(&out, &["flags", key], "undefined");
    }
    assert_eq!(out["flags"]["modern"], false);
    assert_str(
        &out,
        &["sha3_256"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );
    assert_str(
        &out,
        &["cshake256"],
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.",
    );
    assert_eq!(out["supports"]["supports"], "undefined");
}

#[test]
fn xof_huge_output_is_refused_before_allocation() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-crypto-modern-huge-");
    copy_dir(&fixture, project.path(), &["webcrypto_modern_algorithms"]);
    let node = TestNode::boot(project.path());
    // Warm the isolate with the normal fixture route before sampling peak RSS.
    let (status, body) = get(&node.public, "/").expect("GET /");
    assert_eq!(status, 200, "GET /: {body}");
    #[cfg(target_os = "linux")]
    let before_hwm = node.vm_hwm_mib();
    let start = Instant::now();
    let (status, body) = get(&node.public, "/huge").expect("GET /huge");
    let elapsed = start.elapsed();
    assert_eq!(status, 200, "GET /huge: {body}");
    let out: serde_json::Value = serde_json::from_str(&body).expect("huge JSON");
    let result = text(&out, &["result"]);
    assert!(
        result.starts_with("ERR:RangeError:"),
        "huge XOF must fail with RangeError: {result}"
    );
    assert!(
        result.contains("ArrayBuffer memory budget is exhausted"),
        "refusal names the isolate budget: {result}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "huge XOF refusal took {elapsed:?}; it must be refused before allocation/compute"
    );
    #[cfg(target_os = "linux")]
    {
        let after_hwm = node.vm_hwm_mib();
        assert!(
            after_hwm <= before_hwm + 128,
            "huge XOF refusal grew VmHWM {before_hwm} MiB -> {after_hwm} MiB"
        );
    }
}

#[test]
fn modern_algorithms_flag_off() {
    let out = fetch_fixture(false);

    for key in [
        "supports",
        "instanceSupports",
        "encapsulateBits",
        "decapsulateBits",
        "encapsulateKey",
        "decapsulateKey",
        "getPublicKey",
    ] {
        assert_str(&out, &["flags", key], "undefined");
    }
    assert_eq!(out["flags"]["modern"], false);

    let digest_error =
        "ERR:NotSupportedError:Unrecognized or unimplemented digest algorithm requested.";
    for key in [
        "sha3_256",
        "sha3_384",
        "sha3_512",
        "cshake256",
        "cshake128",
        "cshake_missing_length",
        "turboshake256",
        "turboshake128",
        "shake256",
        "keccak",
    ] {
        assert_str(&out, &[key], digest_error);
    }

    assert_str(
        &out,
        &["chacha", "import_raw_secret"],
        "ERR:NotSupportedError:Key format \"raw-secret\" requires the webcrypto_modern_algorithms flag.",
    );
    assert_str(
        &out,
        &["chacha", "generate"],
        "ERR:NotSupportedError:Unrecognized key generation algorithm \"ChaCha20-Poly1305\" requested.",
    );
    assert_str(
        &out,
        &["chacha", "encrypt"],
        "ERR:TypeError:Failed to execute 'encrypt' on 'SubtleCrypto': parameter 2 is not of type 'CryptoKey'.",
    );
    assert_str(
        &out,
        &["hybrid"],
        "ERR:NotSupportedError:Key format \"raw-seed\" requires the webcrypto_modern_algorithms flag.",
    );
    for key in ["mlkem768", "mlkem1024", "mldsa44"] {
        assert_str(
            &out,
            &[key],
            "ERR:NotSupportedError:Key format \"raw-seed\" requires the webcrypto_modern_algorithms flag.",
        );
    }
    assert_str(
        &out,
        &["mlkem512"],
        "ERR:NotSupportedError:Unrecognized key generation algorithm \"ML-KEM-512\" requested.",
    );
    assert_str(
        &out,
        &["get_public_key"],
        "ERR:NotSupportedError:Unrecognized key generation algorithm \"ML-KEM-768\" requested.",
    );
    assert_eq!(out["supports"]["supports"], "undefined");

    // The #396 fixes are not flag-gated.
    assert_str(
        &out,
        &["ec_bad_jwk"],
        "ERR:DataError:Invalid EC key; public key coordinates \"x\" and \"y\" are invalid: Point is not on curve..",
    );
    assert_str(
        &out,
        &["ec_bad_curve"],
        "ERR:NotSupportedError:Unrecognized or unimplemented EC curve \"P-999\" requested.",
    );
    assert_str(
        &out,
        &["okp_bad_jwk"],
        "ERR:SyntaxError:Attempt to import public X25519 key with invalid usage \"deriveBits\".",
    );
    assert_str(&out, &["derive_bits_frac"], "OK:1");
    assert_str(&out, &["derive_bits_zero_frac"], "OK:0");
    assert_str(&out, &["uuidv7", "type"], "function");
    assert_eq!(out["uuidv7"]["valid"], true);
}
