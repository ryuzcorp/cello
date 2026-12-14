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

mod common;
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

fn copy_dir(src: &Path, dst: &Path, modern_flag: bool) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    std::fs::copy(src.join("worker.js"), dst.join("worker.js")).expect("copy worker");
    let mut wrangler: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(src.join("wrangler.json")).expect("read wrangler"),
    )
    .expect("parse wrangler");
    let map = wrangler.as_object_mut().expect("wrangler object");
    if modern_flag {
        map.insert(
            "compatibility_flags".into(),
            serde_json::json!(["webcrypto_modern_algorithms"]),
        );
    } else {
        map.remove("compatibility_flags");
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

fn fetch_fixture(modern_flag: bool) -> serde_json::Value {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-crypto-modern-");
    copy_dir(&fixture, project.path(), modern_flag);
    let node = TestNode::boot(project.path());
    let (status, body) = get(&node.public, "/").expect("GET /");
    assert_eq!(status, 200, "GET /: {body}");
    serde_json::from_str(&body).expect("result JSON")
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
    // cSHAKE256/TurboSHAKE256 with empty N/S match workerd; the 128-bit
    // variants are the assignment's wider WICG set.
    assert_str(
        &out,
        &["cshake256"],
        "OK:483366601360a8771c6863080cc4114d8db44530f8f1e1ee4f94ea37e78b5739",
    );
    assert_str(
        &out,
        &["cshake128"],
        "OK:5881092dd818bf5cf8a3ddb793fbcba74097d5c526a6d35f97b83351940f2cc8",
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
        "OK:dcf1646dfe993a8eb6b782d1faaca6d82416a5dcf1de98ee3c6dbc5e1dc63018",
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
        "OK:ML-KEM-512: raw-public=800 spki=822 pkcs8=86 ct=768 ok",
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
        &["hybrid"],
        "OK:MLKEM768-X25519: raw-public=1216 ct=1120 shared=true spki=ERR:NotSupportedError:Unrecognized export format \"spki\" for MLKEM768-X25519.",
    );
    assert_str(
        &out,
        &["mldsa44"],
        "OK:ML-DSA-44: raw-public=1312 spki=1334 pkcs8=54 sig=2420 verify=true wrongContext=false rejects=false",
    );
    assert_str(
        &out,
        &["mldsa65"],
        "OK:ML-DSA-65: raw-public=1952 spki=1974 pkcs8=54 sig=3309 verify=true wrongContext=false rejects=false",
    );
    assert_str(
        &out,
        &["mldsa87"],
        "OK:ML-DSA-87: raw-public=2592 spki=2614 pkcs8=54 sig=4627 verify=true wrongContext=false rejects=false",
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
    // #396 fractional deriveBits length truncates (2.5 -> 2 bits, 1 byte).
    assert_str(&out, &["derive_bits_frac"], "OK:1");
    assert_str(&out, &["derive_bits_zero_frac"], "OK:0");
    assert_str(
        &out,
        &["derive_bits_too_long"],
        "ERR:OperationError:Derived key length (257 bits) is too long (should be at most 256 bits).",
    );

    assert_eq!(out["supports"]["digest_sha3"], true);
    assert_eq!(out["supports"]["digest_cshake"], true);
    assert_eq!(out["supports"]["digest_cshake_missing_length"], false);
    assert_eq!(out["supports"]["digest_turboshake"], true);
    assert_eq!(out["supports"]["generate_mlkem512"], true);
    assert_eq!(out["supports"]["generate_chacha"], true);
    assert_eq!(out["supports"]["encapsulate_hybrid"], true);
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
    for key in [
        "mlkem512",
        "mlkem768",
        "mlkem1024",
        "mldsa44",
        "mldsa_bad_seed",
    ] {
        assert_str(
            &out,
            &[key],
            "ERR:NotSupportedError:Key format \"raw-seed\" requires the webcrypto_modern_algorithms flag.",
        );
    }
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
