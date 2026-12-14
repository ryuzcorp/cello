// Modified by Ryuz Corp (Cello): wasm_esm_integration_builtins flag support (#396).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Detect Wasm modules that import the `wasm:*` builtin namespaces enabled by
//! `wasm_esm_integration_builtins` (js-string builtins and imported string
//! constants). The flag itself is accepted like workerd, because modules that
//! do not import those namespaces are unaffected; Cello fails loudly only when
//! a module actually imports one.

/// Returns the first `wasm:*` import module named by the Wasm binary, or
/// `None` when the bytes have no such import (or are malformed, which V8's
/// compiler reports instead).
pub(crate) fn builtin_import(bytes: &[u8]) -> Option<String> {
    const HEADER: [u8; 8] = [0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    if !bytes.starts_with(&HEADER) {
        return None;
    }
    let mut pos = HEADER.len();
    while pos < bytes.len() {
        let id = bytes[pos];
        pos += 1;
        let size = read_uleb(bytes, &mut pos)? as usize;
        let end = pos.checked_add(size)?;
        if end > bytes.len() {
            return None;
        }
        if id == 2 {
            return import_builtin(&bytes[pos..end]);
        }
        pos = end;
    }
    None
}

fn import_builtin(section: &[u8]) -> Option<String> {
    let mut pos = 0;
    let count = read_uleb(section, &mut pos)?;
    for _ in 0..count {
        let module = read_name(section, &mut pos)?;
        let _field = read_name(section, &mut pos)?;
        let kind = *section.get(pos)?;
        pos += 1;
        if module.starts_with("wasm:") {
            return Some(module.to_string());
        }
        match kind {
            // func: typeidx
            0 => {
                read_uleb(section, &mut pos)?;
            }
            // table: reftype limits
            1 => {
                skip_value_type(section, &mut pos)?;
                skip_limits(section, &mut pos)?;
            }
            // memory: limits
            2 => skip_limits(section, &mut pos)?,
            // global: valtype mutability
            3 => {
                skip_value_type(section, &mut pos)?;
                section.get(pos)?;
                pos += 1;
            }
            // tag: attribute typeidx
            4 => {
                section.get(pos)?;
                pos += 1;
                read_uleb(section, &mut pos)?;
            }
            _ => return None,
        }
    }
    None
}

fn read_name<'a>(bytes: &'a [u8], pos: &mut usize) -> Option<&'a str> {
    let len = read_uleb(bytes, pos)? as usize;
    let end = pos.checked_add(len)?;
    let name = bytes.get(*pos..end)?;
    *pos = end;
    std::str::from_utf8(name).ok()
}

fn read_uleb(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        if shift >= 64 {
            return None;
        }
        let byte = *bytes.get(*pos)?;
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
}

fn skip_value_type(bytes: &[u8], pos: &mut usize) -> Option<()> {
    let first = *bytes.get(*pos)?;
    *pos += 1;
    if first == 0x63 || first == 0x64 {
        // ref null ht / ref ht: heap type encoded as a signed LEB.
        read_uleb(bytes, pos)?;
    }
    Some(())
}

fn skip_limits(bytes: &[u8], pos: &mut usize) -> Option<()> {
    let flags = read_uleb(bytes, pos)?;
    read_uleb(bytes, pos)?;
    if flags & 0x01 != 0 {
        read_uleb(bytes, pos)?;
    }
    Some(())
}

#[cfg(test)]
fn encode_uleb(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

#[cfg(test)]
fn put_name(name: &str, out: &mut Vec<u8>) {
    encode_uleb(name.len() as u64, out);
    out.extend_from_slice(name.as_bytes());
}

#[cfg(test)]
fn wasm_with_imports(imports: &[(&str, &str, u8, &[u8])]) -> Vec<u8> {
    let mut payload = Vec::new();
    encode_uleb(imports.len() as u64, &mut payload);
    for (module, field, kind, desc) in imports {
        put_name(module, &mut payload);
        put_name(field, &mut payload);
        payload.push(*kind);
        payload.extend_from_slice(desc);
    }
    let mut out = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    out.push(2);
    encode_uleb(payload.len() as u64, &mut out);
    out.extend_from_slice(&payload);
    out
}

/// A valid minimal Wasm module whose only import is from `wasm:js-string`.
#[cfg(test)]
pub(crate) fn wasm_importing_builtin() -> Vec<u8> {
    let mut out = vec![
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // header
        0x01, 0x04, 0x01, 0x60, 0x00, 0x00, // type: () -> ()
    ];
    let mut payload = Vec::new();
    encode_uleb(1, &mut payload);
    put_name("wasm:js-string", &mut payload);
    put_name("concat", &mut payload);
    payload.push(0); // func
    encode_uleb(0, &mut payload);
    out.push(2);
    encode_uleb(payload.len() as u64, &mut out);
    out.extend_from_slice(&payload);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_wasm_builtin_namespaces_and_skips_other_imports() {
        let js_string = wasm_with_imports(&[("wasm:js-string", "concat", 0, &[0])]);
        assert_eq!(
            builtin_import(&js_string).as_deref(),
            Some("wasm:js-string")
        );
        let constants = wasm_with_imports(&[("wasm:js/string-constants", "foo", 3, &[0x7f, 0])]);
        assert_eq!(
            builtin_import(&constants).as_deref(),
            Some("wasm:js/string-constants")
        );
        let after_others = wasm_with_imports(&[
            ("env", "memory", 2, &[0x00, 0x01]),
            ("env", "tbl", 1, &[0x70, 0x00, 0x01]),
            ("env", "g", 3, &[0x7f, 0x00]),
            ("wasm:js-string", "concat", 0, &[0]),
        ]);
        assert_eq!(
            builtin_import(&after_others).as_deref(),
            Some("wasm:js-string")
        );
        let plain = wasm_with_imports(&[("env", "f", 0, &[0])]);
        assert_eq!(builtin_import(&plain), None);
        assert_eq!(builtin_import(b"not wasm"), None);
        assert_eq!(builtin_import(&js_string[..js_string.len() - 1]), None);
        assert_eq!(
            builtin_import(&wasm_importing_builtin()).as_deref(),
            Some("wasm:js-string")
        );
    }
}
