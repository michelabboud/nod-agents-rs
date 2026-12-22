//! Public link-preview fetching (port of upstream
//! `src/providers/public-web/link-preview.ts` +
//! `src/providers/agent-browser/network.ts` guard +
//! `src/shared/public-address.ts`).
//!
//! Every destination is resolved through the SSRF guard first
//! (all answers must be public addresses, ports 80/443 only,
//! HTTPS-only for previews) and then fetched against the pinned
//! IP so DNS rebinding cannot swap the target between check and
//! connect. Redirects (max 3) re-run the full guard per hop.

use async_trait::async_trait;
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use url::Url;

// ---- Public address classification --------------------------------------

/// Port of `isPublicIpv4Address`.
pub fn is_public_ipv4_address(address: &str) -> bool {
    let parts: Vec<&str> = address.split('.').collect();
    if parts.len() != 4 {
        return false;
    }
    let mut octets = [0u32; 4];
    for (index, part) in parts.iter().enumerate() {
        match part.parse::<u32>() {
            Ok(value) if value <= 255 && part.bytes().all(|b| b.is_ascii_digit()) => {
                octets[index] = value;
            }
            _ => return false,
        }
    }
    // Node's Number() accepts forms like "01" and "" — the split
    // above already requires 4 numeric parts; empty parts parse
    // as errors here, matching intent.
    let (a, b, c) = (octets[0], octets[1], octets[2]);
    !(a == 0
        || a == 10
        || a == 127
        || a >= 224
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && ((b == 0 && (c == 0 || c == 2)) || b == 168 || (b == 88 && c == 99)))
        || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
        || (a == 203 && b == 0 && c == 113))
}

/// Port of `isPublicAddress`. IPv6 uses the upstream global-unicast
/// heuristic (2000::/3 minus 6to4/Teredo/documentation/benchmark
/// prefixes) plus NAT64 embedded-IPv4 recursion.
pub fn is_public_address(address: &str) -> bool {
    let Ok(ip) = address.parse::<IpAddr>() else {
        return false;
    };
    match ip {
        IpAddr::V4(_) => is_public_ipv4_address(address),
        IpAddr::V6(v6) => {
            let segments = v6.segments();
            // NAT64 well-known prefix 64:ff9b::/96 embeds IPv4.
            if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2..6] == [0, 0, 0, 0] {
                let embedded = format!(
                    "{}.{}.{}.{}",
                    segments[6] >> 8,
                    segments[6] & 0xff,
                    segments[7] >> 8,
                    segments[7] & 0xff
                );
                return is_public_ipv4_address(&embedded);
            }
            let first = segments[0];
            let global = (0x2000..=0x3fff).contains(&first);
            if !global {
                return false;
            }
            if first == 0x2002 {
                return false; // 6to4 relay
            }
            if first == 0x2001 && matches!(segments[1], 0x0000 | 0x0db8 | 0x0002 | 0x0010 | 0x0020)
            {
                return false; // Teredo / documentation / benchmarking
            }
            if first == 0x3fff && segments[1] <= 0x0fff {
                return false; // documentation range in upstream regex
            }
            true
        }
    }
}

// ---- Resolvers ------------------------------------------------------------

#[async_trait]
pub trait AddressResolver: Send + Sync {
    async fn resolve(&self, host: &str) -> Result<Vec<(String, u16)>, String>;
}

/// System DNS (upstream `systemResolver`: all addresses, IPv4 first).
pub struct SystemResolver;

#[async_trait]
impl AddressResolver for SystemResolver {
    async fn resolve(&self, host: &str) -> Result<Vec<(String, u16)>, String> {
        match tokio::net::lookup_host((host, 0)).await {
            Ok(addresses) => Ok(addresses
                .map(|addr| (addr.ip().to_string(), addr.ip().family_code()))
                .collect()),
            Err(error) => Err(error.to_string()),
        }
    }
}

trait FamilyCode {
    fn family_code(&self) -> u16;
}

impl FamilyCode for IpAddr {
    fn family_code(&self) -> u16 {
        match self {
            IpAddr::V4(_) => 4,
            IpAddr::V6(_) => 6,
        }
    }
}

fn prefer_ipv4(mut addresses: Vec<(String, u16)>) -> Vec<(String, u16)> {
    addresses.sort_by_key(|(_, family)| *family);
    addresses
}

/// Port of `publicAddress`: IP literals pass through; names must
/// resolve to a non-empty answer set that is entirely public.
pub async fn public_address(
    hostname: &str,
    resolver: &dyn AddressResolver,
) -> Result<String, String> {
    let host = hostname.trim_matches(['[', ']']);
    let addresses: Vec<(String, u16)> = if let Ok(ip) = host.parse::<IpAddr>() {
        vec![(ip.to_string(), ip.family_code())]
    } else {
        resolver.resolve(host).await?
    };
    if addresses.is_empty()
        || addresses
            .iter()
            .any(|(address, _)| !is_public_address(address))
    {
        return Err("Private network destinations are blocked.".to_string());
    }
    Ok(prefer_ipv4(addresses)[0].0.clone())
}

/// Port of `publicUrl`: http/https only, no credentials, ports
/// 80/443 only, then the public-address guard.
pub async fn public_url(
    value: &str,
    resolver: &dyn AddressResolver,
) -> Result<(Url, String), String> {
    let url = Url::parse(value)
        .map_err(|_| "A valid public HTTP or HTTPS URL is required.".to_string())?;
    let port_ok = match url.port() {
        None => true,
        Some(port) => port == 80 || port == 443,
    };
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || !port_ok
    {
        return Err(
            "Only public HTTP and HTTPS destinations on ports 80 or 443 are permitted.".to_string(),
        );
    }
    let host = url
        .host_str()
        .ok_or_else(|| "A valid public HTTP or HTTPS URL is required.".to_string())?;
    let address = public_address(host, resolver).await?;
    Ok((url, address))
}

// ---- Pinned fetch -----------------------------------------------------------

#[derive(Debug, Clone)]
pub struct PublicResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Purpose {
    Preview,
    Download,
    Icon,
}

fn header_value(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

/// Fetches `url` against the pre-resolved `address` (upstream
/// `requestPublicPreview` with its `lookup` pin). Redirect
/// responses return immediately with an empty body.
pub async fn fetch_pinned(
    url: &Url,
    address: &str,
    max_bytes: usize,
    metadata: bool,
    purpose: Purpose,
    timeout: Duration,
) -> Result<PublicResponse, String> {
    let ip: IpAddr = address
        .parse()
        .map_err(|_| "Preview response is not supported.".to_string())?;
    let port = url.port_or_known_default().unwrap_or(443);
    let socket = SocketAddr::new(ip, port);
    let mut builder = reqwest::Client::builder()
        // A proxy can resolve and connect to the host independently of the pin.
        .no_proxy()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(host) = url.host_str()
        && host.parse::<IpAddr>().is_err()
    {
        builder = builder.resolve_to_addrs(host, &[socket]);
    }
    let client = builder.build().map_err(|error| error.to_string())?;
    let (user_agent, accept) = match purpose {
        Purpose::Download => ("nod-FileDownload/1.0", "*/*"),
        Purpose::Icon => (
            "nod-LinkPreview/1.0",
            "image/x-icon,image/vnd.microsoft.icon,image/png,image/jpeg,image/webp",
        ),
        Purpose::Preview => (
            "nod-LinkPreview/1.0",
            "text/html,application/xhtml+xml,image/png,image/jpeg,image/webp",
        ),
    };
    let mut response = client
        .get(url.as_str())
        .header("User-Agent", user_agent)
        .header("Accept", accept)
        .header("Accept-Encoding", "identity")
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status().as_u16();
    let headers_map = response.headers().clone();
    // Upstream caps header size at 16 KiB (maxHeaderSize).
    let header_bytes: usize = headers_map
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + 4)
        .sum();
    if header_bytes > 16_384 {
        return Err("Preview response is not supported.".to_string());
    }
    let mut headers = HashMap::new();
    for name in [
        "content-type",
        "content-length",
        "content-encoding",
        "location",
    ] {
        if let Some(value) = header_value(&headers_map, name) {
            headers.insert(name.to_string(), value);
        }
    }
    if matches!(status, 301 | 302 | 303 | 307 | 308) {
        return Ok(PublicResponse {
            status,
            headers,
            body: Vec::new(),
        });
    }
    let head = metadata
        && headers
            .get("content-type")
            .is_some_and(|ct| is_html_content_type(ct));
    let limit = if head {
        max_bytes.min(512 * 1024)
    } else {
        max_bytes
    };
    let encoding_ok = headers
        .get("content-encoding")
        .is_none_or(|value| value == "identity");
    let declared_len: Option<usize> = headers
        .get("content-length")
        .and_then(|value| value.parse().ok());
    if !encoding_ok || (!head && declared_len.is_some_and(|len| len > max_bytes)) {
        return Err("Preview response is not supported.".to_string());
    }
    let mut body: Vec<u8> = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let would_exceed = body.len() + chunk.len() > limit;
                if would_exceed && !head {
                    return Err("Preview response is too large.".to_string());
                }
                let keep = limit.saturating_sub(body.len());
                body.extend_from_slice(&chunk[..chunk.len().min(keep)]);
                if head && (body.len() >= limit || body.windows(7).any(|w| w == b"</head>")) {
                    break;
                }
            }
            Ok(None) => break,
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(PublicResponse {
        status,
        headers,
        body,
    })
}

pub fn is_html_content_type(content_type: &str) -> bool {
    let lower = content_type.to_ascii_lowercase();
    let base = lower.split(';').next().unwrap_or("").trim();
    base == "text/html" || base == "application/xhtml+xml"
}

fn icon_url(value: &str) -> Option<String> {
    if value.chars().count() > 2048 {
        return None;
    }
    let url = Url::parse(value).ok()?;
    if url.scheme() != "https" {
        return None;
    }
    let host = url.host_str()?;
    // /\.[^.]/.test(hostname): a dot followed by a non-dot.
    let dotted = host
        .as_bytes()
        .windows(2)
        .any(|pair| pair[0] == b'.' && pair[1] != b'.');
    if !dotted {
        return None;
    }
    Some(url.to_string())
}

fn is_redirect(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

// ---- Raster image validation (ports/raster-image.ts) ---------------------

fn crc32(bytes: &[u8]) -> u32 {
    let mut table = [0u32; 256];
    for (i, entry) in table.iter_mut().enumerate() {
        let mut crc = i as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                0xedb88320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
        *entry = crc;
    }
    let mut crc = 0xffff_ffffu32;
    for &byte in bytes {
        crc = table[((crc ^ byte as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    crc ^ 0xffff_ffff
}

fn dimensions(width: u32, height: u32) -> bool {
    width > 0
        && height > 0
        && width <= 4096
        && height <= 4096
        && (width as u64) * (height as u64) <= 16_000_000
}

fn be32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

fn le32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

fn le24(bytes: &[u8], offset: usize) -> u32 {
    bytes[offset] as u32 | (bytes[offset + 1] as u32) << 8 | (bytes[offset + 2] as u32) << 16
}

fn valid_png(value: &[u8]) -> bool {
    const SIGNATURE: [u8; 8] = [137, 80, 78, 71, 13, 10, 26, 10];
    if !value.starts_with(&SIGNATURE) {
        return false;
    }
    let mut header = false;
    let mut palette = false;
    let mut data: usize = 0;
    let mut started_data = false;
    let mut after_data = false;
    let mut color: i32 = -1;
    let mut depth: u8 = 0;
    let mut offset = 8usize;
    while offset + 12 <= value.len() {
        let length = be32(value, offset) as usize;
        if length > value.len().saturating_sub(offset + 12) {
            return false;
        }
        let kind = &value[offset + 4..offset + 8];
        let body = &value[offset + 8..offset + 8 + length];
        let kind_ok = kind[0].is_ascii_alphabetic()
            && kind[1].is_ascii_alphabetic()
            && kind[2].is_ascii_uppercase()
            && kind[3].is_ascii_alphabetic();
        if !kind_ok
            || crc32(&value[offset + 4..offset + 8 + length]) != be32(value, offset + 8 + length)
            || matches!(kind, b"acTL" | b"fcTL" | b"fdAT")
        {
            return false;
        }
        if !header && kind != b"IHDR" {
            return false;
        }
        match kind {
            b"IHDR" => {
                if header || length != 13 || !dimensions(be32(body, 0), be32(body, 4)) {
                    return false;
                }
                depth = body[8];
                color = body[9] as i32;
                let depths_ok = match color {
                    0 => matches!(depth, 1 | 2 | 4 | 8 | 16),
                    2 => depth == 8 || depth == 16,
                    3 => matches!(depth, 1 | 2 | 4 | 8),
                    4 | 6 => depth == 8 || depth == 16,
                    _ => false,
                };
                if !depths_ok || body[10] != 0 || body[11] != 0 || body[12] > 1 {
                    return false;
                }
                header = true;
            }
            b"PLTE" => {
                if palette
                    || started_data
                    || length == 0
                    || !length.is_multiple_of(3)
                    || length > 768
                    || matches!(color, 0 | 4)
                    || (color == 3 && (length / 3) as u32 > (1u32 << depth))
                {
                    return false;
                }
                palette = true;
            }
            b"IDAT" => {
                if after_data || (color == 3 && !palette) {
                    return false;
                }
                started_data = true;
                data += length;
            }
            b"IEND" => {
                return length == 0 && data > 0 && offset + 12 == value.len();
            }
            _ => {
                if value[offset + 4] & 32 == 0 {
                    return false;
                }
                if started_data {
                    after_data = true;
                }
            }
        }
        offset += length + 12;
    }
    false
}

fn valid_jpeg(value: &[u8]) -> bool {
    if value.len() < 2 || value[0] != 0xff || value[1] != 0xd8 {
        return false;
    }
    let mut offset = 2usize;
    let mut frame = false;
    let mut scans = 0u32;
    let mut components: Vec<u8> = Vec::new();
    while offset + 2 <= value.len() {
        if value[offset] != 0xff {
            return false;
        }
        offset += 1;
        while value.get(offset) == Some(&0xff) {
            offset += 1;
        }
        let Some(&marker) = value.get(offset) else {
            return false;
        };
        offset += 1;
        if marker == 217 {
            return frame && scans > 0 && offset == value.len();
        }
        if marker == 216 || marker == 0 || (208..=215).contains(&marker) || offset + 2 > value.len()
        {
            return false;
        }
        let length = u16::from_be_bytes([value[offset], value[offset + 1]]) as usize;
        if length < 2 || offset + length > value.len() {
            return false;
        }
        if matches!(
            marker,
            192 | 193 | 194 | 195 | 197 | 198 | 199 | 201 | 202 | 203 | 205 | 206 | 207
        ) {
            if frame
                || length < 11
                || !dimensions(
                    u16::from_be_bytes([value[offset + 5], value[offset + 6]]) as u32,
                    u16::from_be_bytes([value[offset + 3], value[offset + 4]]) as u32,
                )
            {
                return false;
            }
            let count = value[offset + 7] as usize;
            if count == 0 || length != 8 + 3 * count || ![8u8, 12, 16].contains(&value[offset + 2])
            {
                return false;
            }
            for index in 0..count {
                let component = value[offset + 8 + index * 3];
                let sampling = value[offset + 9 + index * 3];
                let low = sampling & 15;
                let high = sampling >> 4;
                if components.contains(&component) || low == 0 || low > 4 || high == 0 || high > 4 {
                    return false;
                }
                components.push(component);
            }
            frame = true;
        }
        if marker != 218 {
            offset += length;
            continue;
        }
        let count = value[offset + 2] as usize;
        if !frame || count == 0 || count > 4 || length != 6 + 2 * count {
            return false;
        }
        let mut selected: Vec<u8> = Vec::new();
        for index in 0..count {
            let component = value[offset + 3 + index * 2];
            if !components.contains(&component) || selected.contains(&component) {
                return false;
            }
            selected.push(component);
        }
        offset += length;
        let mut entropy = 0usize;
        while offset < value.len() {
            if value[offset] != 0xff {
                entropy += 1;
                offset += 1;
                continue;
            }
            let start = offset;
            offset += 1;
            while value.get(offset) == Some(&0xff) {
                offset += 1;
            }
            match value.get(offset) {
                Some(0) => {
                    entropy += 1;
                    offset += 1;
                }
                Some(byte) if (208..=215).contains(byte) => offset += 1,
                _ => {
                    offset = start;
                    break;
                }
            }
        }
        if entropy == 0 {
            return false;
        }
        scans += 1;
    }
    false
}

fn valid_webp(value: &[u8]) -> bool {
    if value.len() < 20
        || &value[0..4] != b"RIFF"
        || &value[8..12] != b"WEBP"
        || le32(value, 4) as usize != value.len() - 8
    {
        return false;
    }
    let mut canvas: Option<(u32, u32)> = None;
    let mut image = false;
    let mut alpha = false;
    let mut offset = 12usize;
    while offset < value.len() {
        if offset + 8 > value.len() {
            return false;
        }
        let kind = &value[offset..offset + 4];
        let length = le32(value, offset + 4) as usize;
        let end = offset + 8 + length;
        let padded_end = end + (length % 2);
        if padded_end > value.len() || (length % 2 == 1 && value[end] != 0) {
            return false;
        }
        let body = &value[offset + 8..end];
        if matches!(kind, b"ANIM" | b"ANMF") {
            return false;
        }
        if kind == b"VP8X" {
            if offset != 12
                || length != 10
                || body[0] & 0xc3 != 0
                || body[1] != 0
                || body[2] != 0
                || body[3] != 0
            {
                return false;
            }
            let size = (le24(body, 4) + 1, le24(body, 7) + 1);
            if !dimensions(size.0, size.1) {
                return false;
            }
            canvas = Some(size);
        } else if kind == b"VP8 " || kind == b"VP8L" {
            if image || (canvas.is_none() && offset != 12) {
                return false;
            }
            let size: (u32, u32) = if kind == b"VP8 " {
                if length <= 10
                    || body[0] & 1 != 0
                    || (body[0] >> 1) & 7 > 3
                    || body[3..6] != [157, 1, 42]
                    || (le24(body, 0) >> 5) as usize > length - 10
                {
                    return false;
                }
                (
                    (u16::from_le_bytes([body[6], body[7]]) & 16383) as u32,
                    (u16::from_le_bytes([body[8], body[9]]) & 16383) as u32,
                )
            } else {
                if alpha || length <= 5 || body[0] != 47 || body[4] >> 5 != 0 {
                    return false;
                }
                let bits = le32(body, 1);
                ((bits & 16383) + 1, ((bits >> 14) & 16383) + 1)
            };
            if !dimensions(size.0, size.1) || canvas.is_some_and(|c| c != size) {
                return false;
            }
            image = true;
        } else if kind == b"ALPH" {
            if canvas.is_none()
                || image
                || alpha
                || length <= 1
                || body[0] & 0xc0 != 0
                || body[0] & 3 > 1
                || (body[0] >> 4) & 3 > 1
            {
                return false;
            }
            alpha = true;
        } else if canvas.is_none() {
            return false;
        }
        offset = padded_end;
    }
    image
}

/// Sniffs a raster image type with full structural validation
/// (upstream `rasterImageType`).
pub fn raster_image_type(bytes: &[u8]) -> Option<&'static str> {
    if valid_png(bytes) {
        Some("image/png")
    } else if valid_jpeg(bytes) {
        Some("image/jpeg")
    } else if valid_webp(bytes) {
        Some("image/webp")
    } else {
        None
    }
}

pub fn ico_image(bytes: &[u8]) -> bool {
    if bytes.len() < 22 || le32(bytes, 0) != 0x0001_0000 {
        return false;
    }
    let count = u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
    if count == 0 || bytes.len() < 6 + count * 16 {
        return false;
    }
    for index in 0..count {
        let base = 6 + index * 16;
        let size = le32(bytes, base + 8) as usize;
        let offset = le32(bytes, base + 12) as usize;
        if size > 0 && offset >= 6 + count * 16 && offset + size <= bytes.len() {
            return true;
        }
    }
    false
}

// ---- Head scanning (link/meta extraction) ---------------------------------
//
// Upstream parses with parse5 and walks <head> children. This
// scanner covers the same well-formed-head contract with a small
// tokenizer; pathological markup may diverge (documented).

fn decode_entities(value: &str) -> String {
    if !value.contains('&') {
        return value.to_string();
    }
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let tail = &rest[at..];
        let decoded: Option<(String, usize)> = [
            ("&amp;", "&"),
            ("&lt;", "<"),
            ("&gt;", ">"),
            ("&quot;", "\""),
            ("&apos;", "'"),
        ]
        .iter()
        .find_map(|(entity, replacement)| {
            tail.strip_prefix(entity).map(|after| {
                (
                    replacement.to_string(),
                    entity.len() + after.len() - after.len()
                        + (tail.len() - after.len() - entity.len()),
                )
            })
        })
        .or_else(|| {
            let semi = tail.find(';')?;
            let entity = &tail[1..semi];
            let code = if let Some(hex) = entity
                .strip_prefix("#x")
                .or_else(|| entity.strip_prefix("#X"))
            {
                u32::from_str_radix(hex, 16).ok()
            } else if let Some(dec) = entity.strip_prefix('#') {
                dec.parse().ok()
            } else {
                None
            }?;
            char::from_u32(code).map(|c| (c.to_string(), semi + 1))
        });
        match decoded {
            Some((text, consumed)) => {
                out.push_str(&text);
                rest = &tail[consumed..];
            }
            None => {
                out.push('&');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn head_section(html: &str) -> &str {
    let lower = html.to_ascii_lowercase();
    let Some(start) = lower.find("<head") else {
        return "";
    };
    let after_open = match lower[start..].find('>') {
        Some(at) => start + at + 1,
        None => return "",
    };
    let end = lower[after_open..]
        .find("</head")
        .map(|at| after_open + at)
        .unwrap_or(html.len());
    &html[after_open..end]
}

fn scan_head_tags(section: &str, tag: &str) -> Vec<HashMap<String, String>> {
    let lower = section.to_ascii_lowercase();
    let mut tags = Vec::new();
    let mut from = 0usize;
    let needle = format!("<{tag}");
    while let Some(at) = lower[from..].find(&needle).map(|i| from + i) {
        let mut idx = at + needle.len();
        // Require a boundary after the tag name.
        match section[idx..].chars().next() {
            Some(c) if c.is_whitespace() || c == '>' || c == '/' => {}
            _ => {
                from = at + needle.len();
                continue;
            }
        }
        let mut attrs: HashMap<String, String> = HashMap::new();
        loop {
            while idx < section.len() && (section.as_bytes()[idx] as char).is_whitespace() {
                idx += 1;
            }
            if idx >= section.len() {
                break;
            }
            let c = section.as_bytes()[idx] as char;
            if c == '>' {
                idx += 1;
                break;
            }
            if c == '/' {
                idx += 1;
                continue;
            }
            let name_start = idx;
            while idx < section.len() {
                let ch = section.as_bytes()[idx] as char;
                if ch.is_whitespace() || matches!(ch, '=' | '>' | '/') {
                    break;
                }
                idx += 1;
            }
            let name = section[name_start..idx].to_ascii_lowercase();
            while idx < section.len() && (section.as_bytes()[idx] as char).is_whitespace() {
                idx += 1;
            }
            let mut value = String::new();
            if section.as_bytes().get(idx) == Some(&b'=') {
                idx += 1;
                while idx < section.len() && (section.as_bytes()[idx] as char).is_whitespace() {
                    idx += 1;
                }
                match section.as_bytes().get(idx) {
                    Some(quote @ (b'"' | b'\'')) => {
                        let quote = *quote;
                        idx += 1;
                        let value_start = idx;
                        while idx < section.len() && section.as_bytes()[idx] != quote {
                            idx += 1;
                        }
                        value = section[value_start..idx].to_string();
                        idx += 1;
                    }
                    _ => {
                        let value_start = idx;
                        while idx < section.len() {
                            let ch = section.as_bytes()[idx] as char;
                            if ch.is_whitespace() || ch == '>' {
                                break;
                            }
                            idx += 1;
                        }
                        value = section[value_start..idx].to_string();
                    }
                }
            }
            if !name.is_empty() {
                attrs.insert(name, decode_entities(&value));
            }
            if idx >= section.len() {
                break;
            }
        }
        tags.push(attrs);
        from = idx.max(at + needle.len());
    }
    tags
}

fn icon_links(html: &str) -> Vec<String> {
    let section = head_section(html);
    let mut links: Vec<String> = Vec::new();
    for attrs in scan_head_tags(section, "link") {
        let rel: Vec<String> = attrs
            .get("rel")
            .map(|value| {
                value
                    .to_lowercase()
                    .split_whitespace()
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let Some(href) = attrs.get("href").map(|v| v.trim().to_string()) else {
            continue;
        };
        let svg_type = attrs
            .get("type")
            .is_some_and(|value| value.to_ascii_lowercase().contains("svg"));
        let svg_href = {
            let lower = href.to_ascii_lowercase();
            let path_end = lower.find(['?', '#']).unwrap_or(lower.len());
            lower[..path_end].ends_with(".svg") || lower[..path_end].ends_with(".svgz")
        };
        if (rel.iter().any(|r| r == "icon")
            || rel.iter().any(|r| r == "apple-touch-icon")
            || rel.iter().any(|r| r == "apple-touch-icon-precomposed"))
            && !svg_type
            && !svg_href
            && !href.to_ascii_lowercase().starts_with("data:")
            && !links.contains(&href)
        {
            links.push(href);
            if links.len() == 8 {
                break;
            }
        }
    }
    links
}

fn page_image(html: &str) -> Option<String> {
    let section = head_section(html);
    let mut found: HashMap<String, String> = HashMap::new();
    for attrs in scan_head_tags(section, "meta") {
        let key = attrs
            .get("property")
            .or_else(|| attrs.get("name"))
            .map(|value| value.to_lowercase())
            .unwrap_or_default();
        if let Some(content) = attrs.get("content").map(|v| v.trim().to_string())
            && !content.is_empty()
        {
            found.entry(key).or_insert(content);
        }
    }
    [
        "og:image:secure_url",
        "og:image",
        "og:image:url",
        "twitter:image",
        "twitter:image:src",
    ]
    .iter()
    .find_map(|key| found.get(*key).cloned())
}

// ---- Provider --------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct SiteIcon {
    pub bytes: Vec<u8>,
    pub mime_type: String,
}

#[derive(Debug, Clone)]
pub struct PreviewImage {
    pub bytes: Vec<u8>,
    pub mime_type: String,
}

struct TileCache {
    order: VecDeque<String>,
    entries: HashMap<String, (Instant, Option<Arc<PreviewImage>>)>,
}

pub struct PublicLinkPreview {
    resolver: Arc<dyn AddressResolver>,
    timeout_ms: Option<u64>,
    tiles: Mutex<TileCache>,
}

type Cancelled<'a> = &'a (dyn Fn() -> bool + Send + Sync);

impl PublicLinkPreview {
    pub fn new(resolver: Option<Arc<dyn AddressResolver>>, timeout_ms: Option<u64>) -> Self {
        Self {
            resolver: resolver.unwrap_or_else(|| Arc::new(SystemResolver)),
            timeout_ms,
            tiles: Mutex::new(TileCache {
                order: VecDeque::new(),
                entries: HashMap::new(),
            }),
        }
    }

    fn capped_timeout(&self, default_ms: u64) -> Duration {
        let ms = self
            .timeout_ms
            .map(|value| value.min(default_ms))
            .unwrap_or(default_ms);
        Duration::from_millis(ms)
    }

    async fn fetch_public(
        &self,
        value: &str,
        max_bytes: usize,
        metadata: bool,
        purpose: Purpose,
        deadline: Duration,
        cancelled: Cancelled<'_>,
    ) -> Result<(PublicResponse, String), String> {
        let mut current = value.to_string();
        for _redirects in 0..=3 {
            if cancelled() {
                return Err("Preview timed out.".to_string());
            }
            let safe = icon_url(&current)
                .ok_or_else(|| "Preview destination is not supported.".to_string())?;
            let (url, address) = public_url(&safe, self.resolver.as_ref()).await?;
            let result =
                fetch_pinned(&url, &address, max_bytes, metadata, purpose, deadline).await?;
            if cancelled() {
                return Err("Preview timed out.".to_string());
            }
            if is_redirect(result.status) {
                let Some(location) = result.headers.get("location") else {
                    return Err("Preview redirect is not supported.".to_string());
                };
                current = url
                    .join(location)
                    .map_err(|_| "Preview redirect is not supported.".to_string())?
                    .to_string();
                continue;
            }
            let encoding_ok = result
                .headers
                .get("content-encoding")
                .is_none_or(|value| value == "identity");
            if result.status != 200 || result.body.len() > max_bytes || !encoding_ok {
                return Err("Preview response is not supported.".to_string());
            }
            return Ok((result, url.to_string()));
        }
        Err("Too many preview redirects.".to_string())
    }

    pub async fn image(&self, value: &str, cancelled: Cancelled<'_>) -> Option<PreviewImage> {
        let deadline = self.capped_timeout(6000);
        let operation = async {
            let (first, first_url) = self
                .fetch_public(
                    value,
                    3 * 1024 * 1024,
                    true,
                    Purpose::Preview,
                    deadline,
                    cancelled,
                )
                .await
                .ok()?;
            let content_type = first
                .headers
                .get("content-type")
                .cloned()
                .unwrap_or_default();
            if content_type.to_ascii_lowercase().starts_with("image/") {
                let mime_type = raster_image_type(&first.body)?;
                return Some(PreviewImage {
                    bytes: first.body,
                    mime_type: mime_type.to_string(),
                });
            }
            if !is_html_content_type(&content_type) {
                return None;
            }
            let head_len = first.body.len().min(512 * 1024);
            let html = String::from_utf8_lossy(&first.body[..head_len]).into_owned();
            let href = page_image(&html)?;
            if href.to_ascii_lowercase().starts_with("data:") {
                return None;
            }
            let lower = href.to_ascii_lowercase();
            let path_end = lower.find(['?', '#']).unwrap_or(lower.len());
            if lower[..path_end].ends_with(".svg") || lower[..path_end].ends_with(".svgz") {
                return None;
            }
            let resolved = Url::parse(&first_url).ok()?.join(&href).ok()?;
            let (image, _) = self
                .fetch_public(
                    resolved.as_str(),
                    3 * 1024 * 1024,
                    false,
                    Purpose::Preview,
                    deadline,
                    cancelled,
                )
                .await
                .ok()?;
            let mime_type = raster_image_type(&image.body)?;
            Some(PreviewImage {
                bytes: image.body,
                mime_type: mime_type.to_string(),
            })
        };
        tokio::time::timeout(deadline, operation)
            .await
            .unwrap_or_default()
    }

    /// Fetch a text file for skill import (upstream
    /// `LinkPreviewProvider.text`, 68e0f988): pinned download
    /// capped at 256 KiB, HTML answers refused, strict UTF-8.
    /// Errors name the concrete cause for the owner.
    pub async fn text(&self, value: &str, cancelled: Cancelled<'_>) -> Result<String, String> {
        const MAX_TEXT_BYTES: usize = 256 * 1024;
        let deadline = self.capped_timeout(10_000);
        let operation = async {
            let mut current = value.to_string();
            for _redirects in 0..=3 {
                if cancelled() {
                    return Err("Preview timed out.".to_string());
                }
                let safe = icon_url(&current)
                    .ok_or_else(|| "Preview destination is not supported.".to_string())?;
                let (url, address) = public_url(&safe, self.resolver.as_ref()).await?;
                let result = fetch_pinned(
                    &url,
                    &address,
                    MAX_TEXT_BYTES,
                    false,
                    Purpose::Download,
                    deadline,
                )
                .await
                .map_err(|error| {
                    if error.contains("too large") {
                        format!("The response is larger than {} KB.", MAX_TEXT_BYTES / 1024)
                    } else {
                        error
                    }
                })?;
                if cancelled() {
                    return Err("Preview timed out.".to_string());
                }
                if is_redirect(result.status) {
                    let Some(location) = result.headers.get("location") else {
                        return Err("Preview redirect is not supported.".to_string());
                    };
                    current = url
                        .join(location)
                        .map_err(|_| "Preview redirect is not supported.".to_string())?
                        .to_string();
                    continue;
                }
                if result.status != 200 {
                    return Err(format!("The site answered with status {}.", result.status));
                }
                if result.body.len() > MAX_TEXT_BYTES {
                    return Err(format!(
                        "The response is larger than {} KB.",
                        MAX_TEXT_BYTES / 1024
                    ));
                }
                let encoding_ok = result
                    .headers
                    .get("content-encoding")
                    .is_none_or(|value| value == "identity");
                if !encoding_ok {
                    return Err("The response is compressed, which is not supported.".to_string());
                }
                let content_type = result
                    .headers
                    .get("content-type")
                    .cloned()
                    .unwrap_or_default();
                if is_html_content_type(&content_type) {
                    return Err("The link returned a web page, not a text file.".to_string());
                }
                return String::from_utf8(result.body)
                    .map_err(|_| "The response is not valid UTF-8.".to_string());
            }
            Err("Too many preview redirects.".to_string())
        };
        match tokio::time::timeout(deadline, operation).await {
            Ok(result) => result,
            Err(_) => Err("Preview timed out.".to_string()),
        }
    }

    pub async fn map_tile(
        &self,
        zoom: u32,
        x: i64,
        y: i64,
        cancelled: Cancelled<'_>,
    ) -> Option<PreviewImage> {
        if cancelled() {
            return None;
        }
        let modulus = 1i64 << zoom.min(31);
        let wrapped = ((x % modulus) + modulus) % modulus;
        let key = format!("{zoom}/{wrapped}/{y}");
        {
            let tiles = self.tiles.lock().expect("tile cache lock");
            if let Some((expires, value)) = tiles.entries.get(&key)
                && *expires > Instant::now()
            {
                return value
                    .as_ref()
                    .filter(|_| !cancelled())
                    .map(|image| (**image).clone());
            }
        }
        let deadline = self.capped_timeout(6000);
        let fetched = async {
            let url = format!("https://tile.openstreetmap.org/{key}.png");
            let (tile, _) = self
                .fetch_public(
                    &url,
                    512 * 1024,
                    false,
                    Purpose::Preview,
                    deadline,
                    cancelled,
                )
                .await
                .ok()?;
            let mime_type = raster_image_type(&tile.body)?;
            Some(PreviewImage {
                bytes: tile.body,
                mime_type: mime_type.to_string(),
            })
        };
        let value = tokio::time::timeout(deadline, fetched)
            .await
            .unwrap_or_default();
        let shared = value.as_ref().map(|image| Arc::new(image.clone()));
        {
            let mut tiles = self.tiles.lock().expect("tile cache lock");
            tiles.entries.insert(
                key.clone(),
                (Instant::now() + Duration::from_secs(7 * 86_400), shared),
            );
            tiles.order.push_back(key);
            while tiles.entries.len() > 256 {
                let Some(oldest) = tiles.order.pop_front() else {
                    break;
                };
                tiles.entries.remove(&oldest);
            }
        }
        if cancelled() {
            return None;
        }
        value
    }

    pub async fn icon(&self, origin: &str) -> Option<SiteIcon> {
        let deadline = self.capped_timeout(8000);
        let no_cancel = &|| false;
        let operation = async {
            let favicon_url = Url::parse(origin).ok()?.join("/favicon.ico").ok()?;
            if let Ok((favicon, _)) = self
                .fetch_public(
                    favicon_url.as_str(),
                    128 * 1024,
                    false,
                    Purpose::Icon,
                    deadline,
                    no_cancel,
                )
                .await
                && let Some(icon) = icon_from(&favicon)
            {
                return Some(icon);
            }
            let root = Url::parse(origin).ok()?.join("/").ok()?.to_string();
            let (page, page_url) = self
                .fetch_public(&root, 256 * 1024, true, Purpose::Icon, deadline, no_cancel)
                .await
                .ok()?;
            let content_type = page
                .headers
                .get("content-type")
                .cloned()
                .unwrap_or_default();
            if !is_html_content_type(&content_type) {
                return None;
            }
            let html = String::from_utf8_lossy(&page.body).into_owned();
            let base = Url::parse(&page_url).ok()?;
            for href in icon_links(&html) {
                let Ok(resolved) = base.join(&href) else {
                    continue;
                };
                if let Ok((result, _)) = self
                    .fetch_public(
                        resolved.as_str(),
                        128 * 1024,
                        false,
                        Purpose::Icon,
                        deadline,
                        no_cancel,
                    )
                    .await
                    && let Some(icon) = icon_from(&result)
                {
                    return Some(icon);
                }
            }
            None
        };
        tokio::time::timeout(deadline, operation)
            .await
            .unwrap_or_default()
    }
}

fn icon_from(response: &PublicResponse) -> Option<SiteIcon> {
    let mime_type = if ico_image(&response.body) {
        "image/x-icon"
    } else {
        raster_image_type(&response.body)?
    };
    Some(SiteIcon {
        bytes: response.body.clone(),
        mime_type: mime_type.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct FixedResolver(Vec<(String, u16)>);

    #[async_trait]
    impl AddressResolver for FixedResolver {
        async fn resolve(&self, _host: &str) -> Result<Vec<(String, u16)>, String> {
            Ok(self.0.clone())
        }
    }

    #[test]
    fn ipv4_classification_matches_upstream_table() {
        for private in [
            "10.0.0.1",
            "172.16.0.5",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.1.1",
            "100.64.0.1",
            "100.127.0.1",
            "127.0.0.1",
            "0.0.0.0",
            "224.0.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
        ] {
            assert!(!is_public_ipv4_address(private), "{private}");
        }
        for public in ["8.8.8.8", "172.32.0.1", "100.128.0.1", "1.1.1.1"] {
            assert!(is_public_ipv4_address(public), "{public}");
        }
        assert!(!is_public_ipv4_address("999.1.1.1"));
        assert!(!is_public_ipv4_address("1.2.3"));
    }

    #[test]
    fn ipv6_classification_covers_nat64_and_reserved() {
        assert!(is_public_address("2606:4700:4700::1111"));
        assert!(!is_public_address("::1"));
        assert!(!is_public_address("fe80::1"));
        assert!(!is_public_address("2001:db8::1"));
        assert!(!is_public_address("2002:0808:0808::1"));
        assert!(is_public_address("64:ff9b::808:808"));
        assert!(!is_public_address("64:ff9b::a00:1"));
        assert!(!is_public_address("not-an-ip"));
    }

    #[test]
    fn icon_urls_require_https_and_dotted_host() {
        assert!(icon_url("https://example.com/favicon.ico").is_some());
        assert!(icon_url("https://example.com:8443/x").is_some());
        assert!(icon_url("http://example.com/x").is_none());
        assert!(icon_url("https://localhost/x").is_none());
        // Upstream /\.[^.]/.test also accepts a trailing-dot host name.
        assert!(icon_url("https://example.com./x").is_some());
    }

    #[tokio::test]
    async fn private_dns_answers_are_blocked() {
        let resolver = FixedResolver(vec![("10.0.0.5".to_string(), 4)]);
        let err = public_url("https://example.com/", &resolver)
            .await
            .unwrap_err();
        assert_eq!(err, "Private network destinations are blocked.");
        let mixed = FixedResolver(vec![
            ("8.8.8.8".to_string(), 4),
            ("192.168.0.1".to_string(), 4),
        ]);
        assert!(public_url("https://example.com/", &mixed).await.is_err());
        let good = FixedResolver(vec![
            ("2606:4700:4700::1111".to_string(), 6),
            ("8.8.8.8".to_string(), 4),
        ]);
        let (_, address) = public_url("https://example.com/", &good).await.unwrap();
        assert_eq!(address, "8.8.8.8");
    }

    const PNG_1X1: [u8; 67] = [
        137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 6,
        0, 0, 0, 31, 21, 196, 137, 0, 0, 0, 10, 73, 68, 65, 84, 120, 156, 99, 0, 1, 0, 0, 5, 0, 1,
        13, 10, 45, 180, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
    ];

    #[test]
    fn raster_sniffing_accepts_valid_png_rejects_corruption() {
        assert_eq!(raster_image_type(&PNG_1X1), Some("image/png"));
        let mut corrupt = PNG_1X1;
        corrupt[20] ^= 0xff;
        assert_eq!(raster_image_type(&corrupt), None);
        assert_eq!(raster_image_type(b"not an image at all........"), None);
    }

    #[test]
    fn head_scanning_extracts_icons_and_og_image() {
        let html = "<html><head><link rel=\"icon\" href=\"/favicon.png\">\
            <link rel=\"apple-touch-icon\" href=\"https://cdn.example.com/a.png\" type=\"image/png\">\
            <link rel=\"icon\" href=\"/skip.svg\">\
            <meta property=\"og:image\" content=\"https://img.example.com/p.png\">\
            <meta property=\"og:image:secure_url\" content=\"https://img.example.com/s.png\">\
            </head><body><link rel=\"icon\" href=\"/late.png\"></body></html>";
        assert_eq!(
            icon_links(html),
            vec![
                "/favicon.png".to_string(),
                "https://cdn.example.com/a.png".to_string()
            ]
        );
        assert_eq!(page_image(html).unwrap(), "https://img.example.com/s.png");
    }

    #[tokio::test]
    async fn pinned_fetch_reads_mock_server_and_caps_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let port = address.port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 4096];
                    let _ = socket.read(&mut buffer).await;
                    let body = b"<html><head><title>x</title></head><body>hello</body></html>";
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.write_all(body).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        let url = Url::parse(&format!("http://127.0.0.1:{port}/")).unwrap();
        let fetched = fetch_pinned(
            &url,
            "127.0.0.1",
            1024 * 1024,
            true,
            Purpose::Preview,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(fetched.status, 200);
        assert!(fetched.body.starts_with(b"<html>"));
        let capped = fetch_pinned(
            &url,
            "127.0.0.1",
            10,
            false,
            Purpose::Preview,
            Duration::from_secs(5),
        )
        .await;
        assert!(capped.is_err());
    }

    #[tokio::test]
    async fn pinned_download_bypasses_system_proxy() {
        const CHILD: &str = "NOD_TEST_PINNED_DOWNLOAD_CHILD";
        if std::env::var_os(CHILD).is_none() {
            // Keep proxy configuration local to this test process.
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "public_web::tests::pinned_download_bypasses_system_proxy",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env("HTTP_PROXY", "http://127.0.0.1:0")
                .env("http_proxy", "http://127.0.0.1:0")
                .env("NO_PROXY", "")
                .env("no_proxy", "")
                .env_remove("REQUEST_METHOD")
                .output()
                .unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
            return;
        }

        let (port, server) = canned_server(vec![canned_response(
            "200 OK",
            "Content-Length: 2\r\n",
            b"ok",
        )])
        .await;
        let url = Url::parse(&format!("http://pinned-download.invalid:{port}/")).unwrap();
        let response = fetch_pinned(
            &url,
            "127.0.0.1",
            1024,
            false,
            Purpose::Download,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(response.body.as_slice(), b"ok");
        server.abort();
    }

    /// Serves each canned response to a successive connection on a
    /// loopback port. Skill-import refusals are pinned at the seams
    /// `text()` delegates to (the `icon_url`/`public_url` guards it
    /// runs per hop and `fetch_pinned` with its download arguments),
    /// because `text()` itself only fetches HTTPS from public
    /// addresses on port 443, which a loopback mock cannot serve.
    async fn canned_server(responses: Vec<Vec<u8>>) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            let mut responses = responses.into_iter();
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let Some(response) = responses.next() else {
                    break;
                };
                let mut buffer = vec![0u8; 4096];
                let _ = socket.read(&mut buffer).await;
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        (port, handle)
    }

    fn canned_response(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
        let mut out =
            format!("HTTP/1.1 {status}\r\n{headers}Connection: close\r\n\r\n").into_bytes();
        out.extend_from_slice(body);
        out
    }

    /// The exact `fetch_pinned` arguments `text()` passes for a
    /// skill import: 256 KiB cap, no head-metadata mode, download.
    async fn fetch_skill_text(port: u16) -> Result<PublicResponse, String> {
        let url = Url::parse(&format!("http://127.0.0.1:{port}/SKILL.md")).unwrap();
        fetch_pinned(
            &url,
            "127.0.0.1",
            256 * 1024,
            false,
            Purpose::Download,
            Duration::from_secs(5),
        )
        .await
    }

    #[tokio::test]
    async fn skill_import_text_refuses_non_https_and_undotted_destinations() {
        let preview = PublicLinkPreview::new(
            Some(Arc::new(FixedResolver(vec![("8.8.8.8".to_string(), 4)]))),
            None,
        );
        let no_cancel = &|| false;
        for url in [
            "http://example.com/SKILL.md",
            "ftp://example.com/SKILL.md",
            "https://localhost/SKILL.md",
        ] {
            let err = preview.text(url, no_cancel).await.unwrap_err();
            assert_eq!(err, "Preview destination is not supported.", "{url}");
        }
    }

    #[tokio::test]
    async fn skill_import_text_refuses_bad_ports_credentials_and_private_dns() {
        let public = PublicLinkPreview::new(
            Some(Arc::new(FixedResolver(vec![("8.8.8.8".to_string(), 4)]))),
            None,
        );
        let no_cancel = &|| false;
        for url in [
            "https://example.com:8443/SKILL.md",
            "https://user:pass@example.com/SKILL.md",
        ] {
            let err = public.text(url, no_cancel).await.unwrap_err();
            assert_eq!(
                err, "Only public HTTP and HTTPS destinations on ports 80 or 443 are permitted.",
                "{url}"
            );
        }
        // Any private answer poisons the whole set (per-hop guard).
        for answers in [
            vec![("10.0.0.5".to_string(), 4)],
            vec![("8.8.8.8".to_string(), 4), ("192.168.0.1".to_string(), 4)],
        ] {
            let preview = PublicLinkPreview::new(Some(Arc::new(FixedResolver(answers))), None);
            let err = preview
                .text("https://example.com/SKILL.md", no_cancel)
                .await
                .unwrap_err();
            assert_eq!(err, "Private network destinations are blocked.");
        }
    }

    #[tokio::test]
    async fn skill_import_text_checks_cancellation_before_destination_guards() {
        let preview = PublicLinkPreview::new(
            Some(Arc::new(FixedResolver(vec![("8.8.8.8".to_string(), 4)]))),
            None,
        );
        let cancelled = &|| true;
        for url in [
            "https://example.com/SKILL.md",
            "http://example.com/SKILL.md",
        ] {
            let err = preview.text(url, cancelled).await.unwrap_err();
            assert_eq!(err, "Preview timed out.", "{url}");
        }
    }

    #[tokio::test]
    async fn skill_import_fetch_enforces_the_256kib_download_cap() {
        const MAX: usize = 256 * 1024;
        // Exactly at the cap (declared length) is accepted.
        let (port, handle) = canned_server(vec![canned_response(
            "200 OK",
            &format!("Content-Type: text/plain\r\nContent-Length: {MAX}\r\n"),
            &vec![b'a'; MAX],
        )])
        .await;
        let fetched = fetch_skill_text(port).await.unwrap();
        assert_eq!(fetched.status, 200);
        assert_eq!(fetched.body.len(), MAX);
        handle.abort();

        // One byte over, streamed without a declared length, hits the
        // streaming cap. `text()` remaps this exact message to
        // "The response is larger than 256 KB.".
        let (port, handle) = canned_server(vec![canned_response(
            "200 OK",
            "Content-Type: text/plain\r\n",
            &vec![b'a'; MAX + 1],
        )])
        .await;
        let err = fetch_skill_text(port).await.unwrap_err();
        assert_eq!(err, "Preview response is too large.");
        handle.abort();

        // One byte over with a declared length is refused from the
        // header alone, with the generic message (not "too large").
        let (port, handle) = canned_server(vec![canned_response(
            "200 OK",
            &format!(
                "Content-Type: text/plain\r\nContent-Length: {}\r\n",
                MAX + 1
            ),
            b"short",
        )])
        .await;
        let err = fetch_skill_text(port).await.unwrap_err();
        assert_eq!(err, "Preview response is not supported.");
        handle.abort();
    }

    #[tokio::test]
    async fn skill_import_fetch_refuses_compressed_bodies() {
        // `fetch_pinned` refuses any non-identity content coding
        // before the body is read; `text()` relies on this (its own
        // compressed-response check is the second layer).
        let (port, handle) = canned_server(vec![
            canned_response(
                "200 OK",
                "Content-Type: text/plain\r\nContent-Encoding: gzip\r\n",
                b"not really gzipped",
            ),
            canned_response(
                "200 OK",
                "Content-Type: text/plain\r\nContent-Encoding: br\r\n",
                b"not really brotli",
            ),
            canned_response(
                "200 OK",
                "Content-Type: text/plain\r\nContent-Encoding: identity\r\n",
                b"plain skill text",
            ),
        ])
        .await;
        for _ in 0..2 {
            let err = fetch_skill_text(port).await.unwrap_err();
            assert_eq!(err, "Preview response is not supported.");
        }
        let fetched = fetch_skill_text(port).await.unwrap();
        assert_eq!(fetched.body, b"plain skill text");
        handle.abort();
    }

    #[test]
    fn skill_import_html_detection_gates_the_text_refusal() {
        // `text()` refuses the body when this predicate holds for the
        // response content type; pin its exact matching rules.
        for html in [
            "text/html",
            "text/html; charset=utf-8",
            "text/html;charset=UTF-8",
            "TEXT/HTML",
            "application/xhtml+xml",
            "application/xhtml+xml; charset=utf-8",
        ] {
            assert!(is_html_content_type(html), "{html}");
        }
        for text in [
            "",
            "text/plain",
            "text/plain; charset=utf-8",
            "text/markdown",
            "application/json",
            "application/octet-stream",
        ] {
            assert!(!is_html_content_type(text), "{text}");
        }
    }

    #[tokio::test]
    async fn skill_import_fetch_redirect_short_circuits_and_passes_status_through() {
        // Redirects return immediately (empty body, location kept)
        // before size/encoding checks, so `text()` can re-run its
        // destination guards on the next hop; other statuses pass
        // through for `text()` to refuse.
        let (port, handle) = canned_server(vec![
            canned_response(
                "302 Found",
                "Location: https://example.com/SKILL.md\r\nContent-Encoding: gzip\r\n",
                b"ignored redirect body",
            ),
            canned_response(
                "404 Not Found",
                "Content-Type: text/plain\r\nContent-Length: 4\r\n",
                b"nope",
            ),
        ])
        .await;
        let redirect = fetch_skill_text(port).await.unwrap();
        assert_eq!(redirect.status, 302);
        assert!(redirect.body.is_empty());
        assert_eq!(
            redirect.headers.get("location").map(String::as_str),
            Some("https://example.com/SKILL.md")
        );
        let missing = fetch_skill_text(port).await.unwrap();
        assert_eq!(missing.status, 404);
        assert_eq!(missing.body, b"nope");
        handle.abort();
    }

    #[tokio::test]
    async fn skill_import_fetch_returns_raw_bytes_for_the_text_utf8_gate() {
        // The pinned fetch is byte-oriented; `text()` applies the
        // strict UTF-8 refusal afterwards. Invalid bytes must reach
        // that gate unchanged, never lossy-decoded on the way.
        let raw = [0xff, 0xfe, b'a'];
        let (port, handle) = canned_server(vec![canned_response(
            "200 OK",
            "Content-Type: text/plain\r\nContent-Length: 3\r\n",
            &raw,
        )])
        .await;
        let fetched = fetch_skill_text(port).await.unwrap();
        assert_eq!(fetched.body, raw);
        handle.abort();
    }
}
