//! Allocate an independent device identity for browser authorization.

use aes::cipher::{block_padding::Pkcs7, BlockEncryptMut, KeyIvInit};
use rand::RngCore;
use serde_json::json;
use sha2::{Digest, Sha512};
use std::io::Write;

const PUBLIC_SALT: [u8; 64] = [
    77, 212, 194, 230, 184, 49, 98, 9, 14, 82, 179, 199, 166, 115, 59, 164, 28, 178, 70, 43, 130,
    154, 181, 138, 25, 107, 57, 219, 87, 23, 117, 36, 244, 155, 175, 127, 8, 232, 214, 141, 38,
    167, 46, 55, 193, 169, 90, 47, 31, 5, 165, 24, 146, 174, 242, 148, 151, 50, 182, 42, 56, 170,
    221, 88,
];

fn encode(value: &serde_json::Value) -> Result<Vec<u8>, String> {
    let json = serde_json::to_vec(value).map_err(|_| "trae_device_registration_invalid")?;
    let mut compressor = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    compressor
        .write_all(&json)
        .map_err(|_| "trae_device_registration_invalid")?;
    let compressed = compressor
        .finish()
        .map_err(|_| "trae_device_registration_invalid")?;
    let mut seed = [0u8; 32];
    rand::rngs::OsRng
        .try_fill_bytes(&mut seed)
        .map_err(|_| "trae_login_random_failed")?;
    let mut material = Sha512::new();
    material.update(Sha512::digest(seed));
    material.update(PUBLIC_SALT);
    let material = material.finalize();
    let mut plain = Sha512::digest(&compressed).to_vec();
    plain.extend_from_slice(&compressed);
    let cipher = cbc::Encryptor::<aes::Aes128>::new_from_slices(&material[..16], &material[16..32])
        .map_err(|_| "trae_device_registration_invalid")?
        .encrypt_padded_vec_mut::<Pkcs7>(&plain);
    let mut body = vec![116, 99, 5, 16, 0, 0];
    body.extend_from_slice(&seed);
    body.extend_from_slice(&cipher);
    Ok(body)
}

#[cfg(target_os = "windows")]
fn windows_os_version() -> String {
    #[repr(C)]
    struct OsVersionInfoW {
        size: u32,
        major: u32,
        minor: u32,
        build: u32,
        platform_id: u32,
        csd_version: [u16; 128],
    }
    #[link(name = "ntdll")]
    extern "system" {
        fn RtlGetVersion(info: *mut OsVersionInfoW) -> i32;
    }
    let mut info = OsVersionInfoW {
        size: std::mem::size_of::<OsVersionInfoW>() as u32,
        major: 0,
        minor: 0,
        build: 0,
        platform_id: 0,
        csd_version: [0; 128],
    };
    // SAFETY: `info` is a stack-allocated, properly sized `OSVERSIONINFOW` struct.
    if unsafe { RtlGetVersion(&mut info) } == 0 && info.major > 0 {
        return format!("{}.{}.{}", info.major, info.minor, info.build);
    }
    String::new()
}

pub(super) fn os_version() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Ok(text) =
            std::fs::read_to_string("/System/Library/CoreServices/SystemVersion.plist")
        {
            if let Some((_, value)) = text.split_once("<key>ProductVersion</key>") {
                if let Some((_, value)) = value.split_once("<string>") {
                    if let Some((version, _)) = value.split_once("</string>") {
                        if !version.is_empty()
                            && version.len() <= 64
                            && version
                                .bytes()
                                .all(|byte| byte.is_ascii_digit() || byte == b'.')
                        {
                            return version.into();
                        }
                    }
                }
            }
        }
        String::new()
    }
    #[cfg(target_os = "windows")]
    {
        windows_os_version()
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        String::new()
    }
}

struct Hardware {
    uuid: String,
    mac: String,
    product: String,
    sku: String,
    serial: String,
}

#[cfg(any(target_os = "macos", test))]
fn registry_property(registry: &str, key: &str) -> Option<String> {
    let prefix = format!("\"{key}\" = ");
    let value = registry
        .lines()
        .find_map(|line| line.trim().strip_prefix(&prefix))?;
    if let Some(value) = value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .or_else(|| {
            value
                .strip_prefix("<\"")
                .and_then(|value| value.strip_suffix("\">"))
        })
    {
        return Some(value.to_owned());
    }
    let hex = value.strip_prefix('<')?.strip_suffix('>')?;
    if hex.len() > 8192 || hex.len() % 2 != 0 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let decoded = (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).ok())
        .collect::<Option<Vec<_>>>()?;
    String::from_utf8(decoded)
        .ok()
        .map(|value| value.trim_end_matches('\0').to_owned())
}

#[cfg(any(target_os = "macos", test))]
fn parse_hardware(registry: &str, interfaces: &str, product: &str) -> Result<Hardware, String> {
    let uuid =
        registry_property(registry, "IOPlatformUUID").ok_or("trae_device_identity_unavailable")?;
    if uuid.len() > 64
        || uuid.is_empty()
        || !uuid
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    {
        return Err("trae_device_identity_unavailable".into());
    }
    let mac = interfaces
        .lines()
        .find_map(|line| line.trim().strip_prefix("ether "))
        .and_then(|value| value.split_whitespace().next())
        .ok_or("trae_device_identity_unavailable")?;
    if mac.split(':').count() != 6
        || mac
            .split(':')
            .any(|value| value.len() != 2 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err("trae_device_identity_unavailable".into());
    }
    let product = product.trim();
    if product.is_empty() || product.len() > 256 || product.chars().any(char::is_control) {
        return Err("trae_device_identity_unavailable".into());
    }
    let sku = registry_property(registry, "board-id").unwrap_or_default();
    if sku.len() > 256 || sku.chars().any(char::is_control) {
        return Err("trae_device_identity_unavailable".into());
    }
    Ok(Hardware {
        uuid,
        mac: mac.to_owned(),
        product: product.to_owned(),
        sku,
        serial: String::new(),
    })
}

#[cfg(any(target_os = "windows", test))]
const FALLBACK_MAC: &str = "02:00:00:00:00:00";

#[cfg(any(target_os = "windows", test))]
fn valid_windows_uuid(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    let hex_only: String = upper.chars().filter(|ch| *ch != '-').collect();
    if hex_only.is_empty()
        || hex_only.bytes().all(|byte| byte == b'0')
        || hex_only.bytes().all(|byte| byte == b'F')
    {
        return None;
    }
    Some(upper)
}

#[cfg(any(target_os = "windows", test))]
fn valid_windows_mac(raw: &str) -> Option<String> {
    let normalized = raw.trim().replace('-', ":").to_ascii_lowercase();
    if matches!(
        normalized.as_str(),
        "00:00:00:00:00:00" | "ff:ff:ff:ff:ff:ff" | "ac:de:48:00:11:22"
    ) {
        return None;
    }
    if normalized.split(':').count() != 6
        || normalized
            .split(':')
            .any(|part| part.len() != 2 || !part.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return None;
    }
    Some(normalized)
}

#[cfg(any(target_os = "windows", test))]
fn sanitize_windows_disk_serial(serial: Option<&str>, pnp: Option<&str>) -> String {
    if let Some(raw) = serial {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed.len() <= 256 && !trimmed.chars().any(char::is_control) {
            return trimmed.to_owned();
        }
        if trimmed.chars().any(char::is_control) {
            if let Some(segment) = pnp.and_then(|value| value.trim().split('\\').nth(2)) {
                let parts: Vec<&str> = segment.split('&').collect();
                if parts.len() == 2 && parts[1] == "0" {
                    let candidate = parts[0].trim();
                    if !candidate.is_empty()
                        && candidate.len() <= 256
                        && !candidate.chars().any(char::is_control)
                    {
                        return candidate.to_owned();
                    }
                }
            }
        }
    }
    String::new()
}

#[cfg(any(target_os = "windows", test))]
fn select_windows_disk_serial(value: Option<&serde_json::Value>) -> String {
    let items: Vec<&serde_json::Value> = match value {
        Some(serde_json::Value::Array(list)) => list.iter().collect(),
        Some(item @ serde_json::Value::Object(_)) => vec![item],
        _ => return String::new(),
    };
    let mut disks: Vec<(&str, String)> = items
        .into_iter()
        .filter_map(|item| {
            let device = item
                .get("device")
                .and_then(serde_json::Value::as_str)?
                .trim();
            if device.is_empty() {
                return None;
            }
            let serial = sanitize_windows_disk_serial(
                item.get("serial").and_then(serde_json::Value::as_str),
                item.get("pnp").and_then(serde_json::Value::as_str),
            );
            Some((device, serial))
        })
        .collect();
    if disks.is_empty() {
        return String::new();
    }
    if let Some((_, serial)) = disks
        .iter()
        .find(|(device, _)| device.eq_ignore_ascii_case(r"\\.\PHYSICALDRIVE0"))
    {
        return serial.clone();
    }
    let mut physical: Vec<(u32, &str)> = disks
        .iter()
        .filter_map(|(device, serial)| {
            let lower = device.to_ascii_lowercase();
            let index = lower
                .strip_prefix(r"\\.\physicaldrive")?
                .parse::<u32>()
                .ok()?;
            Some((index, serial.as_str()))
        })
        .collect();
    if !physical.is_empty() {
        physical.sort_by_key(|(index, _)| *index);
        return physical[0].1.to_owned();
    }
    disks.sort_by(|(left, _), (right, _)| left.cmp(right));
    disks[0].1.clone()
}

#[cfg(any(target_os = "windows", test))]
fn parse_windows_hardware(json_text: &str) -> Result<Hardware, String> {
    let cleaned = json_text.trim().trim_start_matches('\u{feff}');
    let value: serde_json::Value =
        serde_json::from_str(cleaned).map_err(|_| "trae_device_identity_unavailable")?;
    let uuid = value
        .get("uuid")
        .and_then(serde_json::Value::as_str)
        .and_then(valid_windows_uuid)
        .or_else(|| {
            value
                .get("machineGuid")
                .and_then(serde_json::Value::as_str)
                .and_then(valid_windows_uuid)
        })
        .ok_or("trae_device_identity_unavailable")?;
    let product = value
        .get("model")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|model| {
            !model.is_empty() && model.len() <= 256 && !model.chars().any(char::is_control)
        })
        .map(|model| model.replacen(' ', "_", 1))
        .unwrap_or_else(|| "Computer".into());
    let mac = value
        .get("regMac")
        .and_then(serde_json::Value::as_str)
        .and_then(valid_windows_mac)
        .or_else(|| match value.get("macs") {
            Some(serde_json::Value::Array(list)) => list
                .iter()
                .filter_map(serde_json::Value::as_str)
                .find_map(valid_windows_mac),
            Some(serde_json::Value::String(single)) => valid_windows_mac(single),
            _ => None,
        })
        .unwrap_or_else(|| FALLBACK_MAC.to_owned());
    let serial = select_windows_disk_serial(value.get("disks"));
    Ok(Hardware {
        uuid,
        mac,
        product,
        sku: String::new(),
        serial,
    })
}

#[cfg(any(target_os = "windows", test))]
fn parse_windows_machine_guid(reg_output: &str) -> Result<Hardware, String> {
    let uuid = reg_output
        .lines()
        .find_map(|line| {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if tokens.len() >= 3 && tokens[0].eq_ignore_ascii_case("MachineGuid") {
                valid_windows_uuid(tokens[2])
            } else {
                None
            }
        })
        .ok_or("trae_device_identity_unavailable")?;
    Ok(Hardware {
        uuid,
        mac: FALLBACK_MAC.to_owned(),
        product: "Computer".to_owned(),
        sku: String::new(),
        serial: String::new(),
    })
}

#[cfg(target_os = "windows")]
const WINDOWS_HARDWARE_SCRIPT: &str = concat!(
    "[Console]::OutputEncoding=[System.Text.Encoding]::UTF8;",
    "$ErrorActionPreference='SilentlyContinue';",
    "$csp=Get-CimInstance -ClassName Win32_ComputerSystemProduct | Select-Object -First 1 UUID,Name;",
    "$mg=(Get-ItemProperty -Path 'HKLM:\\SOFTWARE\\Microsoft\\Cryptography' -Name MachineGuid).MachineGuid;",
    "$disks=@(Get-CimInstance -ClassName Win32_DiskDrive | ForEach-Object { [pscustomobject]@{ device=$_.DeviceID; serial=$_.SerialNumber; pnp=$_.PNPDeviceID } });",
    "$regMac=$null;",
    "$regBytes=(Get-ItemProperty -Path 'HKCU:\\SOFTWARE\\DeviceInfo\\MacAddr' -Name mac).mac;",
    "if ($regBytes -is [byte[]]) { $regMac=[System.Text.Encoding]::UTF8.GetString($regBytes) };",
    "$macs=@([System.Net.NetworkInformation.NetworkInterface]::GetAllNetworkInterfaces() | Where-Object { $_.NetworkInterfaceType -ne 'Loopback' -and $_.NetworkInterfaceType -ne 'Tunnel' } | ForEach-Object { $b=$_.GetPhysicalAddress().GetAddressBytes(); if ($b -and $b.Length -eq 6) { ($b | ForEach-Object { $_.ToString('x2') }) -join ':' } });",
    "[pscustomobject]@{ uuid=$csp.UUID; machineGuid=$mg; model=$csp.Name; disks=$disks; regMac=$regMac; macs=$macs } | ConvertTo-Json -Compress -Depth 4"
);

#[cfg(any(target_os = "macos", target_os = "windows"))]
async fn hardware_command(
    program: &str,
    args: &[&str],
    timeout_secs: u64,
) -> Result<String, String> {
    let mut command = tokio::process::Command::new(program);
    command.args(args).kill_on_drop(true);
    #[cfg(target_os = "windows")]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs),
        command.output(),
    )
    .await
    .map_err(|_| "trae_device_identity_unavailable")?
    .map_err(|_| "trae_device_identity_unavailable")?;
    if !output.status.success() || output.stdout.len() > 256 * 1024 {
        return Err("trae_device_identity_unavailable".into());
    }
    String::from_utf8(output.stdout).map_err(|_| "trae_device_identity_unavailable".into())
}

#[cfg(target_os = "windows")]
fn windows_system_binary(relative: &str, fallback: &str) -> String {
    if let Some(root) = std::env::var_os("SystemRoot") {
        let candidate = std::path::PathBuf::from(root).join(relative);
        if candidate.is_file() {
            return candidate.to_string_lossy().into_owned();
        }
    }
    fallback.to_owned()
}

async fn hardware() -> Result<Hardware, String> {
    #[cfg(target_os = "macos")]
    {
        let registry = hardware_command(
            "/usr/sbin/ioreg",
            &["-rd1", "-c", "IOPlatformExpertDevice"],
            3,
        )
        .await?;
        let interfaces = hardware_command("/sbin/ifconfig", &["en0"], 3).await?;
        let product = hardware_command("/usr/sbin/sysctl", &["-n", "hw.product"], 3).await?;
        parse_hardware(&registry, &interfaces, &product)
    }
    #[cfg(target_os = "windows")]
    {
        let powershell = windows_system_binary(
            r"System32\WindowsPowerShell\v1.0\powershell.exe",
            "powershell.exe",
        );
        if let Ok(output) = hardware_command(
            &powershell,
            &[
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-Command",
                WINDOWS_HARDWARE_SCRIPT,
            ],
            10,
        )
        .await
        {
            if let Ok(hardware) = parse_windows_hardware(&output) {
                return Ok(hardware);
            }
        }
        let reg = windows_system_binary(r"System32\reg.exe", "reg.exe");
        let output = hardware_command(
            &reg,
            &[
                "query",
                r"HKLM\SOFTWARE\Microsoft\Cryptography",
                "/v",
                "MachineGuid",
            ],
            3,
        )
        .await?;
        parse_windows_machine_guid(&output)
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        Err("trae_device_platform_unsupported".into())
    }
}

fn build_register_request(
    base: &str,
    target_os: &str,
    version: &str,
    hardware: &Hardware,
    gen_time_ms: i64,
    tz_offset: i32,
    tz_name: &str,
) -> Result<(url::Url, serde_json::Value), String> {
    let (os_name, device_platform, is_macos) = match target_os {
        "macos" => ("MacOS", "MacOS", true),
        "windows" => ("Windows", "PC", false),
        _ => return Err("trae_device_platform_unsupported".into()),
    };
    let mut url = url::Url::parse(&format!("{base}/service/2/desktop/device_register/"))
        .map_err(|_| "trae_device_registration_invalid")?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs.extend_pairs([
            ("aid", "787976"),
            ("channel", "stable"),
            ("os", os_name),
            ("os_version", version),
            ("device_platform", device_platform),
            ("version_code", "3.4.7"),
        ]);
        if is_macos {
            pairs.extend_pairs([("macos_uuid", hardware.uuid.as_str()), ("macos_serial", "")]);
        } else {
            pairs.extend_pairs([
                ("pc_uuid", hardware.uuid.as_str()),
                ("pc_serial", hardware.serial.as_str()),
            ]);
        }
    }
    let mut header = json!({
        "device_id": 0,
        "install_id": 0,
        "aid": 787976,
        "os": os_name,
        "device_platform": device_platform,
        "mc": hardware.mac,
        "channel": "stable",
        "package": "com.trae.app",
        "language": "zh-CN",
        "app_version": "3.4.7",
        "os_version": version,
        "device_model": hardware.product,
        "time_zone": tz_offset / 3600,
        "tz_name": tz_name,
        "tz_offset": tz_offset,
        "app_region": "CN",
        "app_language": "zh-CN",
        "display_name": "Trae CN",
    });
    if let Some(object) = header.as_object_mut() {
        if is_macos {
            object.insert("macos_uuid".into(), json!(hardware.uuid));
            object.insert("macos_serial".into(), json!(""));
            object.insert("sku".into(), json!(hardware.sku));
        } else {
            object.insert("pc_uuid".into(), json!(hardware.uuid));
            object.insert("pc_serial".into(), json!(hardware.serial));
        }
    }
    Ok((
        url,
        json!({
            "header": header,
            "_gen_time": gen_time_ms,
            "magic_tag": "ss_app_log",
        }),
    ))
}

pub(super) async fn register() -> Result<String, String> {
    let base = super::endpoint("KLAUS_TRAE_DEVICE_URL", "https://log.snssdk.com");
    let version = os_version();
    let hardware = hardware().await?;
    let local = chrono::Local::now();
    let offset = local.offset().local_minus_utc();
    let tz_name = local.format("%Z").to_string();
    let (url, payload) = build_register_request(
        &base,
        std::env::consts::OS,
        &version,
        &hardware,
        chrono::Utc::now().timestamp_millis(),
        offset,
        &tz_name,
    )?;
    let body = encode(&payload)?;
    let response = super::client()
        .post(url)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|_| "trae_device_registration_failed")?;
    let response = super::bounded_json(response).await?;
    registered_id(&response).ok_or_else(|| "trae_device_registration_invalid".into())
}

fn registered_id(response: &serde_json::Value) -> Option<String> {
    let id = response
        .get("device_id_str")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            response
                .get("device_id")
                .and_then(serde_json::Value::as_u64)
                .map(|id| id.to_string())
        })?;
    (!id.is_empty() && id != "0" && id.len() <= 32 && id.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hardware_parsing_keeps_exact_observed_values_and_does_not_require_serial_or_board_id() {
        let fixture="    \"IOPlatformUUID\" = \"AABBCCDD-1234-5678-90AB-ABCDEFABCDEF\"\n    \"board-id\" = <4d61632d5465737400>";
        let hardware = parse_hardware(fixture, "ether 00:11:22:33:44:55\n", "MacTest\n").unwrap();
        assert_eq!(hardware.uuid, "AABBCCDD-1234-5678-90AB-ABCDEFABCDEF");
        assert_eq!(hardware.mac, "00:11:22:33:44:55");
        assert_eq!(hardware.product, "MacTest");
        assert_eq!(hardware.sku, "Mac-Test");
        assert_eq!(
            parse_hardware(
                "\"IOPlatformUUID\" = \"ABCD\"",
                "ether 00:11:22:33:44:55",
                "Model"
            )
            .unwrap()
            .sku,
            ""
        );
        assert!(parse_hardware(
            "\"IOPlatformUUID\" = \"\"",
            "ether 00:11:22:33:44:55",
            "Model"
        )
        .is_err());
        assert!(parse_hardware(fixture, "ether invalid", "Model").is_err());
    }

    #[test]
    fn windows_hardware_parsing_prefers_primary_disk_and_registered_mac_with_safe_fallbacks() {
        let json = r#"{
            "uuid": "4c4c4544-0054-5210-8041-b5c04f453132",
            "machineGuid": "11111111-2222-3333-4444-555555555555",
            "model": "ROG Zephyrus G16",
            "disks": [
                { "device": "\\\\.\\PHYSICALDRIVE1", "serial": "DISK1-SER" },
                { "device": "\\\\.\\PHYSICALDRIVE0", "serial": "  DISK0-SER  " }
            ],
            "regMac": "AA-BB-CC-DD-EE-FF",
            "macs": ["00:00:00:00:00:00", "11:22:33:44:55:66"]
        }"#;
        let hw = parse_windows_hardware(json).unwrap();
        assert_eq!(hw.uuid, "4C4C4544-0054-5210-8041-B5C04F453132");
        assert_eq!(hw.product, "ROG_Zephyrus G16");
        assert_eq!(hw.serial, "DISK0-SER");
        assert_eq!(hw.mac, "aa:bb:cc:dd:ee:ff");

        // Placeholder SMBIOS UUID falls back to MachineGuid; single disk object and fallback MAC work.
        let fallback = r#"{
            "uuid": "FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF",
            "machineGuid": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "model": "",
            "disks": { "device": "\\\\.\\PHYSICALDRIVE2", "serial": "S2" },
            "macs": ["00:00:00:00:00:00", "ff:ff:ff:ff:ff:ff"]
        }"#;
        let hw = parse_windows_hardware(fallback).unwrap();
        assert_eq!(hw.uuid, "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE");
        assert_eq!(hw.product, "Computer");
        assert_eq!(hw.serial, "S2");
        assert_eq!(hw.mac, FALLBACK_MAC);

        // Missing both UUID and MachineGuid rejects cleanly.
        assert!(
            parse_windows_hardware(r#"{"uuid":"00000000-0000-0000-0000-000000000000"}"#).is_err()
        );
    }

    #[test]
    fn windows_machine_guid_fallback_parses_reg_query_output() {
        let output = "\r\nHKEY_LOCAL_MACHINE\\SOFTWARE\\Microsoft\\Cryptography\r\n    MachineGuid    REG_SZ    12345678-90ab-cdef-1234-567890abcdef\r\n";
        let hw = parse_windows_machine_guid(output).unwrap();
        assert_eq!(hw.uuid, "12345678-90AB-CDEF-1234-567890ABCDEF");
        assert_eq!(hw.mac, FALLBACK_MAC);
        assert_eq!(hw.product, "Computer");
        assert_eq!(hw.serial, "");
        assert!(parse_windows_machine_guid("no key here").is_err());
    }

    #[test]
    fn register_request_uses_platform_specific_device_fields() {
        let win_hw = Hardware {
            uuid: "4C4C4544-0054-5210-8041-B5C04F453132".into(),
            mac: "02:1a:2b:3c:4d:5e".into(),
            product: "Workstation".into(),
            sku: String::new(),
            serial: "DISK-SERIAL".into(),
        };
        let (win_url, win_body) = build_register_request(
            "https://log.snssdk.com",
            "windows",
            "10.0.22631",
            &win_hw,
            1_700_000_000_000,
            28_800,
            "+08:00",
        )
        .unwrap();
        let win_query: std::collections::HashMap<_, _> =
            win_url.query_pairs().into_owned().collect();
        assert_eq!(win_query["os"], "Windows");
        assert_eq!(win_query["device_platform"], "PC");
        assert_eq!(win_query["pc_uuid"], win_hw.uuid);
        assert_eq!(win_query["pc_serial"], "DISK-SERIAL");
        assert!(!win_query.contains_key("macos_uuid"));
        assert_eq!(win_body["header"]["os"], "Windows");
        assert_eq!(win_body["header"]["device_platform"], "PC");
        assert_eq!(win_body["header"]["pc_uuid"], win_hw.uuid);
        assert_eq!(win_body["header"]["pc_serial"], "DISK-SERIAL");
        assert!(win_body["header"].get("macos_uuid").is_none());
        assert!(win_body["header"].get("sku").is_none());

        let mac_hw = Hardware {
            uuid: "AABBCCDD-1234-5678-90AB-ABCDEFABCDEF".into(),
            mac: "00:11:22:33:44:55".into(),
            product: "Mac15,3".into(),
            sku: "Mac-Test".into(),
            serial: String::new(),
        };
        let (mac_url, mac_body) = build_register_request(
            "https://log.snssdk.com",
            "macos",
            "15.6",
            &mac_hw,
            1_700_000_000_000,
            28_800,
            "CST",
        )
        .unwrap();
        let mac_query: std::collections::HashMap<_, _> =
            mac_url.query_pairs().into_owned().collect();
        assert_eq!(mac_query["os"], "MacOS");
        assert_eq!(mac_query["device_platform"], "MacOS");
        assert_eq!(mac_query["macos_uuid"], mac_hw.uuid);
        assert!(!mac_query.contains_key("pc_uuid"));
        assert_eq!(mac_body["header"]["macos_uuid"], mac_hw.uuid);
        assert_eq!(mac_body["header"]["sku"], "Mac-Test");
        assert!(mac_body["header"].get("pc_uuid").is_none());

        assert_eq!(
            build_register_request(
                "https://log.snssdk.com",
                "linux",
                "6.8.0",
                &win_hw,
                1_700_000_000_000,
                0,
                "UTC",
            )
            .unwrap_err(),
            "trae_device_platform_unsupported"
        );
    }
    #[test]
    fn registry_ids_preserve_large_integer_precision_and_reject_missing_identity() {
        let response: serde_json::Value =
            serde_json::from_str("{\"device_id\":9007199254740993123,\"install_id\":123}").unwrap();
        assert_eq!(registered_id(&response).unwrap(), "9007199254740993123");
        assert_eq!(
            registered_id(&serde_json::json!({"device_id_str":"987654321"})).unwrap(),
            "987654321"
        );
        assert!(registered_id(&serde_json::json!({"device_id":0})).is_none());
        assert!(registered_id(&serde_json::json!({"device_id":12.5})).is_none());
    }

    #[test]
    fn registry_transport_round_trips_compressed_authenticated_binary_envelopes() {
        use aes::cipher::BlockDecryptMut;
        use std::io::Read;
        let original = serde_json::json!({"header":{"device_id":0,"macos_uuid":"","macos_serial":""},"magic_tag":"ss_app_log"});
        let body = encode(&original).unwrap();
        assert_eq!(&body[..6], &[116, 99, 5, 16, 0, 0]);
        let mut material = Sha512::new();
        material.update(Sha512::digest(&body[6..38]));
        material.update(PUBLIC_SALT);
        let material = material.finalize();
        let plain =
            cbc::Decryptor::<aes::Aes128>::new_from_slices(&material[..16], &material[16..32])
                .unwrap()
                .decrypt_padded_vec_mut::<Pkcs7>(&body[38..])
                .unwrap();
        assert_eq!(&plain[..64], &Sha512::digest(&plain[64..])[..]);
        let mut json = String::new();
        flate2::read::GzDecoder::new(&plain[64..])
            .read_to_string(&mut json)
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap(),
            original
        );
        assert_ne!(encode(&original).unwrap(), body);
    }
}
