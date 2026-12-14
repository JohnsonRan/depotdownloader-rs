//! Console interaction: prompts, password entry and QR code rendering.

use std::io::{BufRead, IsTerminal, Write};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{Error, Result};

static STATUS_TO_STDERR: AtomicBool = AtomicBool::new(false);

/// Route human status/progress output to stderr (used when stdout carries JSON).
pub fn set_status_to_stderr(enabled: bool) {
    STATUS_TO_STDERR.store(enabled, Ordering::Relaxed);
}

pub fn status_to_stderr() -> bool {
    STATUS_TO_STDERR.load(Ordering::Relaxed)
}

pub fn status_print(args: std::fmt::Arguments<'_>) {
    if status_to_stderr() {
        eprint!("{args}");
        let _ = std::io::stderr().flush();
    } else {
        print!("{args}");
        let _ = std::io::stdout().flush();
    }
}

pub fn status_println(args: std::fmt::Arguments<'_>) {
    if status_to_stderr() {
        eprintln!("{args}");
    } else {
        println!("{args}");
    }
}

/// Print `prompt` to stderr and read one trimmed line from stdin without blocking the runtime.
pub async fn prompt_line(prompt: &str) -> Result<String> {
    let prompt = prompt.to_string();
    tokio::task::spawn_blocking(move || {
        eprint!("{prompt}");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        let n = std::io::stdin().lock().read_line(&mut line)?;
        if n == 0 {
            return Err(Error::other("stdin closed while waiting for input"));
        }
        Ok(line.trim().to_string())
    })
    .await
    .map_err(|e| Error::other(format!("prompt task failed: {e}")))?
}

/// Read a password, without echo when stdin is a terminal.
pub fn read_password(prompt: &str) -> Result<String> {
    if std::io::stdin().is_terminal() {
        Ok(rpassword::prompt_password(prompt)?)
    } else {
        status_print(format_args!("{prompt}"));
        let mut line = String::new();
        let n = std::io::stdin().lock().read_line(&mut line)?;
        status_println(format_args!(""));
        if n == 0 {
            return Err(Error::other("stdin closed while waiting for password"));
        }
        Ok(line.trim_end_matches(['\r', '\n']).to_string())
    }
}

/// Render a QR code for the Steam mobile app using half-block characters.
pub fn display_qr(url: &str) {
    use qrcode::{EcLevel, QrCode, render::unicode::Dense1x2};
    status_println(format_args!(
        "Use the Steam Mobile App to sign in with this QR code:"
    ));
    match QrCode::with_error_correction_level(url, EcLevel::L) {
        Ok(code) => {
            let image = code
                .render::<Dense1x2>()
                .dark_color(Dense1x2::Light)
                .light_color(Dense1x2::Dark)
                .quiet_zone(true)
                .build();
            status_println(format_args!("{image}"));
        }
        Err(e) => status_println(format_args!("(failed to render QR code: {e})")),
    }
    status_println(format_args!("Or open: {url}"));
}

/// Human readable byte count.
pub fn format_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{v:.2} {}", UNITS[i])
    }
}
