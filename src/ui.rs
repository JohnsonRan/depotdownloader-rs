//! Console interaction: prompts, password entry and QR code rendering.

use std::io::{BufRead, IsTerminal, Write};

use crate::error::{Error, Result};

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
        print!("{prompt}");
        let _ = std::io::stdout().flush();
        let mut line = String::new();
        let n = std::io::stdin().lock().read_line(&mut line)?;
        println!();
        if n == 0 {
            return Err(Error::other("stdin closed while waiting for password"));
        }
        Ok(line.trim_end_matches(['\r', '\n']).to_string())
    }
}

/// Render a QR code for the Steam mobile app using half-block characters.
pub fn display_qr(url: &str) {
    use qrcode::{EcLevel, QrCode, render::unicode::Dense1x2};
    println!("Use the Steam Mobile App to sign in with this QR code:");
    match QrCode::with_error_correction_level(url, EcLevel::L) {
        Ok(code) => {
            let image = code
                .render::<Dense1x2>()
                .dark_color(Dense1x2::Light)
                .light_color(Dense1x2::Dark)
                .quiet_zone(true)
                .build();
            println!("{image}");
        }
        Err(e) => println!("(failed to render QR code: {e})"),
    }
    println!("Or open: {url}");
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
