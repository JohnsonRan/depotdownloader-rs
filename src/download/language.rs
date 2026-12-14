//! Default download language: the user's UI language, as a Steam language code.

use crate::steam::kv::KeyValue;

/// The language to download when `-language` is not given: the system language if the app
/// offers it, otherwise english.
pub fn default_language(common: Option<&KeyValue>, depots: Option<&KeyValue>) -> &'static str {
    pick_language(system_language(), common, depots)
}

fn pick_language(
    system: Option<&'static str>,
    common: Option<&KeyValue>,
    depots: Option<&KeyValue>,
) -> &'static str {
    match system {
        Some(lang) if app_offers(lang, common, depots) => lang,
        _ => "english",
    }
}

/// Whether the app lists `lang` among its languages or has a depot for it.
fn app_offers(lang: &str, common: Option<&KeyValue>, depots: Option<&KeyValue>) -> bool {
    let supported = common
        .and_then(|c| c.find("supported_languages"))
        .and_then(|s| s.find(lang))
        .is_some_and(|e| {
            let flag = e.get("supported");
            !flag.is_valid() || flag.as_bool()
        });
    let listed = common
        .and_then(|c| c.find("languages"))
        .and_then(|s| s.find(lang))
        .is_some_and(KeyValue::as_bool);
    let has_depot = depots.is_some_and(|d| {
        d.children.iter().any(|depot| {
            depot
                .get("config")
                .get("language")
                .as_str()
                .is_some_and(|l| l.trim().eq_ignore_ascii_case(lang))
        })
    });
    supported || listed || has_depot
}

/// Steam's code for the first preferred UI language that has one.
fn system_language() -> Option<&'static str> {
    system_locales()
        .iter()
        .find_map(|tag| steam_language_for_locale(tag))
}

#[cfg(windows)]
fn system_locales() -> Vec<String> {
    use windows_sys::Win32::Globalization::{GetUserPreferredUILanguages, MUI_LANGUAGE_NAME};

    let mut count = 0u32;
    let mut len = 0u32;
    // The first call, with no buffer, reports the length of the NUL-separated list.
    let ok = unsafe {
        GetUserPreferredUILanguages(
            MUI_LANGUAGE_NAME,
            &mut count,
            std::ptr::null_mut(),
            &mut len,
        )
    };
    if ok == 0 || len == 0 {
        return Vec::new();
    }
    let mut buf = vec![0u16; len as usize];
    let ok = unsafe {
        GetUserPreferredUILanguages(MUI_LANGUAGE_NAME, &mut count, buf.as_mut_ptr(), &mut len)
    };
    if ok == 0 {
        return Vec::new();
    }
    buf.split(|&c| c == 0)
        .filter(|s| !s.is_empty())
        .map(String::from_utf16_lossy)
        .collect()
}

#[cfg(not(windows))]
fn system_locales() -> Vec<String> {
    // POSIX precedence for messages: LC_ALL, then LC_MESSAGES, then LANG.
    ["LC_ALL", "LC_MESSAGES", "LANG"]
        .iter()
        .filter_map(|key| std::env::var(key).ok())
        .find(|v| !v.is_empty())
        .into_iter()
        .collect()
}

/// Map a BCP 47 tag or POSIX locale (`zh-Hans-CN`, `pt_BR.UTF-8`) to a Steam language code.
fn steam_language_for_locale(locale: &str) -> Option<&'static str> {
    let tag = locale.split(['.', '@']).next()?.replace('_', "-");
    let mut parts = tag.split('-').map(str::to_ascii_lowercase);
    let lang = parts.next()?;
    let subtags: Vec<String> = parts.collect();
    let script = subtags.iter().find(|s| s.len() == 4).map(String::as_str);
    let region = subtags
        .iter()
        .find(|s| s.len() == 2 || (s.len() == 3 && s.bytes().all(|b| b.is_ascii_digit())))
        .map(String::as_str);
    Some(match lang.as_str() {
        "zh" => match (script, region) {
            (Some("hant"), _) | (None, Some("tw" | "hk" | "mo")) => "tchinese",
            _ => "schinese",
        },
        "pt" if region == Some("br") => "brazilian",
        "pt" => "portuguese",
        "es" if region.is_none_or(|r| r == "es") => "spanish",
        "es" => "latam",
        "en" => "english",
        "ar" => "arabic",
        "bg" => "bulgarian",
        "cs" => "czech",
        "da" => "danish",
        "nl" => "dutch",
        "fi" => "finnish",
        "fr" => "french",
        "de" => "german",
        "el" => "greek",
        "hu" => "hungarian",
        "id" => "indonesian",
        "it" => "italian",
        "ja" => "japanese",
        "ko" => "koreana",
        "nb" | "nn" | "no" => "norwegian",
        "pl" => "polish",
        "ro" => "romanian",
        "ru" => "russian",
        "sv" => "swedish",
        "th" => "thai",
        "tr" => "turkish",
        "uk" => "ukrainian",
        "vi" => "vietnamese",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_locales_to_steam_codes() {
        for (locale, expected) in [
            ("zh-CN", Some("schinese")),
            ("zh-Hans-CN", Some("schinese")),
            ("zh_SG.UTF-8", Some("schinese")),
            ("zh-TW", Some("tchinese")),
            ("zh-Hant-HK", Some("tchinese")),
            ("zh_HK.UTF-8", Some("tchinese")),
            ("pt-BR", Some("brazilian")),
            ("pt_PT.UTF-8", Some("portuguese")),
            ("es-ES", Some("spanish")),
            ("es", Some("spanish")),
            ("es-MX", Some("latam")),
            ("es-419", Some("latam")),
            ("ko-KR", Some("koreana")),
            ("nb-NO", Some("norwegian")),
            ("en_US.UTF-8", Some("english")),
            ("de_DE@euro", Some("german")),
            ("C", None),
            ("POSIX", None),
            ("ca-ES", None),
            ("", None),
        ] {
            assert_eq!(steam_language_for_locale(locale), expected, "{locale}");
        }
    }

    fn app(text: &str) -> KeyValue {
        KeyValue::parse_text(text.as_bytes()).unwrap()
    }

    #[test]
    fn falls_back_to_english_unless_the_app_offers_the_system_language() {
        let common = app(r#""common" { "supported_languages" {
            "english" { "supported" "true" }
            "schinese" { "supported" "true" }
            "german" { "supported" "false" } } }"#);
        let legacy = app(r#""common" { "languages" { "french" "1" "polish" "0" } }"#);
        let depots = app(r#""depots" {
            "1001" { "config" { "language" "japanese" } }
            "1002" { "manifests" { "public" "1" } } }"#);
        let pick = |system, common: &KeyValue| pick_language(system, Some(common), Some(&depots));

        assert_eq!(pick(Some("schinese"), &common), "schinese");
        assert_eq!(pick(Some("german"), &common), "english");
        assert_eq!(pick(Some("french"), &legacy), "french");
        assert_eq!(pick(Some("polish"), &legacy), "english");
        assert_eq!(pick(Some("japanese"), &common), "japanese");
        assert_eq!(pick(Some("koreana"), &common), "english");
        assert_eq!(pick(None, &common), "english");
        assert_eq!(pick_language(Some("schinese"), None, None), "english");
    }
}
