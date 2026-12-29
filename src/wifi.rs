//! Joining the camera's Wi-Fi hotspot via NetworkManager (`nmcli`).
//!
//! The X5 serves its preview only to clients associated with its own
//! hotspot, so the computer has to join that network before
//! [`crate::client::Camera::connect`] can work.
//!
//! - The hotspot must be enabled on the camera first.
//! - Its SSID looks like `X5 XXXXXX.OSC`.
//! - The password is individual per camera and shown in the camera's Wi-Fi
//!   settings.
//!
//! This module does not talk to the Wi-Fi hardware itself. It runs the
//! command line tool `nmcli` of NetworkManager (standard on most Linux
//! desktops) and reads its text output. It therefore only works on Linux with
//! NetworkManager. On other systems, join the hotspot manually and skip this
//! module.
//!
//! All functions here are *blocking* (they wait for `nmcli` to finish, a
//! scan takes several seconds). In async code, call them through
//! `tokio::task::spawn_blocking` so that they do not stall other tasks.
//!
//! While connected to the camera's hotspot, the computer has no internet
//! access through Wi-Fi.

use std::process::Command;
use std::time::Duration;

use tracing::{debug, info};

/// Everything that can go wrong in this module.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// `nmcli` could not be started at all, most likely because
    /// NetworkManager is not installed. Contains the error of the OS.
    #[error("failed to run nmcli (is NetworkManager installed?): {0}")]
    NmcliMissing(#[source] std::io::Error),
    /// `nmcli` ran but reported an error, e.g. wrong password or network not
    /// in range. `args` is the command line with the password replaced by
    /// `***`, `stderr` the error text of `nmcli`.
    #[error("nmcli {args} failed: {stderr}")]
    NmcliFailed { args: String, stderr: String },
    /// [`connect`] was called without an SSID and no network that looks like
    /// a camera hotspot is in range.
    #[error(
        "no camera hotspot found – enable Wi-Fi on the camera \
         (SSID like 'X5 XXXXXX.OSC') or pass the SSID explicitly"
    )]
    NoCameraFound,
}

/// Shorthand: `Result<T>` in this module means `Result<T, wifi::Error>`.
pub type Result<T> = std::result::Result<T, Error>;

/// Runs `nmcli` with the given arguments and returns its standard output as
/// text.
///
/// Example: `nmcli(&["device", "wifi", "list"])` runs
/// `nmcli device wifi list`.
///
/// `LC_ALL=C` makes `nmcli` answer in English regardless of the system
/// language. Without it, a German system prints `ja` instead of `yes`, which
/// would break the parsing in [`active_ssid`].
///
/// Errors: [`Error::NmcliMissing`] if `nmcli` cannot be started,
/// [`Error::NmcliFailed`] if it exits with an error code.
fn nmcli(args: &[&str]) -> Result<String> {
    debug!("nmcli {}", display_args(args));
    let out = Command::new("nmcli")
        .args(args)
        .env("LC_ALL", "C") // stable, untranslated output ("yes"/"no")
        .output() // run and wait until it finishes
        .map_err(Error::NmcliMissing)?;
    if !out.status.success() {
        return Err(Error::NmcliFailed {
            args: display_args(args),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        });
    }
    // `from_utf8_lossy` replaces invalid UTF-8 (possible in SSIDs) with �
    // instead of failing.
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Joins `nmcli` arguments into one line for logs and error messages, with
/// the password replaced by `***`.
///
/// Every argument that follows an argument `password` is hidden. If the SSID
/// itself is `password`, the keyword after it is hidden as well; that is
/// harmless, while guessing which of the two is the keyword could reveal the
/// real password.
///
/// Example: `["connect", "X5", "password", "secret"]` →
/// `connect X5 password ***`.
///
/// Public only so that the tests in `tests/` can reach it.
#[doc(hidden)]
pub fn display_args(args: &[&str]) -> String {
    let mut previous = "";
    let mut shown = Vec::with_capacity(args.len());
    for &arg in args {
        shown.push(if previous == "password" { "***" } else { arg });
        previous = arg;
    }
    shown.join(" ")
}

/// Splits one line of `nmcli -t` ("terse") output into its fields.
///
/// In terse mode `nmcli` separates fields with `:`. A `:` *inside* a field
/// (possible in an SSID) is escaped as `\:`, and a backslash as `\\`. A plain
/// `split(':')` would cut such SSIDs apart, so this walks through the line
/// character by character:
///
/// - `\` → take the next character literally,
/// - `:` → start a new field,
/// - anything else → append to the current field.
///
/// Example: `70:X5 EXAM\:PLE.OSC` → `["70", "X5 EXAM:PLE.OSC"]`.
///
/// Public only so that the tests in `tests/` can reach it.
#[doc(hidden)]
pub fn split_terse(line: &str) -> Vec<String> {
    let mut fields = vec![String::new()];
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(n) = chars.next() {
                    fields.last_mut().unwrap().push(n);
                }
            }
            ':' => fields.push(String::new()),
            c => fields.last_mut().unwrap().push(c),
        }
    }
    fields
}

/// Guesses from the network name (SSID) whether it is an Insta360 camera
/// hotspot.
///
/// True if the SSID ends with `.OSC` (Insta360 X models, e.g.
/// `X5 EXAMPLE.OSC`) or contains "insta360" in any capitalisation. This is a
/// heuristic: other devices could use similar names.
pub fn looks_like_camera(ssid: &str) -> bool {
    ssid.ends_with(".OSC") || ssid.to_ascii_lowercase().contains("insta360")
}

/// Scans for Wi-Fi networks and returns the SSIDs that look like Insta360
/// cameras (see [`looks_like_camera`]), strongest signal first. Each SSID
/// appears only once.
///
/// Takes a little over 3 seconds: it asks NetworkManager for a fresh scan
/// and waits for it to finish. If NetworkManager refuses the rescan (e.g.
/// because a scan is already running), the most recent scan results are
/// used.
///
/// Returns an empty list if no camera is in range.
pub fn find_cameras() -> Result<Vec<String>> {
    let _ = nmcli(&["device", "wifi", "rescan"]); // may fail if a scan is running
    std::thread::sleep(Duration::from_secs(3));

    // One line per network: "SIGNAL:SSID", e.g. "70:X5 EXAMPLE.OSC".
    let list = nmcli(&["-t", "-f", "SIGNAL,SSID", "device", "wifi", "list"])?;
    let mut found: Vec<(u32, String)> = list
        .lines()
        .filter_map(|l| {
            // Lines that cannot be parsed are skipped (`?` inside
            // `filter_map` returns None for this line).
            let f = split_terse(l);
            let signal = f.first()?.parse().ok()?;
            let ssid = f.get(1)?.clone();
            looks_like_camera(&ssid).then_some((signal, ssid))
        })
        .collect();

    // Strongest first. `Reverse` turns the ascending sort into descending.
    found.sort_by_key(|(signal, _)| std::cmp::Reverse(*signal));
    // The same SSID can appear several times (several access points or
    // frequency bands). `dedup_by` only removes *adjacent* duplicates; after
    // sorting by signal, duplicates are adjacent only if their signal is
    // also equal. KNOWN LIMITATION: the same SSID with different signal
    // strengths stays in the list more than once. Harmless for `connect`,
    // which only uses the first entry.
    found.dedup_by(|a, b| a.1 == b.1);
    Ok(found.into_iter().map(|(_, s)| s).collect())
}

/// Returns the SSID of the Wi-Fi network the computer is currently connected
/// to, or `None` if it is not connected to any.
pub fn active_ssid() -> Result<Option<String>> {
    // One line per visible network: "ACTIVE:SSID", e.g. "yes:SomeOtherNetwork".
    let list = nmcli(&["-t", "-f", "ACTIVE,SSID", "device", "wifi", "list"])?;
    // First line whose ACTIVE field is "yes" → its SSID.
    Ok(list.lines().map(split_terse).find_map(|f| {
        (f.first().map(String::as_str) == Some("yes"))
            .then(|| f.get(1).cloned())
            .flatten()
    }))
}

/// Connects the computer to a camera hotspot and returns the SSID it is now
/// connected to.
///
/// - `ssid`: the network to join. `None` scans for camera hotspots (see
///   [`find_cameras`]) and joins the one with the strongest signal.
/// - `password`: the hotspot password.
///
/// If the computer is already connected to that network, nothing is done.
/// Otherwise `nmcli device wifi connect <ssid> password <password>` is run.
/// NetworkManager saves the connection as a profile, like connecting through
/// the desktop's network menu.
///
/// The previous network is left; NetworkManager does not switch back
/// automatically when the program ends. After joining, the computer may need
/// a moment to receive its IP address from the camera before
/// [`crate::client::Camera::connect`] succeeds.
///
/// Errors: [`Error::NoCameraFound`] if `ssid` is `None` and no camera is in
/// range, [`Error::NmcliFailed`] if joining fails (wrong password, out of
/// range, ...), [`Error::NmcliMissing`] if NetworkManager is not available.
pub fn connect(ssid: Option<&str>, password: &str) -> Result<String> {
    let ssid = match ssid {
        Some(s) => s.to_owned(),
        None => {
            info!("scanning for Insta360 hotspots ...");
            let found = find_cameras()?;
            found.into_iter().next().ok_or(Error::NoCameraFound)?
        }
    };

    if active_ssid()?.as_deref() == Some(ssid.as_str()) {
        info!("already connected to '{ssid}'");
        return Ok(ssid);
    }

    info!("connecting to '{ssid}' ...");
    nmcli(&["device", "wifi", "connect", &ssid, "password", password])?;
    info!("connected to '{ssid}'");
    Ok(ssid)
}
