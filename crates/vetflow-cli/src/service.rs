//! `vetflow service install` and `uninstall`: run `vetflow supervise` as a
//! service of the user, started at login and restarted if it stops.
//!
//! On Linux it is a systemd user unit, and on macOS a launchd agent. The
//! service gets the store, and the `PATH`, of the shell that installed it, so
//! the supervisor and the projects it starts see what the user saw.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::Result;

const SYSTEMD_UNIT: &str = "vetflow.service";
const LAUNCHD_LABEL: &str = "dev.vetflow.supervisor";

/// Writes the service file and starts the service. With `dry_run` it prints
/// the file and the commands instead.
pub fn install(store: &Path, dry_run: bool) -> Result {
    let store = std::path::absolute(store)?;
    let command = supervisor_command()?;
    let path_var = std::env::var("PATH").unwrap_or_default();
    let (file, contents, steps) = if cfg!(target_os = "linux") {
        let file = systemd_folder()?.join(SYSTEMD_UNIT);
        let contents = systemd_unit(&command, &store, &path_var);
        let steps = vec![
            systemctl(&["daemon-reload"]),
            systemctl(&["enable", "--now", SYSTEMD_UNIT]),
        ];
        (file, contents, steps)
    } else if cfg!(target_os = "macos") {
        let file = launchd_file()?;
        let contents = launchd_plist(&command, &store, &path_var, &launchd_log()?);
        let steps = vec![launchctl(&[
            "bootstrap",
            &gui_domain()?,
            &file.to_string_lossy(),
        ])];
        (file, contents, steps)
    } else {
        return Err(unsupported());
    };

    if dry_run {
        println!("# {}\n{contents}", file.display());
        for step in &steps {
            println!("{}", shown(step));
        }
        return Ok(());
    }
    refuse_to_replace(&file, &contents)?;
    if let Some(folder) = file.parent() {
        std::fs::create_dir_all(folder)?;
    }
    std::fs::write(&file, contents)?;
    for step in steps {
        run(step)?;
    }
    println!(
        "installed {}, supervising {}",
        file.display(),
        store.display()
    );
    if cfg!(target_os = "linux") && !lingering() {
        println!(
            "the service stops when you log out, unless you run: sudo loginctl enable-linger {}",
            user_name()
        );
    }
    Ok(())
}

/// Stops the service and removes its file. Registered projects stay.
pub fn uninstall(dry_run: bool) -> Result {
    let (file, steps) = if cfg!(target_os = "linux") {
        let steps = vec![systemctl(&["disable", "--now", SYSTEMD_UNIT])];
        (systemd_folder()?.join(SYSTEMD_UNIT), steps)
    } else if cfg!(target_os = "macos") {
        let target = format!("{}/{LAUNCHD_LABEL}", gui_domain()?);
        (launchd_file()?, vec![launchctl(&["bootout", &target])])
    } else {
        return Err(unsupported());
    };
    if dry_run {
        for step in &steps {
            println!("{}", shown(step));
        }
        println!("rm {}", file.display());
        return Ok(());
    }
    if !file.exists() {
        return Err(format!("no service installed at {}", file.display()).into());
    }
    for step in steps {
        run(step)?;
    }
    std::fs::remove_file(&file)?;
    if cfg!(target_os = "linux") {
        run(systemctl(&["daemon-reload"]))?;
    }
    println!("removed {}", file.display());
    Ok(())
}

/// Fails when a different service file is already installed, so that an
/// install from another environment or store never replaces it silently.
/// Installing the same file again is fine.
fn refuse_to_replace(file: &Path, contents: &str) -> Result {
    match std::fs::read_to_string(file) {
        Ok(existing) if existing != contents => Err(format!(
            "{} already exists and starts a different supervisor. Compare them with \
             vetflow service install --dry-run, and run vetflow service uninstall \
             first to replace it",
            file.display()
        )
        .into()),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

/// How the service starts this same `vetflow`. From the Python package the
/// program is the Python interpreter, so it runs `python -m vetflow`.
fn supervisor_command() -> Result<Vec<String>> {
    let mut command = match std::env::var("VETFLOW_PYTHON") {
        Ok(python) if !python.is_empty() => vec![python, "-m".into(), "vetflow".into()],
        _ => vec![std::env::current_exe()?.to_string_lossy().into_owned()],
    };
    command.push("supervise".into());
    Ok(command)
}

fn systemd_unit(command: &[String], store: &Path, path_var: &str) -> String {
    let exec: Vec<String> = command.iter().map(|arg| systemd_exec_quote(arg)).collect();
    format!(
        "[Unit]\n\
         Description=vetflow supervisor, starts the registered projects\n\
         \n\
         [Service]\n\
         ExecStart={}\n\
         Environment={}\n\
         Environment={}\n\
         Restart=always\n\
         RestartSec=5\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exec.join(" "),
        systemd_quote(&format!("VETFLOW_STORE={}", store.display())),
        systemd_quote(&format!("PATH={path_var}")),
    )
}

/// A word for a systemd unit file, in double quotes with `\`, `"` and `%`
/// escaped, so paths with spaces or those characters stay one word.
fn systemd_quote(word: &str) -> String {
    let escaped = word
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%");
    format!("\"{escaped}\"")
}

/// Like [`systemd_quote`], for `ExecStart=`, where `$` also has to be escaped
/// because systemd expands variables there.
fn systemd_exec_quote(word: &str) -> String {
    systemd_quote(&word.replace('$', "$$"))
}

fn launchd_plist(command: &[String], store: &Path, path_var: &str, log: &Path) -> String {
    let args: String = command
        .iter()
        .map(|arg| format!("        <string>{}</string>\n", xml_escape(arg)))
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>{LAUNCHD_LABEL}</string>
    <key>ProgramArguments</key>
    <array>
{args}    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>VETFLOW_STORE</key>
        <string>{store}</string>
        <key>PATH</key>
        <string>{path}</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{log}</string>
    <key>StandardErrorPath</key>
    <string>{log}</string>
</dict>
</plist>
"#,
        store = xml_escape(&store.to_string_lossy()),
        path = xml_escape(path_var),
        log = xml_escape(&log.to_string_lossy()),
    )
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn home() -> Result<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|home| home.is_absolute())
        .ok_or_else(|| "HOME is not set".into())
}

fn systemd_folder() -> Result<PathBuf> {
    let config = match std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from) {
        Some(config) if config.is_absolute() => config,
        _ => home()?.join(".config"),
    };
    Ok(config.join("systemd").join("user"))
}

fn launchd_file() -> Result<PathBuf> {
    Ok(home()?
        .join("Library/LaunchAgents")
        .join(format!("{LAUNCHD_LABEL}.plist")))
}

fn launchd_log() -> Result<PathBuf> {
    Ok(home()?.join("Library/Logs/vetflow.log"))
}

/// The launchd domain of the logged-in user, `gui/<uid>`.
fn gui_domain() -> Result<String> {
    let out = Command::new("id").arg("-u").output()?;
    let uid = String::from_utf8(out.stdout)?.trim().to_string();
    if !out.status.success() || uid.is_empty() {
        return Err("cannot read the user id with id -u".into());
    }
    Ok(format!("gui/{uid}"))
}

/// Whether systemd keeps this user's services running after logout.
fn lingering() -> bool {
    Path::new("/var/lib/systemd/linger")
        .join(user_name())
        .exists()
}

fn user_name() -> String {
    std::env::var("USER").unwrap_or_default()
}

fn systemctl(args: &[&str]) -> Vec<String> {
    ["systemctl", "--user"]
        .iter()
        .chain(args)
        .map(|s| s.to_string())
        .collect()
}

fn launchctl(args: &[&str]) -> Vec<String> {
    std::iter::once("launchctl")
        .chain(args.iter().copied())
        .map(String::from)
        .collect()
}

fn shown(step: &[String]) -> String {
    step.join(" ")
}

fn run(step: Vec<String>) -> Result {
    let status = Command::new(&step[0]).args(&step[1..]).status()?;
    if !status.success() {
        return Err(format!("{} failed with {status}", shown(&step)).into());
    }
    Ok(())
}

fn unsupported() -> Box<dyn std::error::Error> {
    "vetflow service only knows systemd (Linux) and launchd (macOS) for now. \
     Elsewhere, start vetflow supervise with the system's own scheduler"
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn systemd_words_with_spaces_and_specials_stay_one_word() {
        assert_eq!(
            systemd_quote("/opt/my tools/vetflow"),
            "\"/opt/my tools/vetflow\""
        );
        assert_eq!(systemd_quote("a\"b$c%d\\e"), "\"a\\\"b$c%%d\\\\e\"");
        assert_eq!(systemd_exec_quote("a$b"), "\"a$$b\"");
    }

    #[test]
    fn the_unit_runs_the_supervisor_with_the_installing_store_and_path() {
        let command = vec![
            "/usr/bin/python3".into(),
            "-m".into(),
            "vetflow".into(),
            "supervise".into(),
        ];
        let unit = systemd_unit(
            &command,
            Path::new("/home/me/.local/share/vetflow/store-v1.db"),
            "/usr/bin:/bin",
        );
        assert!(
            unit.contains("ExecStart=\"/usr/bin/python3\" \"-m\" \"vetflow\" \"supervise\"\n"),
            "{unit}"
        );
        assert!(
            unit.contains(
                "Environment=\"VETFLOW_STORE=/home/me/.local/share/vetflow/store-v1.db\"\n"
            )
        );
        assert!(unit.contains("Environment=\"PATH=/usr/bin:/bin\"\n"));
        assert!(unit.contains("Restart=always\n"));
    }

    #[test]
    fn an_install_never_replaces_a_different_service_file() {
        let file = std::env::temp_dir().join(format!("vetflow-unit-{}", std::process::id()));
        assert!(
            refuse_to_replace(&file, "new").is_ok(),
            "nothing installed yet"
        );
        std::fs::write(&file, "new").unwrap();
        assert!(refuse_to_replace(&file, "new").is_ok(), "same file again");
        let refused = refuse_to_replace(&file, "other").unwrap_err().to_string();
        std::fs::remove_file(&file).unwrap();
        assert!(refused.contains("vetflow service uninstall"), "{refused}");
    }

    #[test]
    fn the_launchd_agent_escapes_xml() {
        let plist = launchd_plist(
            &["/a&b/vetflow".into(), "supervise".into()],
            Path::new("/s<1>.db"),
            "/bin",
            Path::new("/log"),
        );
        assert!(plist.contains("<string>/a&amp;b/vetflow</string>"));
        assert!(plist.contains("<string>/s&lt;1&gt;.db</string>"));
    }
}
