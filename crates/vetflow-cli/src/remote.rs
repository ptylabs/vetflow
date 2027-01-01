//! `vetflow remote` and `--host`: the commands of this program on the store of
//! another machine.
//!
//! The machine with the store runs `vetflow remote serve`. It lets in only the
//! keys it was told of, and runs what each one asks for as a `vetflow` of its own
//! next to the store, once it has checked that the roles of that key allow it.

use std::ffi::OsString;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::time::Duration;

use clap::{CommandFactory, Parser, Subcommand};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{interval, timeout};
use vetflow_core::remote::{self, Channel, Guest, Host, Identity, Known, PublicKey, Role};
use vetflow_core::{CancellationToken, SignedRequest, Signers, absolute_store};

use crate::control::{Draft, Order};
use crate::{Cli, Command, Result, output, serve, this_vetflow};

/// How long the other side may take to connect, to say hello and to ask.
const PATIENCE: Duration = Duration::from_secs(5);
/// How often the server says that it is there, and looks whether whoever asked
/// may still come in.
const PULSE: Duration = Duration::from_secs(5);
/// How long without a word means that the other side has gone.
const SILENCE: Duration = Duration::from_secs(30);
/// Limit: conversations at the same time. The next ones wait to be let in.
const MAX_CONVERSATIONS: usize = 64;

#[derive(Subcommand)]
pub enum RemoteAction {
    /// Let the owner of a key use the store of this machine with `--host`.
    /// Doing it again replaces their key and their roles.
    Allow {
        /// A name for them, which the history shows for what they do.
        #[arg(value_parser = Known::parse_name)]
        name: String,
        /// Their key, which `vetflow remote` prints on their machine.
        key: PublicKey,
        /// What they may do, any of viewer, reader, operator, approver and
        /// worker. Give it once per role.
        #[arg(long, default_value = "viewer")]
        role: Vec<Role>,
        /// The tasks that a worker may take, by the name in their `on`. Give it once
        /// per name. Without it a worker takes any that it asks for.
        #[arg(long, value_name = "NAME")]
        takes: Vec<String>,
    },
    /// Stop letting them in. What they have running ends within seconds.
    Deny { name: String },
    /// Remember another machine under a name, for `--host`.
    Add {
        #[arg(value_parser = Known::parse_name)]
        name: String,
        /// Its address and port, such as `minipc.lan:8401`.
        address: String,
        /// Its key, which `vetflow remote` prints there.
        key: PublicKey,
    },
    /// Forget a machine.
    Forget { name: String },
    /// Count what the owner of a key signs as theirs, and the runs they pack, without
    /// letting them in.
    Trust {
        /// Their name, as the history of their runs shows it.
        #[arg(value_parser = Known::parse_name)]
        name: String,
        /// Their key, which `vetflow remote` prints on their machine.
        key: PublicKey,
    },
    /// Answer the machines that were allowed, until Ctrl-C or SIGTERM.
    Serve {
        /// Where to listen. A port alone is only for this machine, and
        /// `0.0.0.0:8401` is for any that reaches it.
        #[arg(long, value_name = "[ADDRESS:]PORT", value_parser = crate::parse_address)]
        listen: SocketAddr,
    },
}

/// What a command needs of whoever asks for it from another machine.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Needs {
    Any,
    Role(Role),
    /// Any role that reads what is in a run.
    Content,
    /// It belongs to the machine and to its owner.
    BeingThere,
}

/// Every command is named here, so that a new one is not open by omission.
fn needs(command: &Command) -> Needs {
    match command {
        Command::Schedules {
            restart: Some(_), ..
        }
        | Command::Workers {
            retire: Some(_), ..
        }
        | Command::Workers {
            give_back: Some(_), ..
        }
        | Command::Run { .. }
        | Command::Backfill { .. }
        | Command::Event { .. }
        | Command::Pause { .. }
        | Command::Resume { .. }
        | Command::Cancel { .. }
        | Command::Retry { .. }
        | Command::Replay { .. } => Needs::Role(Role::Operator),
        Command::Approve { .. } | Command::Reject { .. } => Needs::Role(Role::Approver),
        Command::Status { .. }
        | Command::Flows
        | Command::Schedules { restart: None, .. }
        | Command::Workers { .. }
        | Command::Runs { .. }
        | Command::Show { .. }
        | Command::Timeline { .. }
        | Command::Stats { .. }
        | Command::Watch { .. }
        | Command::Task { .. }
        | Command::Logs { .. }
        | Command::Verify { .. }
        | Command::Ps => Needs::Any,
        Command::Pack { .. } => Needs::Content,
        Command::Top
        | Command::Ui { .. }
        | Command::Export { .. }
        | Command::Pull { .. }
        | Command::Unpack { .. }
        | Command::Shred { .. }
        | Command::Prune { .. }
        | Command::Key { .. }
        | Command::Register { .. }
        | Command::Unregister { .. }
        | Command::Supervise
        | Command::Serve { .. }
        | Command::Service { .. }
        | Command::Remote { .. }
        | Command::Completions { .. }
        | Command::Shim { .. } => Needs::BeingThere,
    }
}

/// Whether the roles of `guest` allow it.
fn may(guest: &Guest, needs: Needs) -> bool {
    match needs {
        Needs::Any => guest.roles.iter().any(|role| *role != Role::Worker),
        Needs::Role(role) => guest.roles.contains(&role),
        Needs::Content => sees_content(guest),
        Needs::BeingThere => false,
    }
}

/// Whoever starts a run or judges an output has to see what is in it.
fn sees_content(guest: &Guest) -> bool {
    let sees = |role| matches!(role, Role::Reader | Role::Operator | Role::Approver);
    guest.roles.iter().copied().any(sees)
}

/// The client asks once, and the server answers until the command ends. For what a
/// person signs, the server first sends [`Answer::ToSign`] and waits for a
/// [`SignedRequest`], so it never signs for anyone else.
#[derive(Serialize, Deserialize)]
struct Ask {
    /// The command as it was written, without `vetflow` and `--host`.
    args: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Answer {
    Out {
        text: String,
    },
    Err {
        text: String,
    },
    /// What the server is about to ask for, if the client signs it.
    ToSign(Draft),
    /// Nothing new, but the server is there.
    Alive,
    /// The last one.
    Exit {
        code: u8,
    },
}

pub fn remote(store: &Path, action: Option<&RemoteAction>, json: bool) -> Result {
    let mut known = Known::read()?;
    match action {
        None => return status(&known, json),
        Some(RemoteAction::Trust { name, key }) => return Ok(Signers::remember(*key, Some(name))?),
        Some(RemoteAction::Serve { listen }) => return serve(store, *listen),
        Some(RemoteAction::Allow {
            name,
            key,
            role,
            takes,
        }) => {
            if !takes.is_empty() && !role.contains(&Role::Worker) {
                return Err("--takes is for a worker, so it needs --role worker".into());
            }
            let same = known.allowed.iter().find(|(_, guest)| guest.key == *key);
            if let Some((other, _)) = same.filter(|(other, _)| *other != name) {
                return Err(format!("{other} already has that key").into());
            }
            let mut roles = role.clone();
            roles.sort();
            roles.dedup();
            let guest = Guest {
                key: *key,
                roles,
                takes: (!takes.is_empty()).then(|| takes.clone()),
            };
            known.allowed.insert(name.clone(), guest);
            // What they sign counts here also after they are denied.
            Signers::remember(*key, Some(name))?;
        }
        Some(RemoteAction::Deny { name }) => {
            let gone = known.allowed.remove(name);
            gone.ok_or_else(|| format!("nobody is allowed as {name}"))?;
        }
        Some(RemoteAction::Add { name, address, key }) => {
            let host = Host {
                address: address.clone(),
                key: *key,
            };
            known.hosts.insert(name.clone(), host);
        }
        Some(RemoteAction::Forget { name }) => {
            let gone = known.hosts.remove(name);
            gone.ok_or_else(|| format!("there is no machine called {name}"))?;
        }
    }
    known.write()?;
    status(&known, json)
}

/// Prints the key of this user and what they know of other machines.
fn status(known: &Known, json: bool) -> Result {
    let key = Identity::of_user()?.public_key().to_string();
    if json {
        let out = serde_json::json!({
            "key": key, "hosts": known.hosts, "allowed": known.allowed,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!("your key is {key}");
    if !known.hosts.is_empty() {
        let row = |(name, host): (&String, &Host)| vec![name.clone(), host.address.clone()];
        let rows: Vec<_> = known.hosts.iter().map(row).collect();
        print!("\n{}", output::table(&["HOST", "ADDRESS"], &rows));
    }
    if !known.allowed.is_empty() {
        let row = |(name, guest): (&String, &Guest)| {
            vec![
                name.clone(),
                role_names(&guest.roles),
                match &guest.takes {
                    Some(takes) => takes.join(", "),
                    None if guest.roles.contains(&Role::Worker) => "any".into(),
                    None => "-".into(),
                },
                guest.key.to_string(),
            ]
        };
        let rows: Vec<_> = known.allowed.iter().map(row).collect();
        print!(
            "\n{}",
            output::table(&["ALLOWED", "ROLES", "TAKES", "KEY"], &rows)
        );
    }
    Ok(())
}

fn role_names(roles: &[Role]) -> String {
    let names: Vec<String> = roles.iter().map(Role::to_string).collect();
    names.join(", ")
}

/// Runs the command of `cli` on the machine called `host`, and returns its exit code.
/// `args` is all that was written.
pub fn call(host: &str, cli: &Cli, args: &[OsString]) -> Result<u8> {
    if needs(&cli.command) == Needs::BeingThere {
        return Err("this command only works on the machine itself, without --host".into());
    }
    let known = Known::read()?;
    let machine = known.hosts.get(host).ok_or_else(|| {
        format!("there is no machine called {host}, `vetflow remote add` remembers one")
    })?;
    let ask = Ask {
        args: without_host(args)?,
    };
    let order = Order::of(&cli.command)?;
    let mut stdout = std::io::stdout().lock();
    call_and_write(host, machine, &ask, order.as_ref(), &mut stdout)
}

/// Asks the machine called `host` for a run packed for `own`, the key of this user.
/// Limit: the whole of it is in memory, as text.
pub fn fetch(host: &str, machine: &Host, run: &str, own: &PublicKey) -> Result<String> {
    let args = ["pack", run, "--for", &own.to_string()];
    let ask = Ask {
        args: args.map(str::to_owned).to_vec(),
    };
    let mut packed = Vec::new();
    match call_and_write(host, machine, &ask, None, &mut packed)? {
        0 => Ok(String::from_utf8(packed)?),
        _ => Err(format!("{host} did not give the run").into()),
    }
}

/// Asks a machine for a command, writes to `out` what it does there and returns its
/// exit code.
fn call_and_write(
    host: &str,
    machine: &Host,
    ask: &Ask,
    order: Option<&Order<'_>>,
    out: &mut dyn Write,
) -> Result<u8> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime
        .block_on(converse(machine, ask, order, out))
        .map_err(|err| format!("{host} at {}: {err}", machine.address).into())
}

/// What was written after `vetflow`, without `--host` and its value.
fn without_host(args: &[OsString]) -> Result<Vec<String>> {
    let mut kept = Vec::new();
    let mut args = args.iter().skip(1);
    while let Some(arg) = args.next() {
        let arg = arg.to_str().ok_or("an argument is not UTF-8")?;
        if arg == "--host" {
            args.next();
        } else if !arg.starts_with("--host=") {
            kept.push(arg.to_owned());
        }
    }
    Ok(kept)
}

async fn converse(
    machine: &Host,
    ask: &Ask,
    order: Option<&Order<'_>>,
    out: &mut dyn Write,
) -> Result<u8> {
    let identity = Identity::of_user()?;
    let stream = timeout(PATIENCE, TcpStream::connect(&machine.address))
        .await
        .map_err(|_| "it does not answer")??;
    let mut channel = timeout(PATIENCE, remote::connect(stream, &identity, &machine.key))
        .await
        .map_err(|_| "it does not answer")??;
    channel.send(ask).await?;
    loop {
        let answer = timeout(SILENCE, channel.recv())
            .await
            .map_err(|_| "the connection was lost")??;
        match answer.ok_or("the connection was closed before the command ended")? {
            Answer::Out { text } => {
                out.write_all(text.as_bytes())?;
                out.flush()?;
            }
            Answer::Err { text } => std::io::stderr().write_all(text.as_bytes())?,
            Answer::ToSign(draft) => {
                if !order.is_some_and(|order| draft.is_for(order)) {
                    return Err("it wants a signature of something you did not ask for".into());
                }
                channel.send(&draft.request.sign(&identity)).await?;
            }
            Answer::Alive => {}
            Answer::Exit { code } => return Ok(code),
        }
    }
}

fn serve(store: &Path, listen: SocketAddr) -> Result {
    let door = Arc::new(Door {
        identity: Identity::of_user()?,
        store: absolute_store(store)?,
        vetflow: this_vetflow()?,
    });
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let shutdown = CancellationToken::new();
        tokio::spawn(serve::stop_on_signal(shutdown.clone()));
        let listener = TcpListener::bind(listen)
            .await
            .map_err(|err| format!("cannot listen at {listen}: {err}"))?;
        println!(
            "listening at {} with the key {}",
            listener.local_addr()?,
            door.identity.public_key()
        );
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = door.open(listener) => {}
        }
        Ok(())
    })
}

/// What a server needs to answer whoever knocks.
struct Door {
    identity: Identity,
    store: PathBuf,
    /// How to start this program.
    vetflow: Vec<String>,
}

impl Door {
    async fn open(self: Arc<Self>, listener: TcpListener) {
        let room = Arc::new(Semaphore::new(MAX_CONVERSATIONS));
        loop {
            let place = Arc::clone(&room).acquire_owned().await;
            let Ok((stream, from)) = listener.accept().await else {
                // Such as too many open files, which others may close.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let door = Arc::clone(&self);
            tokio::spawn(async move {
                let _place = place;
                if let Err(err) = door.answer(stream).await {
                    eprintln!("{from}: {err}");
                }
            });
        }
    }

    async fn answer(&self, stream: TcpStream) -> Result {
        // Read each time, so that a change counts from the next command on.
        let known = Known::read()?;
        let greeted = remote::accept(stream, &self.identity, |key| known.guest(key));
        let (mut channel, (name, guest)) = timeout(PATIENCE, greeted)
            .await
            .map_err(|_| "it said nothing")??;
        let Some(ask) = timeout(PATIENCE, channel.recv::<Ask>())
            .await
            .map_err(|_| format!("{name} asked for nothing"))??
        else {
            return Ok(());
        };
        let refusal = match checked(&ask.args, &guest) {
            Ok(command) => {
                // Without its arguments, which may hold data.
                eprintln!("{name}: {command}");
                let mut args = ask.args;
                if signs(&args) {
                    match self.signed(&mut channel, &name, &guest, &args).await? {
                        Some(signed) => args.insert(0, format!("--signed={signed}")),
                        None => return Ok(()),
                    }
                }
                return self.execute(&mut channel, &name, &guest, &args).await;
            }
            Err(refusal) => refusal,
        };
        eprintln!("{name}: refused");
        let (text, code) = refusal;
        // Help is asked for, so it is no error.
        let text = match code {
            0 => Answer::Out { text },
            _ => Answer::Err { text },
        };
        say(&mut channel, &text).await?;
        say(&mut channel, &Answer::Exit { code }).await
    }

    /// Has the guest sign what they ask for. `None` when it cannot be asked for, which
    /// they have been told by then.
    async fn signed(
        &self,
        channel: &mut Channel<TcpStream>,
        name: &str,
        guest: &Guest,
        args: &[String],
    ) -> Result<Option<String>> {
        let mut command = self.command(name, guest);
        let out = command.arg("--draft").args(args).output().await?;
        if !out.status.success() {
            let text = String::from_utf8_lossy(&out.stderr).into_owned();
            say(channel, &Answer::Err { text }).await?;
            let code = exit_code(out.status);
            say(channel, &Answer::Exit { code }).await?;
            return Ok(None);
        }
        let draft: Draft = serde_json::from_slice(&out.stdout)?;
        let request = draft.request.clone();
        say(channel, &Answer::ToSign(draft)).await?;
        let signed: SignedRequest = timeout(PATIENCE, channel.recv())
            .await
            .map_err(|_| format!("{name} signed nothing"))??
            .ok_or_else(|| format!("{name} did not sign"))?;
        if signed.signer != guest.key || signed.request != request {
            return Err(format!("{name} signed something else").into());
        }
        Ok(Some(serde_json::to_string(&signed)?))
    }

    /// This program on the store of the server, as `guest` may use it.
    fn command(&self, name: &str, guest: &Guest) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.vetflow[0]);
        command.args(&self.vetflow[1..]);
        // In the environment, since anyone can read the arguments of a program.
        command.env("VETFLOW_STORE", &self.store);
        if !sees_content(guest) {
            command.arg("--metadata-only");
        }
        command
            // It is who the history names for what the command does.
            .env("USER", name)
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    /// Runs the command as a process of its own and passes on what it writes. The
    /// process is killed when the client goes away or is no longer allowed.
    async fn execute(
        &self,
        channel: &mut Channel<TcpStream>,
        name: &str,
        guest: &Guest,
        args: &[String],
    ) -> Result {
        let mut child = self
            .command(name, guest)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let (sender, mut written) = mpsc::channel(16);
        if let Some(stdout) = child.stdout.take() {
            pass_on(stdout, sender.clone(), |text| Answer::Out { text });
        }
        if let Some(stderr) = child.stderr.take() {
            pass_on(stderr, sender, |text| Answer::Err { text });
        }
        let mut pulse = interval(PULSE);
        loop {
            tokio::select! {
                answer = written.recv() => match answer {
                    Some(answer) => say(channel, &answer).await?,
                    // Both outputs are closed, so it has ended or is about to.
                    None => break,
                },
                _ = pulse.tick() => {
                    if Known::read()?.allowed.get(name) != Some(guest) {
                        let text = "error: what you may do here has changed\n".into();
                        say(channel, &Answer::Err { text }).await?;
                        return say(channel, &Answer::Exit { code: 1 }).await;
                    }
                    say(channel, &Answer::Alive).await?;
                }
            }
        }
        let code = exit_code(child.wait().await?);
        say(channel, &Answer::Exit { code }).await
    }
}

/// The name of the command when `guest` may run it, or else what to tell them and
/// the exit code.
fn checked(args: &[String], guest: &Guest) -> std::result::Result<String, (String, u8)> {
    let written = std::iter::once("vetflow").chain(args.iter().map(String::as_str));
    let cli = Cli::try_parse_from(written).map_err(|err| {
        let code = u8::try_from(err.exit_code()).unwrap_or(2);
        (err.render().to_string(), code)
    })?;
    let internal = cli.metadata_only || cli.draft || cli.signed.is_some();
    if cli.store.is_some() || cli.host.is_some() || internal {
        return Err((
            "error: the other machine decides which store it is and how it is used\n".into(),
            2,
        ));
    }
    // So that the record of who took a run is of who can read it.
    if let Command::Pack { to, .. } = &cli.command
        && *to != guest.key.to_string()
    {
        return Err((
            "error: a run is only packed for the key that asks\n".into(),
            2,
        ));
    }
    let needs = needs(&cli.command);
    if may(guest, needs) {
        return Ok(command_name(args));
    }
    let why = match needs {
        Needs::Role(role) => format!(
            "this needs the role {}, and yours there is {}",
            role,
            role_names(&guest.roles)
        ),
        Needs::Content => format!(
            "this needs a role that reads content, and yours there is {}",
            role_names(&guest.roles)
        ),
        _ => "this command only works on the machine itself".into(),
    };
    Err((format!("error: {why}\n"), 1))
}

/// Whether whoever asks for this command signs it.
fn signs(args: &[String]) -> bool {
    let written = std::iter::once("vetflow").chain(args.iter().map(String::as_str));
    Cli::try_parse_from(written).is_ok_and(|cli| matches!(Order::of(&cli.command), Ok(Some(_))))
}

/// The subcommand in `args`, which clap has accepted, for the log of the server.
fn command_name(args: &[String]) -> String {
    let command = Cli::command().ignore_errors(true);
    let written = std::iter::once("vetflow").chain(args.iter().map(String::as_str));
    let matches = command.get_matches_from(written);
    matches.subcommand_name().unwrap_or_default().to_owned()
}

/// Sends an answer, or gives up on a client that does not take it.
async fn say(channel: &mut Channel<TcpStream>, answer: &Answer) -> Result {
    timeout(SILENCE, channel.send(answer))
        .await
        .map_err(|_| "it stopped listening")??;
    Ok(())
}

/// Sends each line of `from` on until it ends or nobody listens.
fn pass_on(
    from: impl AsyncRead + Unpin + Send + 'static,
    to: mpsc::Sender<Answer>,
    as_answer: fn(String) -> Answer,
) {
    tokio::spawn(async move {
        let mut from = BufReader::new(from);
        let mut line = Vec::new();
        while from.read_until(b'\n', &mut line).await.is_ok_and(|n| n > 0) {
            let text = String::from_utf8_lossy(&line).into_owned();
            if to.send(as_answer(text)).await.is_err() {
                return;
            }
            line.clear();
        }
    });
}

fn exit_code(status: ExitStatus) -> u8 {
    status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use vetflow_core::Request;

    use super::*;

    fn guest(roles: &[Role]) -> Guest {
        Guest {
            key: Identity::generate().unwrap().public_key(),
            roles: roles.to_vec(),
            takes: None,
        }
    }

    fn allows(roles: &[Role], line: &str) -> bool {
        let args: Vec<String> = line.split(' ').map(str::to_owned).collect();
        checked(&args, &guest(roles)).is_ok()
    }

    const LOOK: &[&str] = &[
        "status --since 7d",
        "workers",
        "flows",
        "schedules",
        "runs --state failed",
        "show 01",
        "timeline 01",
        "stats etl",
        "watch",
        "task 01/a",
        "logs 01/a --follow",
        "verify --all",
        "ps",
    ];
    const OPERATE: &[&str] = &[
        "workers --retire ann",
        "workers --return ann",
        "run etl",
        "backfill etl --from 2026-01-01 --to 2026-01-02",
        "event paid",
        "schedules --restart etl",
        "pause 01",
        "resume 01",
        "cancel 01",
        "retry 01/a",
        "replay 01",
    ];
    const APPROVE: &[&str] = &["approve 01/a", "reject 01/a --reason no"];
    const NEVER: &[&str] = &[
        "top",
        "ui",
        "export 01",
        "pull 01",
        "unpack file",
        "shred 01",
        "prune --older-than 1d",
        "key",
        "key backup file",
        "register -- true",
        "unregister etl",
        "supervise",
        "serve folder",
        "service install",
        "remote",
        "remote serve --listen 1",
        "completions bash",
        "shim -- true",
        "--store other.db runs",
        "--host third runs",
        "--metadata-only runs",
        "runs --store=other.db",
    ];

    #[test]
    fn each_role_does_what_is_its_own_and_nothing_else() {
        use Role::{Approver, Operator, Reader, Viewer, Worker};
        assert!(!LOOK.iter().any(|line| allows(&[Worker], line)));
        let everyone: [&[Role]; 5] = [
            &[Viewer],
            &[Reader],
            &[Operator],
            &[Approver],
            &[Viewer, Reader, Operator, Approver],
        ];
        for roles in everyone {
            for line in LOOK {
                assert!(allows(roles, line), "{roles:?} {line}");
            }
            for line in OPERATE {
                assert_eq!(
                    allows(roles, line),
                    roles.contains(&Operator),
                    "{roles:?} {line}"
                );
            }
            for line in APPROVE {
                assert_eq!(
                    allows(roles, line),
                    roles.contains(&Approver),
                    "{roles:?} {line}"
                );
            }
            for line in NEVER {
                assert!(!allows(roles, line), "{roles:?} {line}");
            }
        }
        assert!(!sees_content(&guest(&[Viewer, Worker])));
        assert!(sees_content(&guest(&[Viewer, Approver])));
    }

    #[test]
    fn a_run_is_packed_for_who_asks_if_they_may_read_it() {
        use Role::{Approver, Operator, Reader, Viewer, Worker};
        for (role, reads) in [
            (Viewer, false),
            (Worker, false),
            (Reader, true),
            (Operator, true),
            (Approver, true),
        ] {
            let (ann, bob) = (guest(&[role]), guest(&[role]));
            let pack_for = |key: &PublicKey| {
                let args = ["pack", "01", "--for", &key.to_string()].map(str::to_owned);
                checked(&args, &ann).is_ok()
            };
            assert_eq!(pack_for(&ann.key), reads, "{role}");
            assert!(!pack_for(&bob.key), "{role}");
        }
    }

    #[test]
    fn the_lists_above_name_every_command() {
        let listed = |name: &str| {
            let all = [LOOK, OPERATE, APPROVE, NEVER, &["pack 01"]].concat();
            all.iter().any(|line| line.split(' ').next() == Some(name))
        };
        for command in Cli::command().get_subcommands() {
            assert!(listed(command.get_name()), "{}", command.get_name());
        }
    }

    #[test]
    fn the_host_is_taken_out_of_what_was_written() {
        let of = |line: &str| {
            let args: Vec<OsString> = line.split(' ').map(OsString::from).collect();
            without_host(&args).unwrap().join(" ")
        };
        assert_eq!(of("vetflow --host pc runs --json"), "runs --json");
        assert_eq!(of("vetflow runs --host=pc --limit 3"), "runs --limit 3");
    }

    /// These are for the server to give to the command that it runs.
    #[test]
    fn a_guest_cannot_use_what_is_between_the_server_and_its_commands() {
        let ann = Identity::generate().unwrap();
        let request = Request {
            run: "01".into(),
            action: "approve".into(),
            task: Some("a".into()),
            output: None,
            actor: "bob".into(),
            reason_id: None,
            requested_at: 0,
        };
        let signed = serde_json::to_string(&request.sign(&ann)).unwrap();
        assert!(allows(&[Role::Approver], "approve 01/a"));
        for flag in ["--draft", "--metadata-only", &format!("--signed={signed}")] {
            let line = format!("{flag} approve 01/a");
            assert!(!allows(&[Role::Approver], &line), "{flag}");
        }
    }
}
