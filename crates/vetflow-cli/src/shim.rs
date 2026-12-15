//! `vetflow shim -- <program> [args]`: runs a program as a `process` task
//! without the program knowing anything about the vetflow channel.
//!
//! The shim opens the channel on file descriptor 3, and once the engine sends
//! `start` it runs the program with one JSON document on its stdin:
//! `{"run_id", "task", "attempt", "params", "inputs", "failures",
//! "secrets"}`. What the program prints to stdout, as JSON, is the task's
//! output, and an empty stdout means `null`. With `--log-stdout` stdout goes
//! to the log instead and the output is always `null`, which suits commands
//! that print text. Stderr goes to the attempt's log, and an exit status
//! other than 0 fails the attempt.

use crate::Result;

/// Runs the shim to the end. Errors that happen once the channel is open go
/// to the engine as the attempt's error, the rest end here and reach the log
/// through stderr.
pub fn shim(command: &[String], log_stdout: bool) -> Result {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(command, log_stdout))
}

#[cfg(not(unix))]
async fn run(_: &[String], _: bool) -> Result {
    Err("vetflow shim needs Linux or macOS for now".into())
}

#[cfg(unix)]
async fn run(command: &[String], log_stdout: bool) -> Result {
    use vetflow_core::channel::{self, Message};

    let (program, args) = command.split_first().ok_or("no program to run")?;
    let mut channel = channel::connect_inherited("shim").await?;
    let Some(Message::Start {
        run_id,
        task,
        attempt,
        params,
        inputs,
        failures,
        secrets,
    }) = channel.recv().await?
    else {
        return Err("the engine did not send start".into());
    };
    let input = serde_json::json!({
        "run_id": run_id,
        "task": task,
        "attempt": attempt,
        "params": params,
        "inputs": inputs,
        "failures": failures,
        "secrets": secrets,
    });
    let result = run_program(program, args, input, log_stdout).await;
    let message = match result {
        Ok(value) => Message::Output { value },
        Err(message) => Message::Error { message },
    };
    channel.send(&message).await?;
    Ok(())
}

/// Most a program may print as its output, the same as a channel message.
#[cfg(unix)]
const MAX_OUTPUT: u64 = 64 * 1024 * 1024;

/// Runs the program with `input` on stdin and reads its output from stdout,
/// or lets stdout through to the log.
#[cfg(unix)]
async fn run_program(
    program: &str,
    args: &[String],
    input: serde_json::Value,
    log_stdout: bool,
) -> std::result::Result<serde_json::Value, String> {
    use std::process::Stdio;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use zeroize::Zeroize;

    let mut child = tokio::process::Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(if log_stdout {
            Stdio::inherit()
        } else {
            Stdio::piped()
        })
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("cannot start {program}: {err}"))?;
    let mut stdin = child.stdin.take().expect("stdin is piped");

    // The input holds the secrets, so its bytes are zeroed once written.
    let mut bytes = serde_json::to_vec(&input).map_err(|err| err.to_string())?;
    drop(input);
    // Writing and reading happen together, so a program that prints before
    // it has read everything never blocks on a full pipe.
    let write = async {
        // A program that does not read its input closes the pipe early,
        // which is fine.
        let _ = stdin.write_all(&bytes).await;
        drop(stdin);
    };
    let mut output = Vec::new();
    let read = async {
        match child.stdout.take() {
            Some(stdout) => stdout.take(MAX_OUTPUT + 1).read_to_end(&mut output).await,
            None => Ok(0),
        }
    };
    let ((), read) = tokio::join!(write, read);
    bytes.zeroize();
    read.map_err(|err| format!("cannot read the output of {program}: {err}"))?;
    let status = child.wait().await.map_err(|err| err.to_string())?;
    if !status.success() {
        return Err(format!("{program} exited with {status}"));
    }
    if output.len() as u64 > MAX_OUTPUT {
        return Err(format!("{program} printed more than 64 MiB"));
    }
    if output.iter().all(u8::is_ascii_whitespace) {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_slice(&output)
        .map_err(|err| format!("{program} printed something that is not JSON: {err}"))
}
