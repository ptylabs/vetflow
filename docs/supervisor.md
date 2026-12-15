# The supervisor

A daemon only helps while it runs. Something has to start it when the machine
boots, start it again when it crashes, and stop it cleanly when asked.
`systemd`, `launchd` or a container platform can do that for one program, but
each project would need its own unit file, and nothing would show them
together. The supervisor is vetflow's answer. It is one process per machine
that starts every registered project and keeps it running, much as a
container engine does for containers.

## Registering a project

A project registers the command that serves its flows, run in its folder.

```sh
cd ~/src/weather
vetflow register -- .venv/bin/python serve.py
```

For a Rust project it is the binary that runs a `Daemon`.

```sh
vetflow register -- ./target/release/weather-daemon
```

For [flows of commands](manifests.md) it is `vetflow serve` with the folder of
manifests.

```sh
vetflow register --name server -- vetflow serve flows/
```

The name of the project comes from `pyproject.toml` or `Cargo.toml` in the
folder, the same name its flows carry, and `--name` sets another one. The
program is looked up in `PATH` at the moment of registering and stored with
its full path, so the supervisor does not depend on the environment it starts
with. Registering is the only command that creates the store when it does not
exist yet.

## Running the supervisor

```sh
vetflow service install
```

This installs the supervisor as a service of the user, a systemd user unit on
Linux and a launchd agent on macOS, started at login and restarted if it
stops. The service gets the store and the `PATH` of the shell that installed
it, and installed from the Python package it starts `python -m vetflow`.
`--dry-run` prints the service file and the commands instead of running them,
which also helps to write a system-wide unit by hand. If a different service
file is already there, for example one installed from another Python
environment or for another store, the command stops without touching it, and
`vetflow service uninstall` has to remove it first.

On Linux a user service stops at logout unless lingering is enabled with
`sudo loginctl enable-linger $USER`, and the command says so when it is not.
On a server this is almost always wanted. On Windows, start
`vetflow supervise` from Task Scheduler for now.

`vetflow supervise` runs the supervisor in the terminal instead, which is
handy to try it out. Only one supervisor works on a store at a time, and a
second one waits until the first stops.

## Watching the projects

```sh
vetflow ps
```

```text
PROJECT  STATE    PID    SINCE                NEXT RUN             FOLDER
weather  running  41872  2026-12-14 18:02:11  2026-12-15 06:00:00  /home/me/src/weather
```

`ps` shows every registered project, whether its process is running, since
when, and the next time one of its schedules comes due. A project whose
process keeps exiting shows as `restarting` with the reason.

The output of the projects goes where the output of the supervisor goes,
`journalctl --user -u vetflow` on Linux and `~/Library/Logs/vetflow.log` on
macOS. The supervisor writes there when it starts, stops or restarts each
project, and a `vf.serve` process writes what its daemon does, each schedule
that fires and each failed attempt.

```sh
journalctl --user -u vetflow -f
```

## When a project exits

The supervisor starts the command of every registered project in its folder,
with `VETFLOW_STORE` pointing to its own store so their runs land where
`vetflow ps` looks. A process that exits, with an error or not, is started
again after a pause that doubles from one second up to a minute, so a project
that fails on startup, for example with a syntax error, does not spin. A
process that ran for at least a minute before exiting counts as healthy, and
the pause goes back to one second.

## Changing a project

Registering a project again, with the same command or another one, stops the
running process and starts the new registration. This is how a project picks
up new code.

```sh
vetflow register -- .venv/bin/python serve.py
```

The old process gets SIGTERM, so a `vf.serve` or a Rust daemon can let its
tasks finish and free its runs, and it is killed only if it is still running
15 seconds later. Changes take effect within a second.
`vetflow unregister weather` stops the process the same way and removes the
record, and leaves its runs in the store.

## Stopping everything

Stopping the supervisor, with Ctrl-C or through its service, stops the
projects with it, each with SIGTERM first, and their unfinished runs continue
the next time they start. If the supervisor alone is killed with SIGKILL, its
projects keep running and have to be stopped by hand.

```sh
systemctl --user stop vetflow      # until the next login or reboot
systemctl --user disable vetflow   # and do not start it again
vetflow service uninstall          # remove the service, projects stay registered
```
