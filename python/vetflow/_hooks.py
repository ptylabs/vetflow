"""Telling another service that a run ended or waits for someone."""

from __future__ import annotations

import http.client
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

from vetflow import _core
from vetflow._flow import Late, Report
from vetflow.secret import SecretRef

# How long each request may take, and the waits before the second and the third.
# They add up to less than the minute that a hook has.
_TIMEOUT = 10.0
_WAITS = (1.0, 3.0)


def webhook(
    url: SecretRef, *, body: Callable[[Any], Any] | None = None
) -> Callable[[Report | Late], None]:
    """A hook for ``on_failure``, ``on_success``, ``on_waiting`` or ``on_late`` that
    posts to ``url``, which is a secret since most webhook addresses let anyone write
    to them.

    ``body`` takes what the hook gets and returns what to send. Text is sent as it is
    and anything else as JSON. Without it, the JSON has the id of the run, its
    state, the names of the tasks that failed and those that wait for a person,
    with who has to decide, and nothing that a task returned or read. About something
    late it has the flow, the run, whether it is over and the message.

    It is tried three times when the service does not answer or says that the
    problem is its own.
    """
    if not isinstance(url, SecretRef):
        raise TypeError(
            "vf.webhook takes where to find the address, such as"
            " vf.secret.env('ALERT_URL'), and not the address"
        )
    make_body = body or _summary

    def post(news: Report | Late) -> None:
        content = make_body(news)
        if isinstance(content, str):
            kind, data = "text/plain; charset=utf-8", content.encode()
        else:
            kind, data = "application/json", json.dumps(content).encode()
        address = _core.read_secret(url).expose()
        if urlsplit(address).scheme not in ("http", "https"):
            raise ValueError("the address of the webhook is not an http or https one")
        headers = {"Content-Type": kind, "User-Agent": f"vetflow/{_core.__version__}"}
        request = urllib.request.Request(address, data, headers)
        for wait in (*_WAITS, None):
            problem, again = _send(request)
            if problem is None:
                return
            if wait is None or not again:
                raise RuntimeError(f"the webhook was not delivered: {problem}")
            time.sleep(wait)

    return post


def _summary(report: Report | Late) -> dict[str, Any]:
    if isinstance(report, Late):
        return {
            "flow": report.flow,
            "run": report.run_id,
            "late": not report.is_over,
            "message": report.message,
        }
    failed = [name for name, state in report.tasks.items() if state == "failed"]
    summary = {"run": report.run_id, "state": report.state, "failed": failed}
    return summary | {"asked": report.asked} if report.asked else summary


def _send(request: urllib.request.Request) -> tuple[str | None, bool]:
    """What went wrong, if anything, and whether trying again could help. It
    never names the address."""
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT):
            return None, False
    except urllib.error.HTTPError as err:
        err.close()
        return f"it answered {err.code}", err.code == 429 or err.code >= 500
    except urllib.error.URLError as err:
        return f"{err.reason}", True
    except (OSError, http.client.HTTPException) as err:
        return type(err).__name__, True
