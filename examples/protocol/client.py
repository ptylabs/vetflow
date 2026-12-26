"""A task that talks to vetflow by itself, without `vetflow shim` in between.

It is written from docs/protocol.md alone and imports nothing of vetflow, so it can
be read as a guide to do the same in another language. `flow.py` runs it.
"""

import json
import os
import socket
from typing import Any

from noise.connection import Keypair, NoiseConnection

# A frame holds up to 65535 bytes, of which 16 are the tag and one says whether the
# message goes on.
CHUNK = 65535 - 16 - 1


class Channel:
    def __init__(self) -> None:
        # The socket that vetflow leaves open for the program.
        self.socket = socket.socket(fileno=3)
        start = json.loads(self.read_frame())
        assert start["protocol"] == "vetflow-runner"

        self.noise = NoiseConnection.from_name(b"Noise_IK_25519_ChaChaPoly_BLAKE2s")
        self.noise.set_as_initiator()
        self.noise.set_keypair_from_private_bytes(Keypair.STATIC, os.urandom(32))
        self.noise.set_keypair_from_public_bytes(
            Keypair.REMOTE_STATIC, bytes.fromhex(start["public_key"])
        )
        self.noise.start_handshake()

        hello = {"token": start["token"], "versions": [2], "runner": "example"}
        self.write_frame(self.noise.write_message(json.dumps(hello).encode()))
        welcome = json.loads(self.noise.read_message(self.read_frame()))
        assert welcome["version"] == 2

    def read_exactly(self, size: int) -> bytes:
        data = b""
        while len(data) < size:
            part = self.socket.recv(size - len(data))
            if not part:
                raise EOFError("vetflow closed the channel")
            data += part
        return data

    def read_frame(self) -> bytes:
        return self.read_exactly(int.from_bytes(self.read_exactly(2), "big"))

    def write_frame(self, frame: bytes) -> None:
        self.socket.sendall(len(frame).to_bytes(2, "big") + frame)

    def send(self, message: dict[str, Any]) -> None:
        text = json.dumps(message).encode()
        for start in range(0, len(text), CHUNK):
            last = start + CHUNK >= len(text)
            frame = bytes([last]) + text[start : start + CHUNK]
            self.write_frame(self.noise.encrypt(frame))

    def receive(self) -> dict[str, Any]:
        text = b""
        last = 0
        while not last:
            last, *_ = frame = self.noise.decrypt(self.read_frame())
            text += frame[1:]
        message: dict[str, Any] = json.loads(text)
        return message

    def log(self, line: str) -> None:
        self.send({"type": "log", "line": line})

    def ask_model(self, prompt: str) -> str:
        """A step, so a retry gets the answer that vetflow kept."""
        self.send({"type": "step", "name": "model", "request": {"prompt": prompt}})
        reply = self.receive()
        if reply["type"] == "call":
            self.log("asking the model")
            answer = f"a summary of {prompt!r}"  # The call to the model goes here.
            usage = {"input_tokens": 12, "output_tokens": 7}
            self.send({"type": "called", "answer": answer, "usage": usage})
            reply = self.receive()
        text: str = reply["answer"]
        return text


def main() -> None:
    channel = Channel()
    start = channel.receive()
    summary = channel.ask_model(start["inputs"]["text"])
    if start["attempt"] == 1 and start["params"]["fail_once"]:
        channel.send({"type": "error", "message": "it fails after the call"})
    else:
        channel.send({"type": "output", "value": summary})


if __name__ == "__main__":
    main()
