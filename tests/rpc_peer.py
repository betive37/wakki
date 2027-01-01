#!/usr/bin/env python
"""An isolated stdio peer for replaying RPC terminal and disconnect sequences."""

import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from pydantic import BaseModel, JsonValue, TypeAdapter

from wakki_core.trial import Side, request


class Command(BaseModel):
    id: str
    type: str
    message: str = ""


def tools(path: Path, provider: str, name: str) -> None:
    emit(
        "message_end",
        messageId="msg-1",
        message={"role": "assistant", "provider": provider, "model": name, "stopReason": "toolUse"},
    )
    with (path.parent / "results").open("a", encoding="utf-8") as file:
        for i, args in enumerate(os.environ["PEER_ACTIONS"].splitlines()):
            args_json = TypeAdapter(JsonValue).validate_json(args)
            emit("host_tool_call", id=str(i), toolName="wakki", arguments=args_json)
            raw = sys.stdin.buffer.readline()
            result = Command.model_validate_json(raw)
            assert (result.type, result.id) == ("host_tool_result", str(i))
            _ = file.write(raw.decode())


def emit(kind: str, **data: object) -> None:
    _ = sys.stdout.write(json.dumps({"type": kind, **data}) + "\n")
    _ = sys.stdout.flush()


def option(key: str) -> str:
    return sys.argv[sys.argv.index(key) + 1]


class Header(BaseModel):
    id: str


def change_side(path: Path) -> bool:
    root = path.parents[2]
    with closing(sqlite3.connect(root / "gate.db")) as db:
        [(side,)] = TypeAdapter(list[tuple[Side]]).validate_python(
            db.execute("SELECT side FROM grant").fetchall()
        )
    if len((path.parent / "received").read_text(encoding="utf-8").splitlines()) > 2:
        return False
    assert request(root, side)
    return True


def respond(cmd: Command, path: Path, provider: str, name: str, behavior: str) -> bool:
    with (path.parent / "received").open("a", encoding="utf-8") as f:
        _ = f.write(cmd.message + "\n")
    emit("response", id=cmd.id, command="prompt", success=behavior != "reject")
    if behavior == "reject":
        return True
    with path.open("a", encoding="utf-8") as session:
        _ = session.write(
            json.dumps(
                {
                    "type": "message",
                    "message": {"role": "user", "content": [{"type": "text", "text": cmd.message}]},
                }
            )
            + "\n"
        )
    message = TypeAdapter(dict[str, str]).validate_json(cmd.message)
    if behavior == "barrier":
        wait_for_release()
    if behavior == "tools":
        tools(path, provider, name)
        behavior = "once"
    if behavior == "disconnect" or (behavior == "once" and "previous" not in message):
        return False
    if behavior == "transfer_once" and not (path.parents[2] / "switched").exists():
        (path.parents[2] / "switched").touch()
        assert request(path.parents[2], "blue")
        behavior = "wait"
    if behavior == "wait" or (behavior == "handoff" and change_side(path)):
        return True
    failed = behavior in {"quota", "error"} and provider == "openai-codex"
    emit(
        "message_end",
        messageId="msg-2",
        message={
            "role": "assistant",
            "provider": provider,
            "model": name if behavior != "substitute" else "different",
            "content": [
                {
                    "type": "text",
                    "text": message["instruction"]
                    if behavior == "before"
                    else "private-test-result",
                }
            ],
            "stopReason": "error" if failed else "stop",
        },
    )
    emit(
        "prompt_result",
        id=cmd.id,
        status="error" if failed else "completed",
        error={
            "httpStatus": 429 if behavior == "quota" else 500,
            "provider": provider,
            "model": name,
        }
        if failed
        else None,
        agentInvoked=True,
        sessionSettled=False,
    )
    return settle(path, provider, name, behavior)


def settle(path: Path, provider: str, name: str, behavior: str) -> bool:
    if behavior == "unsettled":
        return False
    if behavior == "wait_after_result":
        return True
    if behavior == "later":
        emit(
            "message_end",
            messageId="msg-3",
            message={
                "role": "assistant",
                "provider": provider,
                "model": name,
                "content": [{"type": "text", "text": "later"}],
                "stopReason": "stop",
            },
        )
    if behavior == "wrong_file":
        _ = path.write_text('{"type":"session","id":"wrong"}\n', encoding="utf-8")
    emit("session_settled")
    return True


def wait_for_release() -> None:
    control = Path(os.environ["PEER_CONTROL"])
    _ = (control / "seen").write_text("ready", encoding="utf-8")
    _ = (control / "proceed").read_text(encoding="utf-8")


def selected_behavior() -> str:
    if control := os.getenv("PEER_CONTROL"):
        behavior = (Path(control) / "mode").read_text(encoding="utf-8")
        if behavior == "before":
            wait_for_release()
        return behavior
    return os.getenv("PEER_BEHAVIOR", "success")


def main() -> None:
    if "usage" in sys.argv:
        value = os.getenv("PEER_ALLOWED", "no") == "yes"
        emit(
            "usage",
            reports=[
                {
                    "provider": option("--provider"),
                    "fetchedAt": 2 if value else 1,
                    "metadata": {"allowed": value},
                }
            ],
        )
        return
    run_session()


def run_session() -> None:
    model, _, level = option("--model").partition(":")
    provider, _, name = model.partition("/")
    folder = Path(option("--session-dir"))
    if "--resume" in sys.argv:
        path = Path(option("--resume"))
        session = Header.model_validate_json(path.read_text(encoding="utf-8").splitlines()[1]).id
    else:
        path = folder / "conversation.jsonl"
        session = option("--session-id")
        _ = path.write_text(
            json.dumps({"type": "title"})
            + "\n"
            + json.dumps({"type": "session", "id": session})
            + "\n",
            encoding="utf-8",
        )
    behavior = selected_behavior()
    if behavior == "banner":
        _ = sys.stdout.write("Update available\n")
        return
    if behavior == "wrong_level":
        level = "low" if level != "low" else "high"
    emit("ready")
    for raw in sys.stdin.buffer:
        cmd = Command.model_validate_json(raw)
        if cmd.type in ("set_auto_retry", "set_host_tools"):
            emit("response", command=cmd.type, id=cmd.id, success=True)
        elif cmd.type == "get_state":
            emit(
                "response",
                command="get_state",
                id=cmd.id,
                success=True,
                data={
                    "sessionId": session,
                    "sessionFile": str(path),
                    "isSettled": True,
                    "thinkingLevel": level,
                    "model": {"provider": provider, "id": name},
                },
            )
        elif cmd.type == "prompt":
            if not respond(cmd, path, provider, name, behavior):
                return
        elif cmd.type == "abort":
            emit("response", id=cmd.id, command="abort", success=True)
            return


if __name__ == "__main__":
    main()
