from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import socket
from pathlib import Path

import aiohttp
import httpx
import pytest

from dusha_acp_worker.bridge import Image
from dusha_acp_worker.config import parse
from dusha_acp_worker.server import tailscale_ips

DM = 4242


async def test_a_burst_of_messages_becomes_one_turn_with_the_routing_env(harness):
    bridge = harness.start()
    await bridge.handle(DM, "hey")
    await bridge.handle(DM, "are you there")
    await harness.until(lambda: harness.chat.sent)
    [prompt] = harness.records("prompt")
    assert prompt["text"] == "hey\nare you there"
    assert prompt["mode"] == "build"
    env = prompt["env"]
    assert env["DUSHA_ROUTE"] == f"discord:{DM}"
    assert env["DUSHA_HARNESS"] == "discord"
    assert env["DUSHA_CONVERSATION_ID"].startswith(f"discord-{DM}-")
    assert harness.chat.sent == [(DM, "echo: hey\nare you there")]
    assert harness.chat.typing_for == [DM]


async def test_only_the_text_after_the_last_tool_call_is_sent(harness):
    bridge = harness.start()
    await bridge.handle(DM, "use a tool")
    await harness.until(lambda: harness.chat.sent)
    await asyncio.sleep(0.2)
    assert harness.chat.texts() == ["found it"]


async def test_images_reach_the_agent_and_permissions_are_allowed(harness):
    bridge = harness.start()
    await bridge.handle(DM, "look", [Image("image/png", b"\x89PNG")])
    await harness.until(lambda: harness.chat.sent)
    await bridge.handle(DM, "perm please")
    await harness.until(lambda: len(harness.chat.sent) == 2)
    assert harness.records("prompt")[0]["images"] == ["image/png"]
    assert harness.chat.texts()[1] == "permission yes-always"


async def test_new_starts_a_fresh_session_and_conversation(harness):
    bridge = harness.start()
    await bridge.handle(DM, "first")
    await harness.until(lambda: harness.chat.sent)
    await bridge.handle(DM, "/new")
    await bridge.handle(DM, "second")
    await harness.until(lambda: len(harness.chat.sent) == 3)
    first, second = harness.records("prompt")
    assert harness.chat.texts()[1] == "Started a new session."
    assert first["session"] != second["session"]
    assert first["env"]["DUSHA_CONVERSATION_ID"] != second["env"]["DUSHA_CONVERSATION_ID"]
    assert first["pid"] != second["pid"]


async def test_stop_cancels_the_running_turn(harness):
    bridge = harness.start()
    await bridge.handle(DM, "be slow")
    await harness.until(lambda: harness.records("prompt"))
    await bridge.handle(DM, "/stop")
    await harness.until(lambda: "thinking" in harness.chat.texts())
    assert "Stopped." in harness.chat.texts()
    await bridge.handle(DM, "/stop")
    await harness.until(lambda: harness.chat.texts()[-1] == "Nothing is running.")


async def test_a_message_during_a_turn_steers_it(harness):
    bridge = harness.start()
    await bridge.handle(DM, "be slow")
    await harness.until(lambda: harness.records("prompt"))
    await bridge.handle(DM, "actually, this")
    await harness.until(lambda: harness.chat.sent)
    await asyncio.sleep(0.4)
    first, second = harness.records("prompt")
    assert second["text"] == "actually, this"
    assert first["session"] == second["session"] and first["pid"] == second["pid"]
    assert harness.chat.texts() == ["echo: actually, this"]
    assert harness.chat.typing_for == [DM]


async def test_a_restart_keeps_the_session_with_its_model_and_mode(harness):
    bridge = harness.start()
    await bridge.handle(DM, "/model")
    assert harness.chat.texts()[-1] == "Model: fake/small\n- fake/small\n- fake/large"
    await bridge.handle(DM, "/model fake/large")
    await bridge.handle(DM, "/plan")
    await bridge.handle(DM, "/model fake/missing")
    assert harness.chat.texts()[1:] == ["Model: fake/large", "Mode: plan", "/model failed: unknown model"]
    [new] = harness.records("new")

    bridge = await harness.restart()
    await bridge.handle(DM, "again")
    await harness.until(lambda: harness.records("prompt"))
    [prompt] = harness.records("prompt")
    assert new["session"] == prompt["session"]
    assert prompt["model"] == "fake/large" and prompt["mode"] == "plan"
    state = json.loads((harness.tmp_path / "state.json").read_text())
    assert state["conversations"][new["session"]] == prompt["env"]["DUSHA_CONVERSATION_ID"]


async def test_sessions_and_resume_switch_back_to_an_earlier_conversation(harness):
    bridge = harness.start()
    await bridge.handle(DM, "one")
    await harness.until(lambda: len(harness.chat.sent) == 1)
    await bridge.handle(DM, "/new")
    await bridge.handle(DM, "two")
    await harness.until(lambda: len(harness.chat.sent) == 3)
    first, second = harness.records("prompt")
    await bridge.handle(DM, "/sessions")
    listing = harness.chat.texts()[-1]
    assert listing.splitlines()[0].endswith("(current)")
    assert "2. chat " + first["session"][:4] in listing
    await bridge.handle(DM, "/resume 2")
    assert harness.chat.texts()[-1] == f"Resumed {first['session']}."
    await bridge.handle(DM, "three")
    await harness.until(lambda: len(harness.records("prompt")) == 3)
    third = harness.records("prompt")[-1]
    assert third["session"] == first["session"]
    assert third["env"]["DUSHA_CONVERSATION_ID"] == first["env"]["DUSHA_CONVERSATION_ID"]
    await bridge.handle(DM, "/resume 9")
    assert harness.chat.texts()[-1] == "No such session, run /sessions first."


async def test_a_crashed_agent_is_reported_and_respawned(harness):
    bridge = harness.start()
    await bridge.handle(DM, "crash now")
    await harness.until(lambda: harness.chat.sent)
    assert harness.chat.texts()[0].startswith("The agent failed:")
    await bridge.handle(DM, "hello")
    await harness.until(lambda: len(harness.chat.sent) == 2)
    assert harness.chat.texts()[1] == "echo: hello"
    assert len({row["pid"] for row in harness.records("prompt")}) == 2


async def test_a_proactive_event_is_written_by_the_agent_with_the_claim_marker(harness):
    bridge = harness.start()
    event = harness.dusha.event(f"discord:{DM}")
    await bridge.poll_once()
    [prompt] = harness.records("prompt")
    assert prompt["text"] == f"{event['claim_marker']}\nWrite to her."
    assert harness.chat.sent == [(DM, f"echo: {prompt['text']}")]
    assert harness.dusha.acks == [
        {
            "id": event["id"],
            "consumer": "worker",
            "outcome": "sent",
            "text": f"echo: {prompt['text']}",
            "error": "",
        }
    ]


async def test_proactive_events_that_cannot_be_written_now_go_back(harness):
    bridge = harness.start()
    harness.dusha.event("telegram:1")
    harness.dusha.event(f"discord:{DM}", marker=False)
    await bridge.poll_once()
    await bridge.poll_once()
    await bridge.handle(DM, "be slow")
    await harness.until(lambda: harness.records("prompt"))
    harness.dusha.event(f"discord:{DM}")
    await bridge.poll_once()
    await bridge.handle(DM, "/stop")
    outcomes = [(ack["outcome"], ack["error"]) for ack in harness.dusha.acks]
    assert outcomes == [
        ("failed", "not a Discord route: 'telegram:1'"),
        ("failed", "the event has no claim_marker, use better_proactive"),
        ("release", ""),
    ]
    await harness.until(lambda: "thinking" in harness.chat.texts())


async def test_a_proactive_turn_with_no_words_fails(harness):
    bridge = harness.start()
    event = harness.dusha.event(f"discord:{DM}")
    event["generation_instruction"] = "stay silent"
    await bridge.poll_once()
    assert harness.dusha.acks[0]["outcome"] == "failed"
    assert harness.dusha.acks[0]["error"] == "the agent wrote nothing"
    assert harness.chat.sent == []


async def test_a_voice_clip_is_uploaded_after_the_turn_and_only_once(harness):
    bridge = harness.start()
    data = base64.b64encode(b"RIFF").decode()
    harness.dusha.clips = [{"id": "c1", "route": f"discord:{DM}", "format": "wav", "data": data}]
    await bridge.handle(DM, "hey")
    await harness.until(lambda: harness.chat.files)
    await bridge.send_clips()
    assert harness.chat.files == [(DM, "voice.wav", b"RIFF")]
    assert harness.dusha.clips == []


async def test_where_and_here_show_and_pin_the_device(harness):
    bridge = harness.start()
    await bridge.handle(DM, "/where")
    host = socket.gethostname().split(".")[0]
    assert harness.chat.texts() == [f"Running on {host}, following presence. Home is {host}."]
    await bridge.handle(DM, "/here nowhere")
    assert harness.chat.texts()[-1].startswith("/here failed: unknown device 'nowhere'")
    await bridge.handle(DM, "/here auto")
    assert harness.chat.texts()[-1].startswith("Following presence, running on ")


async def test_server_inherits_dusha_auth_and_rejects_unauthenticated_clients(harness, monkeypatch):
    monkeypatch.delenv("DUSHA_TOKEN", raising=False)
    with pytest.raises(ValueError, match="dusha token"):
        parse({"dusha": {"url": harness.hub.url}, "server": {"hosts": ["tailscale"]}}, harness.tmp_path)

    _, server = await harness.start_server()
    base = server.urls[0]
    async with httpx.AsyncClient() as client:
        assert (await client.get(f"{base}/health")).status_code == 200
        assert (await client.get(f"{base}/channels")).status_code == 401
        assert (await client.post(f"{base}/send", json={"channel_id": DM, "text": "hi"})).status_code == 401
        assert (await client.get(f"{base}/events")).status_code == 401
        assert (
            await client.get(f"{base}/channels", headers={"X-Companion-Token": "wrong"})
        ).status_code == 401
        assert (
            await client.get(f"{base}/channels", headers={"X-Companion-Token": "secret"})
        ).status_code == 200
        assert (
            await client.get(f"{base}/channels", headers={"Authorization": "Bearer secret"})
        ).status_code == 200

    async with aiohttp.ClientSession() as session:
        with pytest.raises(aiohttp.WSServerHandshakeError) as exc_info:
            await session.ws_connect(f"{base}/ws")
        assert exc_info.value.status == 401


async def test_multiple_clients_read_and_write_simultaneously(harness):
    bridge, server = await harness.start_server()
    base = server.urls[0]
    headers = {"X-Companion-Token": "secret"}
    sse_events: list[dict] = []
    ws_events: list[dict] = []

    async def read_sse() -> None:
        async with httpx.AsyncClient(timeout=None) as client:
            async with client.stream("GET", f"{base}/events", headers=headers) as response:
                assert response.status_code == 200
                async for line in response.aiter_lines():
                    if line.startswith("data:"):
                        sse_events.append(json.loads(line[5:]))

    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(f"{base}/ws", headers=headers) as ws:
            sse_task = asyncio.create_task(read_sse())

            async def read_ws() -> None:
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        ws_events.append(json.loads(msg.data))

            ws_task = asyncio.create_task(read_ws())
            await asyncio.sleep(0.05)
            try:
                await bridge.handle(DM, "from discord")
                await harness.until(lambda: len(harness.chat.sent) == 1)

                async with httpx.AsyncClient() as client:
                    reply = await client.post(
                        f"{base}/channels/{DM}/send",
                        headers=headers,
                        json={"text": "from http", "source": "cli"},
                    )
                    assert reply.status_code == 200
                    assert reply.json() == {"ok": True, "channel_id": DM}
                await harness.until(lambda: len(harness.chat.sent) == 2)

                await ws.send_json({"text": "from ws", "source": "web"})
                await harness.until(lambda: len(harness.chat.sent) == 3)

                async with httpx.AsyncClient() as client:
                    channels = (await client.get(f"{base}/channels", headers=headers)).json()["channels"]
                    assert len(channels) == 1 and channels[0]["channel_id"] == DM
                    cmd = await client.post(f"{base}/send", headers=headers, json={"text": "/where"})
                    assert cmd.status_code == 200
                    assert cmd.json()["reply"].startswith("Running on ")

                await harness.until(
                    lambda: (
                        sum(1 for item in sse_events if item.get("event") == "done") == 3
                        and sum(1 for item in ws_events if item.get("event") == "done") == 3
                    )
                )
            finally:
                sse_task.cancel()
                await ws.close()
                await asyncio.gather(sse_task, ws_task, return_exceptions=True)

    assert harness.chat.texts() == ["echo: from discord", "echo: from http", "echo: from ws"]
    assert [item["text"] for item in sse_events if item["event"] == "input"] == [
        "from discord",
        "from http",
        "from ws",
    ]
    assert [item["source"] for item in ws_events if item.get("event") == "input"] == [
        "discord",
        "cli",
        "web",
    ]
    assert any(item.get("event") == "command" and item["command"] == "where" for item in ws_events)

    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(f"{base}/ws?history=20", headers=headers) as replay_ws:
            first = await replay_ws.receive_json(timeout=2)
            assert first["channel_id"] == DM


async def test_second_client_steers_active_turn_over_http(harness):
    _, server = await harness.start_server()
    base = server.urls[0]
    headers = {"X-Companion-Token": "secret"}
    events: list[dict] = []

    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(f"{base}/ws", headers=headers) as ws:

            async def reader() -> None:
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        events.append(json.loads(msg.data))

            task = asyncio.create_task(reader())
            try:
                await ws.send_json({"channel_id": DM, "text": "be slow", "source": "web"})
                await harness.until(lambda: harness.records("prompt"))
                async with httpx.AsyncClient() as client:
                    response = await client.post(
                        f"{base}/send",
                        headers=headers,
                        json={"text": "actually, steer", "source": "cli"},
                    )
                    assert response.status_code == 200
                await harness.until(lambda: any(item.get("event") == "done" for item in events))
            finally:
                await ws.close()
                await task

    assert any(item.get("event") == "steered" for item in events)
    assert harness.chat.texts() == ["echo: actually, steer"]


async def test_server_binds_tailscale_ips_with_dusha_auth(harness):
    ips = tailscale_ips()
    hosts = ["tailscale"] if ips else ["127.0.0.1", "tailscale"]
    _, server = await harness.start_server(hosts=hosts)
    if ips:
        assert all(host in ips for host, _ in server.bound)
    else:
        assert server.bound[0][0] == "127.0.0.1"
    base = server.urls[0]
    async with httpx.AsyncClient() as client:
        assert (await client.get(f"{base}/channels")).status_code == 401
        response = await client.post(
            f"{base}/send",
            headers={"X-Companion-Token": "secret"},
            json={"channel_id": DM, "text": "over tailscale", "source": "tailnet"},
        )
        assert response.status_code == 200
    await harness.until(lambda: harness.chat.texts() == ["echo: over tailscale"])


FISH_FUNCTIONS = Path(__file__).resolve().parents[1] / "fish" / "functions"


async def _acp(process: asyncio.subprocess.Process, message: dict) -> list[dict]:
    process.stdin.write(json.dumps(message).encode() + b"\n")
    await process.stdin.drain()
    seen: list[dict] = []
    while True:
        line = await asyncio.wait_for(process.stdout.readline(), 15)
        assert line, f"dusha-acp exited early, seen={seen}"
        seen.append(json.loads(line))
        if seen[-1].get("id") == message["id"]:
            return seen


async def test_fish_function_speaks_acp_over_stdio_to_the_worker(harness):
    if not (shutil.which("fish") and shutil.which("jq") and shutil.which("curl")):
        pytest.skip("fish, jq and curl are needed")
    _, server = await harness.start_server()
    env = {
        **os.environ,
        "DUSHA_TOKEN": "secret",
        "DUSHA_WORKER_URL": server.urls[0],
        "DUSHA_ACP_CHANNEL": str(DM),
    }
    process = await asyncio.create_subprocess_exec(
        "fish",
        "--no-config",
        "--init-command",
        f"set fish_function_path {FISH_FUNCTIONS} $fish_function_path",
        "-c",
        "dusha-acp",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        env=env,
    )
    try:
        [init] = await _acp(
            process, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}
        )
        assert init["result"]["agentCapabilities"]["loadSession"] is True

        [new] = await _acp(
            process,
            {"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/", "mcpServers": []}},
        )
        assert new["result"]["sessionId"] == str(DM)

        prompt = {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {"sessionId": str(DM), "prompt": [{"type": "text", "text": "use a tool"}]},
        }
        replies = await _acp(process, prompt)
        updates = [item["params"]["update"] for item in replies if item.get("method") == "session/update"]
        assert [item["sessionUpdate"] for item in updates][-1] == "agent_message_chunk"
        assert any(item["sessionUpdate"] == "tool_call" and item["title"] == "read" for item in updates)
        assert replies[-1]["result"] == {"stopReason": "end_turn"}
        await harness.until(lambda: harness.chat.texts() == ["found it"])

        [help_reply] = [
            item
            for item in await _acp(
                process,
                {
                    **prompt,
                    "id": 4,
                    "params": {**prompt["params"], "prompt": [{"type": "text", "text": "/help"}]},
                },
            )
            if item.get("method") == "session/update"
        ]
        assert "/new" in help_reply["params"]["update"]["content"]["text"]

        process.stdin.write(
            json.dumps(
                {
                    **prompt,
                    "id": 5,
                    "params": {**prompt["params"], "prompt": [{"type": "text", "text": "be slow"}]},
                }
            ).encode()
            + b"\n"
        )
        await process.stdin.drain()
        await harness.until(lambda: harness.records("prompt")[-1]["text"] == "be slow")
        process.stdin.write(
            json.dumps(
                {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": str(DM)}}
            ).encode()
            + b"\n"
        )
        await process.stdin.drain()
        while True:
            item = json.loads(await asyncio.wait_for(process.stdout.readline(), 15))
            if item.get("id") == 5:
                assert item["result"] == {"stopReason": "cancelled"}
                break
    finally:
        process.stdin.close()
        await asyncio.wait_for(process.wait(), 20)
