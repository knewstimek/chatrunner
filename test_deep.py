"""Deep integration test for chatrunner WebSocket server."""
import asyncio
import json
import sys

try:
    import websockets
except ImportError:
    print("FATAL: websockets not installed. Run: py -3 -m pip install websockets")
    sys.exit(1)

WS_URL = "ws://localhost:9999/ws"
RESULTS = []

def send_json(ws, text):
    return ws.send(json.dumps({"text": text}))

def decode_msg(raw):
    """Server may send plain string or JSON-wrapped {"text":"..."}."""
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict) and "text" in obj:
            return obj["text"]
    except Exception:
        pass
    return raw

async def recv_with_timeout(ws, timeout=10):
    raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
    return decode_msg(raw)

# ------------------------------------------------------------------
# Test 1: DAG dependency chain (/run check)
# ------------------------------------------------------------------
async def test_dag_chain():
    name = "Test1: DAG dependency chain (/run check)"
    try:
        async with websockets.connect(WS_URL) as ws:
            await send_json(ws, "/run check")
            msg = await recv_with_timeout(ws, timeout=60)
            # check has depends_on: [build, lint, test], test depends on build
            # expect some indication that dependencies ran
            has_deps = ("build" in msg and ("lint" in msg or "test" in msg))
            if has_deps:
                RESULTS.append((name, "PASS", f"deps reflected: {msg[:150]}"))
            else:
                RESULTS.append((name, "FAIL", f"no dep info in msg: {msg[:200]}"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Test 2: Non-existent task
# ------------------------------------------------------------------
async def test_nonexistent_task():
    name = "Test2: Non-existent task"
    try:
        async with websockets.connect(WS_URL) as ws:
            await send_json(ws, "/run nonexistent")
            msg = await recv_with_timeout(ws, timeout=10)
            if "not found" in msg.lower() or "nonexistent" in msg.lower() or "unknown" in msg.lower():
                RESULTS.append((name, "PASS", f"got error msg: {msg[:120]}"))
            else:
                RESULTS.append((name, "FAIL", f"unexpected msg: {msg[:200]}"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Test 3: 5 concurrent clients in same room, 1 sends, 4 receive
# ------------------------------------------------------------------
async def test_concurrent_clients():
    name = "Test3: 5 concurrent clients broadcast"
    received = []

    async def receiver(idx):
        async with websockets.connect(WS_URL + "?room=concurrent") as ws:
            try:
                msg = await recv_with_timeout(ws, timeout=10)
                received.append((idx, msg))
            except asyncio.TimeoutError:
                pass

    try:
        tasks = [asyncio.create_task(receiver(i)) for i in range(4)]
        async with websockets.connect(WS_URL + "?room=concurrent") as sender:
            await asyncio.sleep(0.5)  # wait for receivers to connect
            await send_json(sender, "hello-all")
            await asyncio.gather(*tasks)

        if len(received) == 4:
            RESULTS.append((name, "PASS", "all 4 receivers got the message"))
        else:
            RESULTS.append((name, "FAIL", f"only {len(received)}/4 receivers got message"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Test 4: Multi-room isolation
# ------------------------------------------------------------------
async def test_room_isolation():
    name = "Test4: Multi-room isolation"

    # Each listener collects one message then exits
    async def listen_one(room):
        async with websockets.connect(WS_URL + f"?room={room}") as ws:
            try:
                return await recv_with_timeout(ws, timeout=5)
            except asyncio.TimeoutError:
                return None

    try:
        # Start listeners first
        t_r1 = asyncio.create_task(listen_one("isol_room1"))
        t_r2 = asyncio.create_task(listen_one("isol_room2"))

        await asyncio.sleep(0.5)

        # Send one message to each room
        async with websockets.connect(WS_URL + "?room=isol_room1") as s1:
            await send_json(s1, "msg-from-room1")

        async with websockets.connect(WS_URL + "?room=isol_room2") as s2:
            await send_json(s2, "msg-from-room2")

        r1_msg, r2_msg = await asyncio.gather(t_r1, t_r2)

        r1_ok = r1_msg is not None and "room1" in r1_msg
        r2_ok = r2_msg is not None and "room2" in r2_msg
        cross_leak = (r1_msg is not None and "room2" in r1_msg) or \
                     (r2_msg is not None and "room1" in r2_msg)

        if r1_ok and r2_ok and not cross_leak:
            RESULTS.append((name, "PASS", f"each room got own msg, no cross-leak"))
        else:
            RESULTS.append((name, "FAIL",
                f"r1={r1_msg!r:.80} r2={r2_msg!r:.80} cross={cross_leak}"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Test 5: Quick connect/send/disconnect stability
# ------------------------------------------------------------------
async def test_quick_disconnect():
    name = "Test5: Quick connect/send/disconnect stability"
    try:
        async with websockets.connect(WS_URL + "?room=stability") as stable_ws:
            # 3 fast clients connect, send, disconnect
            for i in range(3):
                async with websockets.connect(WS_URL + "?room=stability") as fast:
                    await send_json(fast, f"fast-msg-{i}")
                # fast ws closed here; drain stable_ws
                try:
                    await asyncio.wait_for(stable_ws.recv(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass

            # Now send a probe message from stable_ws to itself
            await asyncio.sleep(0.3)
            await send_json(stable_ws, "probe-alive")
            msg = await recv_with_timeout(stable_ws, timeout=5)
            if "probe-alive" in msg:
                RESULTS.append((name, "PASS", "server stable after rapid connect/disconnect"))
            else:
                RESULTS.append((name, "FAIL", f"unexpected probe reply: {msg!r:.120}"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Test 6: /run result broadcast to all 3 in room
# ------------------------------------------------------------------
async def test_run_broadcast():
    name = "Test6: /run result broadcast to all room members"
    received = {}

    async def listener(idx):
        async with websockets.connect(WS_URL + "?room=runroom") as ws:
            try:
                msg = await recv_with_timeout(ws, timeout=60)
                received[idx] = msg
            except asyncio.TimeoutError:
                pass

    try:
        tasks = [asyncio.create_task(listener(i)) for i in range(2)]
        async with websockets.connect(WS_URL + "?room=runroom") as sender:
            await asyncio.sleep(0.5)
            await send_json(sender, "/run build")
            try:
                sender_msg = await recv_with_timeout(sender, timeout=60)
                received["sender"] = sender_msg
            except asyncio.TimeoutError:
                pass
            await asyncio.gather(*tasks)

        total = len(received)
        if total == 3:
            RESULTS.append((name, "PASS", "all 3 clients received /run build result"))
        else:
            first_vals = list(received.values())[:2]
            RESULTS.append((name, "FAIL", f"only {total}/3 received. sample={first_vals}"))
    except Exception as e:
        RESULTS.append((name, "FAIL", str(e)))

# ------------------------------------------------------------------
# Main
# ------------------------------------------------------------------
async def main():
    print("=== chatrunner deep integration test ===\n")
    await test_dag_chain()
    await test_nonexistent_task()
    await test_concurrent_clients()
    await test_room_isolation()
    await test_quick_disconnect()
    await test_run_broadcast()

    print("\n--- RESULTS ---")
    all_pass = True
    for test_name, status, detail in RESULTS:
        mark = "PASS" if status == "PASS" else "FAIL"
        print(f"[{mark}] {test_name}")
        print(f"       {detail}")
        if status != "PASS":
            all_pass = False

    print()
    print("All tests PASSED" if all_pass else "Some tests FAILED")
    return 0 if all_pass else 1

if __name__ == "__main__":
    code = asyncio.run(main())
    sys.exit(code)
