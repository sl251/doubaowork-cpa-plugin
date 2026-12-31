"""Offline 3-account CPA test. Reuse the closed CONNECT proxy and native SSE fixtures."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import runpy
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
host = runpy.run_path(str(HERE / "host.py"))
native = runpy.run_path(str(HERE / "native_tools.py"))
sse = native["sse"]
BRIDGE = native["BRIDGE_ID"]
TOOLS = [{"type": "function", "function": {k: v for k, v in t.items() if k != "type"}}
         for t in native["TOOLS_FLAT"]]
USERS = {"alpha", "beta", "gamma"}


def wait_for_catalogs(stub):
    # Lab.restart sees the first ready model. Wait for all three distinct
    # accounts before stopping CPA or asserting multi-account routing.
    with stub.catalog_ready:
        assert stub.catalog_ready.wait_for(lambda: stub.catalog_users == USERS, timeout=8), stub.catalog_users
        stub.catalog_users.clear()


class Lab(host["Lab"]):
    affinity = True
    positive_retries = False

    def restart(self):
        _, conf, env, _ = self.launch
        # CPA can rewrite the management password in YAML on first startup.
        if not hasattr(self, "synthetic_config"):
            self.synthetic_config = json.loads(conf.read_text())
        cfg = self.synthetic_config
        assert cfg["routing"]["session-affinity-ttl"] == "6h"
        assert cfg["routing"]["session-affinity-rebind-on"] == "never"
        assert not cfg["routing"]["session-affinity-subagents"]
        cfg["routing"]["session-affinity"] = self.affinity
        if self.positive_retries:
            cfg["routing"]["retry"].update({"request-retry": 2, "max-retry-credentials": 3, "max-retry-interval": 1})
            cfg["requests"]["streaming"]["bootstrap-retries"] = 2
        conf.write_text(json.dumps(cfg))
        env.update(GOMEMLIMIT="120MiB", GOMAXPROCS="2")
        return super().restart()


class Work(native["NativeWorkStub"]):
    def __init__(self):
        super().__init__()
        self.requests = []
        self.uploads = {}
        self.cleanup_uids = {}
        self.orphan = threading.Event()
        self.blocked = threading.Event()
        self.release = threading.Event()

    def __call__(self, h, path, raw):
        uid = h.headers["Cookie"].split(";")[0].removeprefix("sessionid=fixture-")
        assert uid in USERS
        if path.endswith("/batch_del_user_conv"):
            deletion = json.loads(raw)["uplink_body"]["batch_delete_user_conversation_uplink_body"]
            self.cleanup_uids[deletion["conversation_id"][0]] = uid
        if path.endswith("/upload_tool_call_result"):
            with self.lock:
                self.uploads[json.loads(raw)["tool_result"]["id"]] = uid
        if path != "/chat/completion":
            return super().__call__(h, path, raw)
        try:
            self.complete(h, uid, json.loads(raw))
        except Exception as exc:
            self.errors.append(str(exc))
            raise
        return True

    def complete(self, h, uid, body):
        meta, opt = body["client_meta"], body["option"]
        task = opt["general_task_param"]
        instructions = json.loads(task["task_input_json"])["agents_md"]["files"][0]["content"]
        msg = body["messages"][0]
        text = msg["content_block"][0]["content"]["text_block"]["text"]
        with self.lock:
            number = len(self.requests) + 1
            conv = meta["conversation_id"] or str(3800000000000000 + number)
            self.requests.append((uid, conv, meta, instructions, text, task["runtime_type"]))
        assert opt["need_create_conversation"] == (not meta["conversation_id"])
        assert ("conversation_init_option" in opt) == opt["need_create_conversation"]
        assert ("local_conversation_id" in meta) == opt["need_create_conversation"]
        terminal_status = {"verify manually": 403, "sign-in expired": 401,
                           "unknown server result": 502}.get(text)
        if terminal_status:
            h.send_response(terminal_status)
            h.send_header("Content-Type", "application/json")
            h.end_headers()
            h.wfile.write(b'{}')
            return
        if text == "rate limit":
            h.send_response(429)
            h.send_header("Content-Type", "application/json")
            h.send_header("Retry-After", "30")
            h.end_headers()
            h.wfile.write(b"{}")
            return
        if text == "premature eof":
            h.send_response(200)
            h.send_header("Content-Type", "text/event-stream")
            h.end_headers()
            return
        if text == "hold slot":
            self.blocked.set()
            assert self.release.wait(10)
        q = (meta["last_message_index"] or 0) + 1
        h.send_response(200)
        h.send_header("Content-Type", "text/event-stream")
        h.end_headers()

        def emit(name, data):
            h.wfile.write(sse(name, data))
            h.wfile.flush()

        emit("SSE_ACK", {"ack_client_meta": {"conversation_id": conv, "section_id": "7701",
                                            "local_conversation_id": meta.get("local_conversation_id", "")},
                         "query_list": [{"local_message_id": msg["local_message_id"],
                                        "message_index": str(q), "question_id": str(q)}]})
        emit("STREAM_MSG_NOTIFY", {"meta": {"conversation_id": conv, "section_id": "7701",
                                           "user_type": 2, "index_in_conv": q + 1}})
        answer = "same reply"
        if text.startswith("lookup"):
            sandbox = task["client_option"]["sandbox_id"]
            call = "lookup-" + conv
            ready = threading.Event()
            with self.lock:
                self.comp_waiters[call] = ready
                side = self.side_queues[sandbox]
            side.put(sse("message", {"event_type": 1, "sandbox_id": sandbox, "tool_call": {
                "id": call, "name": "connector.call", "input": json.dumps({
                    "protocol_version": 1, "connector_id": BRIDGE,
                    "remote_tool_name": "lookup_item", "raw_arguments": '{"id":7}'})}}))
            if text == "lookup orphan":
                self.orphan.wait(15)
                return
            assert ready.wait(10), "no result on held stream"
            assert self.uploads[call] == uid
            answer = json.loads(self.uploaded_results[call]["raw_result"])["result"]["content"][0]["text"]
        elif text.startswith("Continue the task"):
            assert "tool_result" in instructions
            assert "offline-result" in instructions
            answer = "recovered"
        emit("CHUNK_DELTA", {"text": answer})
        emit("SSE_REPLY_END", {"end_type": 3})


def ask(lab, sid, messages, *, tools=False, stream=False):
    body = dict(model=host["MODEL"], messages=messages, stream=stream, store=False)
    if tools:
        body["tools"] = TOOLS
    if sid.startswith("cache-"):
        body["prompt_cache_key"] = sid
        sid = None
    code, raw = lab.call(host["CHAT"], body, session=sid)
    assert code == 200, (code, raw[:300])
    if stream:
        assert b"[DONE]" in raw and b"same reply" in raw, raw[:300]
        return {"role": "assistant", "content": "same reply"}
    return json.loads(raw)["choices"][0]["message"]


def user(text):
    return {"role": "user", "content": text}


def result(msg, value):
    return {"role": "tool", "tool_call_id": msg["tool_calls"][0]["id"], "content": value}


def account(uid):
    return dict(host["sample"](uid), device_id=native["DEVICE"], updated_at=1770000000)


def check_large_history(lab, work):
    arguments = json.dumps({"path": "file.txt", "content": "文" * 34134 + "\n末尾"},
                           ensure_ascii=False)
    assert len(arguments.encode()) >= 100 * 1024
    call = {"role": "assistant", "content": None, "tool_calls": [
        {"id": "call_write", "type": "function",
         "function": {"name": "write_file", "arguments": arguments}}]}
    history = [user("write file"), call, result(call, "ok"), user("continue writing")]
    ask(lab, "large-history", history)
    _, _, _, instructions, text, _ = work.requests[-1]
    assert text == "continue writing" and arguments in instructions
    print("PASS large write_file history, full UTF-8 arguments in agents_md",
          len(arguments.encode()), "bytes", flush=True)


def check_queue(lab, work):
    session = "queue-test"
    with ThreadPoolExecutor(max_workers=1) as pool:
        holding = pool.submit(ask, lab, session, [user("hold slot")])
        try:
            assert work.blocked.wait(5)
            conn = http.client.HTTPConnection(host["HOST"], lab.port, timeout=5)
            headers = {"Authorization": "Bearer " + lab.user, "Content-Type": "application/json",
                       "X-Session-Id": session}
            def send(text):
                body = {"model": host["MODEL"], "messages": [user(text)]}
                conn.request("POST", host["CHAT"], json.dumps(body), headers)
            send("timeout")
            response = conn.getresponse()
            raw = response.read()
            assert response.status == 503 and b"queue_timeout" in raw, (response.status, raw[:200])
            assert response.getheader("Retry-After") == "2"
            print("PASS bounded queue 503, Retry-After", response.getheader("Retry-After"), flush=True)
            send("canceled")
            time.sleep(.15)
            conn.close()
            time.sleep(.35)
        finally:
            work.release.set()
        holding.result()
    ask(lab, session, [user("next admission")])
    assert not any(req[4] in ("timeout", "canceled") for req in work.requests)
    print("PASS disconnected waiter skipped, next admission successful", flush=True)


def run(exe, library, root):
    work = Work()
    with host["fixture"](root) as stub:
        stub.native_handler = work
        lab = Lab(root, exe, fixture_server=stub)
        # One bootstrap file lets Lab wait for catalog readiness before imports.
        seed = account("alpha")
        seed.pop("updated_at")
        (lab.auths / "doubaowork-alpha.json").write_text(json.dumps(seed))
        host["RELAY"]["create"](root / "profile", 1, native_tools=True)
        profile = json.loads((root / "profile/config.yaml").read_text())
        extra = profile["plugins"]["configs"]["doubaowork"]
        extra.pop("state_dir")
        extra["bridge_connector_id"] = BRIDGE
        extra.update(cleanup_delay_sec=60, cleanup_interval_sec=60)
        with lab.start("sticky", host["NEW"], library, extra=extra):
            imported = lab.api(host["BASE"] + "import", {"records": [account("beta"), account("gamma")]})
            assert imported["added"] == 2, imported
            wait_for_catalogs(stub)
            files = list((root / "sticky/auths").glob("*.json"))
            assert len(files) == 3
            for f in files:
                data = json.loads(f.read_text())
                if data["uid"] != "alpha":
                    assert data["updated_at"].endswith("Z")
            print("PASS management import and timestamp conversion", flush=True)

        ids = ["session-A", "cache-B", "session-C", "cache-D"]
        histories = {}
        owners = {}
        with lab.restart():
            wait_for_catalogs(stub)
            for i, sid in enumerate(ids):
                history = [user("identical greeting")]
                history.append(ask(lab, sid, history, stream=i == 1))
                histories[sid] = history
                uid, conv, meta, *_ = work.requests[-1]
                assert not meta["conversation_id"]
                owners[sid] = (uid, conv)
            assert {u for u, _ in owners.values()} == USERS, owners
            # Four identical prefixes across three accounts guarantee a shared UID.
            for sid in reversed(ids):
                history = histories[sid]
                history.append(user("lookup " + sid))
                history.append(ask(lab, sid, history, tools=True))
                uid, conv, meta, md, _, runtime = work.requests[-1]
                assert (uid, conv) == owners[sid], (sid, uid, conv, owners)
                assert meta["last_section_id"] == "7701" and meta["last_message_index"] == 2
                assert "Prior Conversation History" not in md and runtime == 2

            def submit(sid):
                history = histories[sid]
                history.append(result(history[-1], "answer-" + sid))
                reply = ask(lab, sid, history, tools=True)
                assert reply["content"] == "answer-" + sid, reply
                history.append(reply)

            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(submit, ids))
            assert len(work.uploads) == len(ids) and len(work.requests) == 8
            for sid in ids:
                history = histories[sid]
                history.append(user("after tools"))
                history.append(ask(lab, sid, history, tools=True))
                uid, conv, meta, md, _, runtime = work.requests[-1]
                assert (uid, conv) == owners[sid] and meta["last_message_index"] == 4
                assert "Prior Conversation History" not in md and runtime == 2
            assert not work.deleted_convs
            print("PASS 3 accounts, 4 interleaved sessions, 4 concurrent uploads, 8 cursor hits",
                  owners, flush=True)

        lab.synthetic_config["plugins"]["configs"]["doubaowork"]["queue_timeout_sec"] = 1
        with lab.restart():
            check_queue(lab, work)
            ask(lab, ids[0], histories[ids[0]] + [user("restart")])
            uid, conv, meta, md, *_ = work.requests[-1]
            if uid == owners[ids[0]][0]:
                assert conv == owners[ids[0]][1] and meta["last_message_index"] == 6
                assert "Prior Conversation History" not in md
            else:
                assert not meta["conversation_id"] and "answer-session-A" in md
            print("PASS restart with account-bound history", flush=True)
            check_large_history(lab, work)
            # Replacing an identical completed prefix queues the old creation
            # for the same minute worker used by idle expiry.
            for _ in range(2):
                ask(lab, "replaced", [user("replace me")])
            victim, kept = work.requests[-2:]
            assert victim[0] == kept[0] and victim[1] != kept[1]
            assert not work.deleted_convs
            until = time.monotonic() + 130
            while not work.deleted_convs and time.monotonic() < until:
                time.sleep(.1)
            assert work.deleted_convs == [victim[1]], work.deleted_convs
            assert work.cleanup_uids == {victim[1]: victim[0]}
            ask(lab, "replaced", [user("replace me"), {"role": "assistant", "content": "same reply"},
                                  user("still live")])
            assert work.requests[-1][1] == kept[1]
            print("PASS real background cleanup, retained cursor still usable", flush=True)
            before = len(work.requests)
            for _ in range(2):
                code, _ = lab.call(host["CHAT"], {"model": host["MODEL"],
                                                 "messages": [user("rate limit")]}, session="replaced")
                assert code == 429, code
            assert len(work.requests) == before + 1
            print("PASS 429 cooldown, 2 client calls, 1 upstream attempt", flush=True)

        lab.affinity = False
        with lab.restart():
            try:
                history = [user("lookup orphan")]
                call = ask(lab, "drift", history, tools=True)
                before = len(work.requests)
                orphan_conv = work.requests[-1][1]
                # Simulate a tool result whose original live turn cannot be found,
                # independently of the host's next account selection.
                call["tool_calls"][0]["id"] = "call-unmatched-fixture"
                code, raw = lab.call(host["CHAT"], dict(model=host["MODEL"],
                    messages=history+[call,result(call,"offline-result")], tools=TOOLS, store=False), session="drift")
                assert code == 409, (code, raw[:200])
                assert len(work.requests) == before and len(work.uploads) == 4
                print("PASS affinity off, unmatched tool result rejected, no upstream replay", flush=True)
            finally:
                work.orphan.set()
            ledger = root / "sticky/state/pending_cleanup.json"
            until = time.monotonic() + 5
            while time.monotonic() < until:
                pending = json.loads(ledger.read_text())
                if pending:
                    break
                time.sleep(.05)
            assert [j["conversation_id"] for j in pending] == [orphan_conv], pending
            assert work.deleted_convs == [victim[1]], work.deleted_convs
        assert not work.errors and not stub.unknown and not stub.checkins and not stub.ark_posts
        print("PASS loopback only, no real credentials")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        sys.exit("Usage: python3 -I tests/affinity_host.py CPA_BINARY doubaowork.so")
    with tempfile.TemporaryDirectory(prefix="dw-affinity-") as tmp:
        run(Path(sys.argv[1]).resolve(strict=True), Path(sys.argv[2]).resolve(strict=True), Path(tmp))
