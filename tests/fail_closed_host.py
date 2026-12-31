"""Actual CPA host, synthetic credentials and closed loopback CONNECT proxy only."""
import json
from pathlib import Path
import runpy
import sys
import tempfile

HERE = Path(__file__).resolve().parent
fixture = runpy.run_path(str(HERE / "affinity_host.py"))
host = fixture["host"]


def run(exe, library, root):
    # Each scenario starts independently with multiple eligible fixture accounts.
    for text, expected, stream in [
        ("verify manually", 403, False),
        ("sign-in expired", 401, False),
        ("rate limit", 429, False),
        ("unknown server result", 502, True),
        ("premature eof", 502, True),
    ]:
        with tempfile.TemporaryDirectory(dir=root) as path:
            scenario = Path(path)
            work = fixture["Work"]()
            with host["fixture"](scenario) as stub:
                stub.native_handler = work
                lab = fixture["Lab"](scenario, exe, fixture_server=stub)
                lab.positive_retries = True
                seed = fixture["account"]("alpha")
                seed.pop("updated_at")
                (lab.auths / "doubaowork-alpha.json").write_text(json.dumps(seed))
                host["RELAY"]["create"](scenario / "profile", 1, native_tools=True)
                extra = json.loads((scenario / "profile/config.yaml").read_text())["plugins"]["configs"]["doubaowork"]
                extra.pop("state_dir")
                extra["bridge_connector_id"] = fixture["BRIDGE"]
                # These are fixture accounts only, not real service credentials.
                with lab.start("terminal", host["NEW"], library, extra=extra):
                    imported = lab.api(host["BASE"] + "import", {"records": [
                        fixture["account"]("beta"), fixture["account"]("gamma")]})
                    assert imported["added"] == 2, imported
                    fixture["wait_for_catalogs"](stub)
                with lab.restart():
                    fixture["wait_for_catalogs"](stub)
                    assert len(list((scenario / "terminal/auths").glob("*.json"))) == 3
                    code, raw = lab.call(host["CHAT"], {"model": host["MODEL"],
                        "messages": [fixture["user"](text)], "stream": stream}, session="terminal")
                    assert (code == expected or stream and code == 200 and str(expected).encode() in raw), (code, raw[:400])
                    assert len(work.requests) == 1, (text, len(work.requests))
                    print(f"PASS {expected}: positive CPA retries, three fixture accounts, one upstream request", flush=True)
                assert not work.errors and not stub.unknown and not stub.checkins and not stub.ark_posts


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        sys.exit("Usage: python3 -I tests/fail_closed_host.py CPA_BINARY doubaowork.so")
    with tempfile.TemporaryDirectory(prefix="dw-closed-") as root:
        run(Path(sys.argv[1]).resolve(strict=True), Path(sys.argv[2]).resolve(strict=True), Path(root))
