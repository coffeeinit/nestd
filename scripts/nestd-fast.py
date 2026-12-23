#!/usr/bin/env python3
"""Thin nestd CLI client (fast path).
One python3 process, stdlib only: POST /operator/cli, HMAC sign
with NESTD_OPERATOR_SECRET or $NESTD_STORE_DIR/operator.secret.
Falls back to ./bin/nestd escript ONLY on connect-refused before
sending (daemon not running). Any HTTP response/timeout after
send is a hard error: the command may already have executed.
NESTD_DAEMON=0 forces the escript path."""
import errno, hashlib, hmac, json, os, socket, sys, time, urllib.error
import urllib.request, uuid

def fallback(root, argv):
    os.execv(os.path.join(root, "bin", "nestd"), ["nestd"] + argv)

def main(argv):
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if not argv or argv[0] in ("dev", "help", "--help"):
        fallback(root, argv or ["help"])
    if os.environ.get("NESTD_DAEMON") == "0":
        fallback(root, argv)
    port = os.environ.get("NESTD_HTTP_PORT", "8787")
    # Probe connect first: refused = daemon absent, safe fallback.
    try:
        probe = socket.create_connection(("127.0.0.1", int(port)), 0.25)
        probe.close()
    except ConnectionRefusedError:
        fallback(root, argv)
    except OSError as e:
        print(f"error: daemon connect: {e}", file=sys.stderr)
        return 1
    body = json.dumps({"args": argv}).encode()
    headers = {"Content-Type": "application/json"}
    secret = os.environ.get("NESTD_OPERATOR_SECRET")
    if not secret:
        store = os.environ.get("NESTD_STORE_DIR", os.path.join(root, "data"))
        try:
            with open(os.path.join(store, "operator.secret")) as f:
                secret = f.read().strip()
        except OSError:
            secret = None
    if secret:
        # Audience = daemon node id (cross-node replay guard),
        # from the unauthenticated health endpoint.
        node = os.environ.get("NESTD_NODE_ID", "node1")
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/.well-known/nestd/health",
                    timeout=2) as resp:
                node = json.load(resp).get("node") or node
        except Exception:
            pass
        ts, nonce = str(int(time.time())), "cli-" + uuid.uuid4().hex
        payload = "\n".join(["POST", "/operator/cli", ts, nonce, node,
                             hashlib.sha256(body).hexdigest()])
        sig = hmac.new(secret.encode(), payload.encode(),
                       hashlib.sha256).hexdigest()
        headers.update({"x-nestd-ts": ts, "x-nestd-nonce": nonce,
                        "x-nestd-signature": sig})
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/operator/cli", data=body, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            status = resp.status
            r = json.load(resp)
    except urllib.error.HTTPError as e:
        print(f"error: http {e.code}", file=sys.stderr)
        return 1
    except Exception as e:
        # Timeout/reset after send: never re-run standalone.
        print(f"error: daemon request failed: {e}", file=sys.stderr)
        return 1
    if status != 200:
        print(f"error: http {status}", file=sys.stderr)
        return 1
    if r.get("ok"):
        print(r.get("output", ""))
        return 0
    print("error:", r.get("error", ""), file=sys.stderr)
    return 1

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
