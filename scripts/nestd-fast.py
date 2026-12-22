#!/usr/bin/env python3
"""Thin nestd CLI client (v1.2.0 default fast path).
One python3 process, stdlib only: POST /operator/cli, HMAC sign
with NESTD_OPERATOR_SECRET or $NESTD_STORE_DIR/operator.secret.
Falls back to ./bin/nestd escript when daemon unreachable."""
import hashlib, hmac, json, os, sys, time, urllib.request, uuid

def main(argv):
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if not argv or argv[0] in ("dev", "help", "--help"):
        os.execv(os.path.join(root, "bin", "nestd"),
                 ["nestd"] + (argv or ["help"]))
    port = os.environ.get("NESTD_HTTP_PORT", "8787")
    body = json.dumps({"args": argv}).encode()
    headers = {"Content-Type": "application/json"}
    secret = os.environ.get("NESTD_OPERATOR_SECRET")
    if not secret:
        store = os.environ.get("NESTD_STORE_DIR", os.path.join(root, "data"))
        try:
            secret = open(os.path.join(store, "operator.secret")).read().strip()
        except OSError:
            secret = None
    if secret:
        ts, nonce = str(int(time.time())), "cli-" + uuid.uuid4().hex
        payload = "\n".join(["POST", "/operator/cli", ts, nonce,
                             hashlib.sha256(body).hexdigest()])
        sig = hmac.new(secret.encode(), payload.encode(),
                       hashlib.sha256).hexdigest()
        headers.update({"x-nestd-ts": ts, "x-nestd-nonce": nonce,
                        "x-nestd-signature": sig})
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/operator/cli", data=body, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            r = json.load(resp)
    except Exception:
        os.execv(os.path.join(root, "bin", "nestd"), ["nestd"] + argv)
    if r.get("ok"):
        print(r.get("output", ""))
        return 0
    print("error:", r.get("error", ""))
    return 1

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
