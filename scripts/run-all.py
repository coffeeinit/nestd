#!/usr/bin/env python3
"""Code-mode runner: ONE script runs all checks in code.
Edit CHECKS. Only summary + failure tails print. Exit 0 pass / 1 fail / 2 config.
Usage: run-all.py [--only a,b] [--jobs N] [--list] [--tail N]
"""
import argparse, concurrent.futures, json, subprocess, sys, time

# name, command, timeout_s  -- edit per project
CHECKS = [
    ("separate", ["bash", "scripts/test-separate.sh"], 900),
    ("make-test", ["make", "test"], 900),
    ("parity", ["make", "parity"], 900),
    ("test-cmds", ["bash", "scripts/test-cmds.sh"], 900),
    ("prod-check", ["bash", "scripts/prod-check.sh"], 1800),
    ("bench", ["bash", "scripts/bench-all.sh"], 900),
    ("readme-examples", ["python3", "scripts/verify-readme.py"], 120),
]

def run_one(name, cmd, timeout, tail):
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        out, rc = (p.stdout + p.stderr), p.returncode
    except subprocess.TimeoutExpired as e:
        out, rc = ((e.stdout or b"").decode(errors="replace") if isinstance(e.stdout, bytes) else (e.stdout or "")) + f"\nTIMEOUT {timeout}s", 124
    except Exception as e:
        out, rc = f"ERROR {e}", 2
    ms = int((time.monotonic() - t0) * 1000)
    return {"name": name, "pass": rc == 0, "rc": rc, "ms": ms,
            "tail": "\n".join(out.splitlines()[-tail:]) if rc else ""}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--jobs", type=int, default=1)
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--tail", type=int, default=30)
    a = ap.parse_args()
    checks = CHECKS
    if a.only:
        want = {x.strip() for x in a.only.split(",") if x.strip()}
        checks = [c for c in CHECKS if c[0] in want]
        missing = want - {c[0] for c in checks}
        if missing:
            print(json.dumps({"error": f"unknown checks: {sorted(missing)}"})); return 2
    if a.list:
        print("\n".join(c[0] for c in checks)); return 0
    if not checks:
        print(json.dumps({"error": "no checks"})); return 2
    t0 = time.monotonic()
    if a.jobs > 1:
        with concurrent.futures.ThreadPoolExecutor(a.jobs) as ex:
            results = list(ex.map(lambda c: run_one(*c, a.tail), checks))
    else:
        results = [run_one(*c, a.tail) for c in checks]
    results.sort(key=lambda r: r["name"])
    for r in results:
        print(f"{'PASS' if r['pass'] else 'FAIL'} {r['name']} {r['ms']}ms rc={r['rc']}")
        if not r["pass"] and r["tail"]:
            print("  " + r["tail"].replace("\n", "\n  "))
    failed = [r["name"] for r in results if not r["pass"]]
    print(json.dumps({"pass": len(results) - len(failed), "fail": len(failed),
                      "failed": failed, "ms": int((time.monotonic() - t0) * 1000)}))
    return 1 if failed else 0

if __name__ == "__main__":
    sys.exit(main())
