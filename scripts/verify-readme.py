#!/usr/bin/env python3
"""Verify README examples against code: scripts exist, CLI
subcommands parse, curl routes exist, tokens/roles sane,
version + test claims match tree. Summary only."""
import pathlib, re, sys
root = pathlib.Path(__file__).resolve().parent.parent
readme = (root / "README.md").read_text()
cli = (root / "src/nestd_cli.erl").read_text()
http = (root / "src/nestd_http.erl").read_text()
app = (root / "src/nestd.app.src").read_text()
fails = []
def chk(cond, msg):
    if not cond: fails.append(msg)

vsn = re.search(r'\{vsn, "([^"]+)"\}', app).group(1)
chk(f"Version **{vsn}" in readme, f"README version != {vsn}")
chk("clean-room" in readme and "not a fork" in readme, "clean-room/not-fork missing")
chk("No Cloudflare Workers" in readme, "workers compat limit missing")
chk("scripts/test-separate.sh" in readme, "separate script not in README")
chk("being added" not in readme, "stale being-added claim")

for s in sorted(set(re.findall(r'bash (scripts/[\w.-]+)', readme))):
    chk((root / s).exists(), f"missing script {s}")
for s in sorted(set(re.findall(r'python3 (scripts/[\w.-]+)', readme))):
    chk((root / s).exists(), f"missing script {s}")

# CLI: every `nestd.sh <cmd> [<sub>]` first tokens must appear
# in nestd_cli parse/help.
known = set(re.findall(r'parse\(\["(\w+)"', cli)) | {"help", "version"}
for m in re.finditer(r'nestd\.sh\s+([a-z][\w-]*)(?:\s+([a-z][\w-]*))?', readme):
    chk(m.group(1) in known, f"unknown CLI cmd {m.group(0)}")
    if m.group(2) and m.group(1) in ("cell","kv","queue","sql","object","deploy","backup"):
        chk(f'"{m.group(2)}"' in cli, f"unknown CLI subcmd {m.group(0)}")

# HTTP: curl paths (strip $B, query, :params) first segment must
# be a route segment in nestd_http.
routes = set(re.findall(r'"/?([a-z][\w-]*)"', http)) | set(re.findall(r'<<"/([a-z][\w-]*)', http))
for m in re.finditer(r'curl[^\n`]*?(?:\$B|localhost:8787)(/[^\s\'"\\]*)', readme):
    path = m.group(1).split("?")[0]
    seg = [x for x in path.split("/") if x and not x.startswith(":")]
    if seg:
        chk(seg[0] in routes, f"unknown HTTP route {path}")

chk("Bearer $NESTD_OPERATOR_SECRET" not in readme,
    "operator secret used as bearer (HMAC only)")
chk("127.0.0.1" in readme, "localhost bind not documented")

if fails:
    print("FAIL readme-examples"); [print(" -", f) for f in fails]; sys.exit(1)
print(f"PASS readme-examples vsn={vsn}")
