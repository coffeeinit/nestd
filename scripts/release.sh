#!/bin/sh
# Build release tarball: ebin beams + nestd.app + appup,
# bin/nestd launcher script (+ escript if built), relup.
# Usage: scripts/release.sh <vsn> <prev_vsn>
set -eu
VSN="${1:?vsn}"; PREV="${2:?prev vsn}"
ROOT="nestd-$VSN"
rm -rf "release/$ROOT"
mkdir -p "release/$ROOT/ebin" "release/$ROOT/bin" "release/$ROOT/releases/$VSN"
cp ebin/*.beam "release/$ROOT/ebin/"
rm -f "release/$ROOT/ebin/make_escript.beam"
cp ebin/nestd.app "release/$ROOT/ebin/"
# appup: hot upgrade instructions. nestd_cell uses {advanced, []}
# so its code_change/4 migrates resident cell state in place.
cat > "release/$ROOT/ebin/nestd.appup" <<EOF
{"$VSN",
 [{"$PREV", [{update, nestd_cell, {advanced, []}, []},
             {load_module, nestd_container, []},
             {load_module, nestd_guest, []},
             {load_module, nestd_docker, []},
             {load_module, nestd_container, []},
             {load_module, nestd_sim, []},
             {load_module, nestd_otlp, []}]}],
 [{"$PREV", [{update, nestd_cell, {advanced, []}, []},
             {load_module, nestd_docker, []},
             {load_module, nestd_container, []},
             {load_module, nestd_sim, []},
             {load_module, nestd_otlp, []}]}]}.
EOF
cat > "release/$ROOT/releases/$VSN/relup" <<EOF
{"$VSN",
 [{"$PREV", [],
   [{load_object_code, {nestd, "$VSN",
                        [nestd_cell, nestd_container, nestd_guest,
                         nestd_docker, nestd_container, nestd_sim,
                         nestd_otlp]}},
    point_of_no_return,
    {suspend, [nestd_cell]},
    {load, [{nestd_cell, brutal_purge, brutal_purge}]},
    {code_change, [{nestd_cell, []}]},
    {resume, [nestd_cell]}]}],
 [{"$PREV", [],
   [{load_object_code, {nestd, "$PREV", [nestd_cell]}},
    point_of_no_return,
    {suspend, [nestd_cell]},
    {load, [{nestd_cell, brutal_purge, brutal_purge}]},
    {code_change, [{nestd_cell, []}]},
    {resume, [nestd_cell]}]}]}.
EOF
cat > "release/$ROOT/bin/nestd" <<'EOF'
#!/bin/sh
# nestd launcher: run from the release tree (ebin beside bin/).
set -eu
DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
exec erl -noshell -pa "$DIR/ebin" \
  -eval 'nestd:main(init:get_plain_arguments()).' -extra "$@"
EOF
chmod +x "release/$ROOT/bin/nestd"
# nestd beam (escript entry) also runs from the release ebin.
cp bin/nestd.src "release/$ROOT/ebin/nestd.erl.src"
if [ -f bin/nestd ]; then cp bin/nestd "release/$ROOT/bin/nestd-escript"; fi
tar -czf "release/nestd-$VSN.tar.gz" -C release "$ROOT"
echo "release/nestd-$VSN.tar.gz"
