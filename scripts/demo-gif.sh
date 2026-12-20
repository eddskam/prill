#!/usr/bin/env bash
# Records the README's demo GIF: Playwright drives the web app through the
# golden path (web/demo/demo.spec.ts) and records a video; ffmpeg turns it
# into docs/media/demo.gif. Needs `make dev` running, and ffmpeg.
set -euo pipefail
cd "$(dirname "$0")/.."
command -v ffmpeg >/dev/null || { echo "ffmpeg is missing (macOS: brew install ffmpeg)" >&2; exit 1; }
curl -sf "${E2E_BASE_URL:-http://localhost:5173}" >/dev/null || { echo "start \`make dev\` first" >&2; exit 1; }

FPS=${DEMO_FPS:-10}
WIDTH=${DEMO_WIDTH:-960}
OUT=docs/media/demo.gif

rm -rf web/demo-results
(cd web && npx playwright install chromium >/dev/null && npx playwright test -c playwright.demo.config.ts)
video=$(find web/demo-results -name '*.webm' | head -1)
[[ -n $video ]] || { echo "no video was recorded" >&2; exit 1; }

mkdir -p "$(dirname "$OUT")"
# Two passes: build a palette from the whole video, then map every frame to
# it; much sharper than ffmpeg's default GIF palette.
filters="fps=$FPS,scale=$WIDTH:-1:flags=lanczos"
ffmpeg -loglevel error -y -i "$video" -vf "$filters,palettegen=stats_mode=diff" /tmp/prill-demo-palette.png
ffmpeg -loglevel error -y -i "$video" -i /tmp/prill-demo-palette.png \
  -lavfi "$filters [x]; [x][1:v] paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle" "$OUT"
rm -f /tmp/prill-demo-palette.png
echo "$OUT: $(du -h "$OUT" | cut -f1)"
