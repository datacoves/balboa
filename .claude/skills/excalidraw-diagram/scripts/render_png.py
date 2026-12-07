#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.10"
# dependencies = ["playwright>=1.49"]
# ///
"""Render .excalidraw files to PNG with Excalidraw's own exporter.

Writes <name>.png next to each <name>.excalidraw, at 2x scale on a white background, so the
image matches what you see when you open the file in Excalidraw.

    uv run .claude/skills/excalidraw-diagram/scripts/render_png.py docs/diagrams/my-diagram.excalidraw

It runs Excalidraw in headless Chromium and loads it, with its fonts, from esm.sh, so it needs
network access. The first run downloads Chromium (about 130 MB) to ~/.cache/ms-playwright.
"""

import argparse
import base64
import json
import subprocess
import sys
from pathlib import Path

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import sync_playwright

EXCALIDRAW_VERSION = "0.18.1"
REACT_VERSION = "19.1.0"

PAGE = f"""<!doctype html>
<html><head><meta charset="utf-8">
<script>
  window.EXCALIDRAW_ASSET_PATH = "https://esm.sh/@excalidraw/excalidraw@{EXCALIDRAW_VERSION}/dist/prod/";
</script>
<script type="module">
  import {{ exportToBlob }} from
    "https://esm.sh/@excalidraw/excalidraw@{EXCALIDRAW_VERSION}?deps=react@{REACT_VERSION},react-dom@{REACT_VERSION}";
  window.renderScene = async (scene, scale) => {{
    const blob = await exportToBlob({{
      elements: scene.elements,
      files: scene.files || {{}},
      appState: {{ ...(scene.appState || {{}}), exportBackground: true, exportWithDarkMode: false }},
      exportPadding: 32,
      mimeType: "image/png",
      getDimensions: (width, height) => ({{ width: width * scale, height: height * scale, scale }}),
    }});
    const bytes = new Uint8Array(await blob.arrayBuffer());
    let binary = "";
    for (let i = 0; i < bytes.length; i += 0x8000) {{
      binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
    }}
    return btoa(binary);
  }};
  window.excalidrawReady = true;
</script>
</head><body></body></html>
"""


def launch(p):
    try:
        return p.chromium.launch()
    except PlaywrightError as e:
        if "Executable doesn't exist" not in str(e):
            raise
        print("Installing headless Chromium (first run only)...", file=sys.stderr)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], check=True)
        return p.chromium.launch()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+", type=Path, help=".excalidraw files to render")
    parser.add_argument("--scale", type=int, default=2, help="pixel ratio (default: 2)")
    args = parser.parse_args()

    for f in args.files:
        if f.suffix != ".excalidraw" or not f.is_file():
            parser.error(f"not an .excalidraw file: {f}")

    with sync_playwright() as p:
        browser = launch(p)
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.set_content(PAGE)
        try:
            page.wait_for_function("window.excalidrawReady === true", timeout=120_000)
        except PlaywrightError:
            sys.exit(f"Could not load Excalidraw from esm.sh. {' '.join(errors)}")
        # Load the fonts the export uses before the first render, or text can be measured wrong.
        page.evaluate("document.fonts.ready")

        for f in args.files:
            scene = json.loads(f.read_text())
            png = base64.b64decode(page.evaluate("([s, k]) => window.renderScene(s, k)", [scene, args.scale]))
            out = f.with_suffix(".png")
            out.write_bytes(png)
            print(out)
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
