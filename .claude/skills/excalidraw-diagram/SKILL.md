---
name: excalidraw-diagram
description: Create or update an Excalidraw diagram (.excalidraw source plus a rendered .png) to embed in a Markdown file. Use when the user asks for a diagram, flow chart, architecture or process picture for docs or a README, asks for an Excalidraw diagram, or wants a .excalidraw file re-rendered to PNG.
---

# Excalidraw diagrams for Markdown docs

Each diagram is two committed files with the same name:

- `<name>.excalidraw`: the source. Anyone can open and edit it in Excalidraw (the VS Code
  Excalidraw extension or excalidraw.com).
- `<name>.png`: what the Markdown file shows. Always re-render it after the source changes.

Use Mermaid instead when the diagram is simple and should live as text inside the Markdown
(a short sequence or a small flow chart). Use this skill when layout and look matter.

## Where the files go

Put both files in a `diagrams/` folder next to the Markdown file that uses them, named with a
lowercase, hyphenated slug of what the diagram shows. In this repo, `docs/` already does this:

```
docs/
  airflow_development_branch.md
  diagrams/
    airflow-development-branch.excalidraw
    airflow-development-branch.png
```

Embed the PNG with a relative link, and add a comment that points editors to the source:

```markdown
![How airflow_development is built](diagrams/airflow-development-branch.png)

<!-- Source: diagrams/airflow-development-branch.excalidraw. Edit it in Excalidraw, then re-render the PNG. -->
```

## Workflow

### 1. Plan the content

Before drawing, decide what the reader should take away and write it as the title and a
one-line subtitle. Keep it to roughly 4 to 15 boxes. Use the terms the surrounding docs use,
and check names (branches, folders, schemas, DAGs) against the repo rather than guessing.

### 2. Build the scene

Write a short Python script in the session's scratchpad (not in the repo) that uses
`scripts/excalidraw_scene.py`. It applies the house style: crisp boxes with solid fills,
Nunito for text and Cascadia for code, and the Datacoves brand palette.

```python
import sys
sys.path.insert(0, ".claude/skills/excalidraw-diagram/scripts")
from excalidraw_scene import Scene

s = Scene("How a change reaches production",
          subtitle="Feature branches go through a release branch before main")
s.box("feat", "feature/*", x=0, y=0, color="primary", mono=True)
s.box("rel", "release/*", x=320, y=0, color="info", mono=True)
s.box("main", "main", x=640, y=0, color="blue", mono=True)
s.box("prod", "Production\nblue-green deploy", x=640, y=150, color="success")
s.arrow("feat", "rel", label="PR")
s.arrow("rel", "main", label="PR")
s.arrow("main", "prod", label="merge")
s.save("docs/diagrams/change-to-production.excalidraw")
```

Run it with `python3 <script>` from the repo root. The API:

| Call | Draws |
|---|---|
| `Scene(title, subtitle=None)` | The scene. The title and subtitle are centered above the content when saved. |
| `box(id, label, x, y, w=None, h=None, color="primary", mono=False, size=16, dashed=False, shape="rectangle")` | A labeled box. It grows to fit the label. Use `\n` for line breaks. `shape` can be `ellipse` or `diamond`. |
| `container(id, label, x, y, w, h)` | A group outline with its label at the top. Call it before the boxes inside it, and leave about 60 px at the top for the label. |
| `arrow(src, dst, label=None, dashed=False, both=False)` | An arrow between two boxes, bound to both so it follows them when someone moves them in Excalidraw. Straight when the boxes line up, right-angled otherwise. |
| `text(id, text, x, y, size=14, align="left")` | Free text for section headings, captions and notes, in a muted gray. |

Colors carry meaning. Use them consistently within a diagram:

| `color` | Use for |
|---|---|
| `primary` (indigo) | The main path, the thing the diagram is about |
| `blue` | `main`, production, or a second actor |
| `info` (cyan) | Automated steps, lookups, metadata |
| `success` (green) | Success, the end state |
| `warning` (amber) | Decisions, gates, approvals |
| `danger` (red) | Failure paths, things that get dropped or deleted |
| `accent` (purple) | External systems such as Airflow, Snowflake or GitHub |
| `neutral` (gray) | Files, notes, supporting details; `dashed=True` for optional or virtual things |

Layout rules:

- Lay boxes out on a grid: columns about 320 px apart and rows about 150 px apart. Flow goes left
  to right or top to bottom.
- Only connect boxes that are next to each other in a row or column, or that have a clear
  path between them. Arrows don't route around boxes, so a long arrow can cut through one.
  Move boxes instead.
- Use `mono=True` for code: branch names, file paths, commands, database and schema names.
- Keep labels short: 2 to 5 words, with an optional second line for detail.

### 3. Render the PNG

```bash
.claude/skills/excalidraw-diagram/scripts/render_png.py docs/diagrams/<name>.excalidraw
```

It runs with `uv` and writes `<name>.png` next to the source at 2x scale. It renders with
Excalidraw's own exporter in headless Chromium, so the PNG matches what the file shows in
Excalidraw. It needs network access to load Excalidraw and its fonts from esm.sh; the scene
itself never leaves the machine. The first run downloads Chromium (about 130 MB). Pass several
files to render them together.

### 4. Look at the PNG and fix it

**Always open the PNG with the Read tool before you call the diagram done.** Check for:

- lines that cross a box or run through text
- text that overflows its box or overlaps other text
- arrow labels that sit on the wrong line
- uneven spacing or a crowded area

Fix the layout in the build script, save, re-render and look again. Repeat until it is clean.

### 5. Hand it over

Add the image link and source comment to the Markdown file, and commit the `.excalidraw` and
`.png` together. Tell the user they can fine-tune the layout by opening the `.excalidraw` file
in Excalidraw, and that the PNG must be re-rendered after any change.

## Updating an existing diagram

The `.excalidraw` file is the source of truth, because people may have edited it in Excalidraw.
Change it in place (load the JSON, edit the elements, write it back) rather than rebuilding it
from a script, unless the user wants a redesign. Then re-render and check the PNG as above.
