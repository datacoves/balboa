"""Build .excalidraw scenes in the Balboa house style.

Import this from a short build script, lay out boxes on a grid, connect them with arrows,
and save. The result opens and edits in Excalidraw (excalidraw.com or the VS Code extension);
render it to PNG with render_png.py.

    import sys; sys.path.insert(0, ".claude/skills/excalidraw-diagram/scripts")
    from excalidraw_scene import Scene

    s = Scene("How a change reaches production", subtitle="One line that says what to notice")
    s.box("feat", "feature/*", x=0, y=0, color="primary", mono=True)
    s.box("rel", "release/*", x=320, y=0, color="info", mono=True)
    s.box("main", "main", x=640, y=0, color="success", mono=True)
    s.arrow("feat", "rel", label="PR")
    s.arrow("rel", "main", label="PR")
    s.save("docs/diagrams/change-to-production.excalidraw")

Coordinates are in pixels, x to the right and y down. Only relative positions matter: the
title is centered over the content when the scene is saved.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

# (stroke, fill) pairs from the Datacoves light theme, the same palette as the Atlas diagrams.
# Pick a color by meaning, not decoration.
PALETTE = {
    "primary": ("#4338F2", "#EEF0FF"),    # indigo: the main path, the thing being explained
    "blue": ("#0F2BFF", "#E5E9FF"),       # blue: main / production / a second actor
    "info": ("#1FA9E8", "#E4F4FC"),       # cyan: lookups, metadata, automated steps
    "success": ("#21B66F", "#EEF8F2"),    # green: success, the end state
    "warning": ("#E59A2C", "#FFF6E8"),    # amber: decisions, gates, caution
    "danger": ("#E5484D", "#FDECEC"),     # red: failure paths, things that get dropped
    "accent": ("#7C00FC", "#F1E7FE"),     # purple: external systems (Airflow, Snowflake, ...)
    "neutral": ("#697089", "#E7EAF3"),    # gray: notes, files, supporting details
    "container": ("#151A3A", "#F8F9FC"),  # ink outline, near-white fill: groups other boxes
}
INK = "#151A3A"    # main text and arrows
MUTED = "#697089"  # subtitles, section headings, arrow labels, captions

SANS = 6  # Nunito: bundled with Excalidraw, so it renders the same everywhere
MONO = 3  # Cascadia: for branch names, file paths, commands
LINE_HEIGHT = 1.25

# Average glyph width as a fraction of the font size, used to size boxes and text elements.
_CHAR_WIDTH = {SANS: 0.56, MONO: 0.6}


def _num(key: str, salt: str) -> int:
    """Stable pseudo-random int, so rebuilding a scene gives a clean git diff."""
    return int(hashlib.sha1(f"{key}:{salt}".encode()).hexdigest()[:8], 16) % 2_000_000_000


def text_size(text: str, size: int, family: int = SANS) -> tuple[float, float]:
    lines = text.split("\n")
    width = max(len(line) for line in lines) * size * _CHAR_WIDTH[family]
    return round(width, 1), round(len(lines) * size * LINE_HEIGHT, 2)


class Scene:
    def __init__(self, title: str, subtitle: str | None = None):
        self.title = title
        self.subtitle = subtitle
        self.elements: list[dict] = []
        self._by_id: dict[str, dict] = {}

    # ---------------------------------------------------------------- elements

    def _base(self, id: str, type: str, x: float, y: float, w: float, h: float, **kw) -> dict:
        if id in self._by_id:
            raise ValueError(f"duplicate element id: {id}")
        el = {
            "id": id, "type": type, "x": x, "y": y, "width": w, "height": h, "angle": 0,
            "strokeColor": INK, "backgroundColor": "transparent", "fillStyle": "solid",
            "strokeWidth": 2, "strokeStyle": "solid", "roughness": 0, "opacity": 100,
            "groupIds": [], "frameId": None, "roundness": None,
            "seed": _num(id, "seed"), "version": 1, "versionNonce": _num(id, "nonce"),
            "isDeleted": False, "boundElements": [], "updated": 1, "link": None, "locked": False,
        }
        el.update(kw)
        self.elements.append(el)
        self._by_id[id] = el
        return el

    def _text_el(self, id, text, x, y, w, h, size, family, color, align, container=None):
        return self._base(
            id, "text", x, y, w, h, strokeColor=color, text=text, originalText=text,
            fontSize=size, fontFamily=family, textAlign=align,
            verticalAlign="middle" if container else "top",
            containerId=container, lineHeight=LINE_HEIGHT, autoResize=container is None,
        )

    def box(self, id: str, label: str = "", x: float = 0, y: float = 0, w: float | None = None,
            h: float | None = None, color: str = "primary", mono: bool = False, size: int = 16,
            dashed: bool = False, shape: str = "rectangle") -> dict:
        """A labeled box. Width and height grow to fit the label if not given.

        Use "\\n" in the label for line breaks. shape can be rectangle, ellipse or diamond.
        """
        family = MONO if mono else SANS
        tw, th = text_size(label, size, family) if label else (0, 0)
        pad = 2.0 if shape == "diamond" else 1.0
        w = w or max(160, round((tw + 48) * pad / 10) * 10)
        h = h or max(56, round((th + 28) * pad / 2) * 2)
        stroke, fill = PALETTE[color]
        el = self._base(id, shape, x, y, w, h, strokeColor=stroke, backgroundColor=fill,
                        strokeStyle="dashed" if dashed else "solid")
        if label:
            tid = f"{id}__text"
            self._text_el(tid, label, x + (w - tw) / 2, y + (h - th) / 2, tw, th, size, family,
                          INK, "center", container=id)
            el["boundElements"].append({"id": tid, "type": "text"})
        return el

    def container(self, id: str, label: str, x: float, y: float, w: float, h: float,
                  mono: bool = False, size: int = 17) -> dict:
        """A group outline with its label at the top. Draw it before the boxes inside it."""
        stroke, fill = PALETTE["container"]
        el = self._base(id, "rectangle", x, y, w, h, strokeColor=stroke, backgroundColor=fill)
        family = MONO if mono else SANS
        tw, th = text_size(label, size, family)
        self._text_el(f"{id}__label", label, x + (w - tw) / 2, y + 16, tw, th, size, family,
                      INK, "center")
        return el

    def text(self, id: str, text: str, x: float, y: float, size: int = 14,
             color: str = MUTED, mono: bool = False, align: str = "left") -> dict:
        """Free text: section headings, captions, notes. x is the left edge for align="left",
        the center for "center" and the right edge for "right"."""
        family = MONO if mono else SANS
        tw, th = text_size(text, size, family)
        left = {"left": x, "center": x - tw / 2, "right": x - tw}[align]
        return self._text_el(id, text, left, y, tw, th, size, family, color, align)

    def arrow(self, src: str, dst: str, label: str | None = None, dashed: bool = False,
              color: str = INK, both: bool = False, id: str | None = None) -> dict:
        """Connect two boxes. Picks the facing sides; draws a straight line when the boxes
        overlap on that axis and a right-angle (elbow) line otherwise. Both ends are bound to
        the boxes, so the arrow follows them when you move them in Excalidraw."""
        a, b = self._by_id[src], self._by_id[dst]
        points = _route(a, b)
        x0, y0 = points[0]
        rel = [[round(px - x0, 1), round(py - y0, 1)] for px, py in points]
        xs, ys = [p[0] for p in rel], [p[1] for p in rel]
        aid = id or f"{src}__to__{dst}"
        el = self._base(
            aid, "arrow", x0, y0, max(xs) - min(xs), max(ys) - min(ys), strokeColor=color,
            strokeStyle="dashed" if dashed else "solid", points=rel, lastCommittedPoint=None,
            startArrowhead="triangle" if both else None, endArrowhead="triangle", elbowed=False,
            startBinding={"elementId": src, "focus": 0, "gap": 1},
            endBinding={"elementId": dst, "focus": 0, "gap": 1},
        )
        a["boundElements"].append({"id": aid, "type": "arrow"})
        b["boundElements"].append({"id": aid, "type": "arrow"})
        if label:
            self._arrow_label(f"{aid}__label", label, points)
        return el

    def _arrow_label(self, id, label, points):
        # Label the longest segment: above it if horizontal, to its right if vertical.
        segs = list(zip(points, points[1:]))
        (x1, y1), (x2, y2) = max(segs, key=lambda s: abs(s[1][0] - s[0][0]) + abs(s[1][1] - s[0][1]))
        tw, th = text_size(label, 13)
        if y1 == y2:
            self._text_el(id, label, (x1 + x2) / 2 - tw / 2, y1 - th - 6, tw, th, 13, SANS, MUTED, "center")
        else:
            self._text_el(id, label, x1 + 8, (y1 + y2) / 2 - th / 2, tw, th, 13, SANS, MUTED, "left")

    # ---------------------------------------------------------------- output

    def _add_titles(self):
        if not self.elements:
            raise ValueError("the scene is empty")
        left = min(e["x"] for e in self.elements)
        right = max(e["x"] + e["width"] for e in self.elements)
        top = min(e["y"] for e in self.elements)
        center = (left + right) / 2
        y = top - 40
        if self.subtitle:
            self.text("subtitle", self.subtitle, center, y, size=15, align="center")
            y -= 42
        self.text("title", self.title, center, y, size=26, color=INK, align="center")

    def to_dict(self) -> dict:
        if "title" not in self._by_id:
            self._add_titles()
        # Excalidraw draws in list order: keep text and arrows above the boxes they overlap.
        order = {"rectangle": 0, "ellipse": 0, "diamond": 0, "arrow": 1, "text": 2}
        elements = sorted(self.elements, key=lambda e: order.get(e["type"], 0))
        return {
            "type": "excalidraw", "version": 2, "source": "balboa",
            "elements": elements,
            "appState": {"viewBackgroundColor": "#ffffff", "gridSize": None},
            "files": {},
        }

    def save(self, path: str | Path) -> Path:
        path = Path(path)
        if path.suffix != ".excalidraw":
            raise ValueError("save to a .excalidraw file")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), indent=2) + "\n")
        return path


def _route(a: dict, b: dict) -> list[tuple[float, float]]:
    """Absolute points from a's edge to b's edge."""
    ax1, ay1, ax2, ay2 = a["x"], a["y"], a["x"] + a["width"], a["y"] + a["height"]
    bx1, by1, bx2, by2 = b["x"], b["y"], b["x"] + b["width"], b["y"] + b["height"]
    acx, acy, bcx, bcy = (ax1 + ax2) / 2, (ay1 + ay2) / 2, (bx1 + bx2) / 2, (by1 + by2) / 2

    if bx1 >= ax2 or bx2 <= ax1:  # side by side: leave from the facing vertical sides
        sx, ex = (ax2, bx1) if bx1 >= ax2 else (ax1, bx2)
        lo, hi = max(ay1, by1), min(ay2, by2)
        if hi - lo >= 16:  # enough vertical overlap for a straight line
            y = (lo + hi) / 2
            return [(sx, y), (ex, y)]
        if by1 >= ay2 or by2 <= ay1:  # diagonal: go across, then turn into b's top or bottom
            return [(sx, acy), (bcx, acy), (bcx, by1 if by1 >= ay2 else by2)]
        mid = (sx + ex) / 2
        return [(sx, acy), (mid, acy), (mid, bcy), (ex, bcy)]

    # stacked: leave from the facing horizontal sides
    sy, ey = (ay2, by1) if by1 >= ay2 else (ay1, by2)
    lo, hi = max(ax1, bx1), min(ax2, bx2)
    if hi - lo >= 16:
        x = (lo + hi) / 2
        return [(x, sy), (x, ey)]
    mid = (sy + ey) / 2
    return [(acx, sy), (acx, mid), (bcx, mid), (bcx, ey)]
