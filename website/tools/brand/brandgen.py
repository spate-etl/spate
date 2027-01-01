#!/usr/bin/env python3
"""Generate the Spate brand assets.

Text is shaped with HarfBuzz and baked to outlines, so the emitted SVGs carry no
font dependency. The symbol and the shaping come from `mark.py`.
"""
import hashlib
import pathlib
import sys
import urllib.request

from fontTools.misc.transform import Transform

import mark
from mark import CODE_FONT, TEXT_FONT

HERE = pathlib.Path(__file__).parent
STATIC = (HERE / ".." / ".." / "static" / "img").resolve()
OUT = STATIC / "brand"

# The artwork is set in Atkinson Hyperlegible Next, and the slide deck also names
# Atkinson Hyperlegible Mono (both SIL Open Font License 1.1). The fonts are
# fetched on demand rather than vendored: the glyphs ship as baked outlines, so
# the repository never redistributes font software and the license surface is
# unchanged. Pinned by digest. A mismatch means the upstream file moved, and the
# artwork is redrawn deliberately.
FONTS = {
    TEXT_FONT: (
        "https://github.com/google/fonts/raw/main/ofl/atkinsonhyperlegiblenext/"
        "AtkinsonHyperlegibleNext%5Bwght%5D.ttf",
        "5a455d1cfa099b601ab70751bb9673e8fe1854dc4500c80e1a220d0d75e31745",
    ),
    CODE_FONT: (
        "https://github.com/google/fonts/raw/main/ofl/atkinsonhyperlegiblemono/"
        "AtkinsonHyperlegibleMono%5Bwght%5D.ttf",
        "5ce8b1698d1ded7dff2178c1a3ad159470085a58ea239e8b2cb88f4fb4a6f646",
    ),
}


def ensure_fonts():
    for path, (url, sha256) in FONTS.items():
        if path.exists():
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest == sha256:
                continue
            print(f"cached font digest mismatch, refetching ({digest[:12]}…)")

        print(f"fetching {url}")
        path.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(url) as r:  # noqa: S310 - pinned https URL
            blob = r.read()

        digest = hashlib.sha256(blob).hexdigest()
        if digest != sha256:
            sys.exit(
                f"font digest mismatch for {path.name}\n  expected {sha256}\n  got      {digest}"
            )
        path.write_bytes(blob)

# ---------------------------------------------------------------- palette
#
# The one place a colour is chosen. `gen_tokens` writes the whole table to
# website/src/css/brand.css, which the site's stylesheet maps onto Infima, so
# an asset and the page it sits on cannot disagree.
#
# The accent marks data: the charts and the figures. Links and controls take
# ink. A diagram's oranges read at 3:1 on the light ground, while the accent
# clears 4.5:1 there. In the logo the streams take `ink`, `dim` and `accent` from
# the top, and the body and the letters take ink.

DARK_BASE = "#16181d"
DARK_NODE = "#ff8c4a"
DARK_CORE = "#ffc9a8"

LIGHT_NODE = "#d1500b"
LIGHT_EDGE = "#e65a0f"
LIGHT_CORE = "#f16413"
LIGHT_ACCENT = "#c04409"

# The field the homepage's outage chart fills, one colour on both grounds. Text
# on it takes `flood-ink`.
FLOOD = {"flood": LIGHT_ACCENT, "flood-ink": "#ffffff"}

TOKENS = {
    "light": {
        "bg": "#ffffff",
        "surface": "#ffffff",
        "surface-2": "#f1f1ef",
        "ink": "#17181c",
        "muted": "#5f646c",
        "border": "#d9d9d6",
        "control": "#767676",
        "dim": "#6b7280",
        "grid": "rgba(23, 24, 28, 0.035)",
        "accent": LIGHT_ACCENT,
        "accent-ink": "#ffffff",
        "accent-soft": "rgba(192, 68, 9, 0.08)",
        **FLOOD,
        "diagram-node": LIGHT_NODE,
        "diagram-edge": LIGHT_EDGE,
        "diagram-core": LIGHT_CORE,
        "code-bg": "#17181c",
        "code-ink": "#e8e9ec",
        "danger": "#b8382c",
        "warning": "#8a5a00",
        "danger-soft": "#fbe1dd",
        "warning-soft": "#fdeec2",
    },
    "dark": {
        "bg": DARK_BASE,
        "surface": "#1c1f26",
        "surface-2": "#22262f",
        "ink": "#f4f5f6",
        "muted": "#9aa1a9",
        "border": "#2b303a",
        "control": "#8b929c",
        "dim": "#7d848f",
        "grid": "rgba(244, 245, 246, 0.028)",
        "accent": DARK_NODE,
        "accent-ink": DARK_BASE,
        "accent-soft": "rgba(255, 140, 74, 0.10)",
        **FLOOD,
        "diagram-node": DARK_NODE,
        "diagram-edge": DARK_NODE,
        "diagram-core": DARK_CORE,
        "code-bg": "#111318",
        "code-ink": "#e8e9ec",
        "danger": "#ff8a7a",
        "warning": "#f2c46d",
        "danger-soft": "#4a211c",
        "warning-soft": "#43350f",
    },
}

TILE = TOKENS["dark"]["bg"]  # behind the icon, the avatar and the touch icon

# ---------------------------------------------------------------- output

EVEN_ODD = ' fill-rule="evenodd"'


def path(fill, d, rule=""):
    return f'<path fill="{fill}"{rule} d="{d}"/>'


def text(string, x, baseline, size, weight, fill, tracking=0.0):
    """A line of text with its pen origin at (x, baseline), `size` pixels per em."""
    k = size / 1000
    return path(fill, mark.svg_d(mark.shape(string, weight, tracking), Transform(k, 0, 0, k, x, baseline)))


def svg(view_box, body, size=None, label="Spate"):
    dims = f' width="{size[0]:.0f}" height="{size[1]:.0f}"' if size else ""
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{view_box}"{dims} '
        f'role="img" aria-label="{label}">\n'
        + "".join(f"  {line}\n" for line in body)
        + "</svg>"
    )


def write(name, body, dest=OUT):
    dest.mkdir(parents=True, exist_ok=True)
    (dest / name).write_text(body.rstrip() + "\n")
    print(f"  {(dest / name).relative_to(STATIC.parent.parent)}")


# ---------------------------------------------------------------- the logo

GAP = 11 / 28  # between the symbol and the word, as a share of the symbol's height
X_HEIGHT = 496  # Atkinson Hyperlegible Next, in font units

ICON_R = 5  # the icon tile's corner radius on its 32-unit canvas
AVATAR_H = 21.28  # the symbol on the avatar's 32-unit canvas

# Half the width of the 404 art, in units of the symbol. The left edge of the bend
# is in the middle, and the streams run off both sides of any window up to about
# 5,500 px.
REACH = 180


def colors(ground):
    """The body, the middle and the lower stream on `ground`. The letters take the body's color."""
    c = TOKENS[ground]
    return c["ink"], c["dim"], c["accent"]


def mix(a, b, share):
    """The color `share` of the way from `a` to `b`."""
    pairs = ((int(a[i:i + 2], 16), int(b[i:i + 2], 16)) for i in (1, 3, 5))
    return "#" + "".join(f"{round(p + (q - p) * share):02x}" for p, q in pairs)


def paint(shapes, fills, t):
    """What `mark.streams` returns as SVG, mapped by `t`. Each tail fades from its stream's color to the body's."""
    *solid, tails = shapes
    (x1, y1), (x2, y2) = (t.transformPoint(p) for p in mark.FADE)
    out = [path(f, mark.shape_d(s, t), EVEN_ODD) for f, s in zip(fills, solid)]
    for color, tail in zip(fills[1:], tails):
        name = f"spate-fade-{color[1:]}"
        # Eased at both ends, so neither end of the fade shows as an edge.
        stops = "".join(
            f'<stop offset="{o}" stop-color="{mix(color, fills[0], o * o * (3 - 2 * o))}"/>'
            for o in (0, 0.25, 0.5, 0.75, 1)
        )
        out.append(
            f'<linearGradient id="{name}" gradientUnits="userSpaceOnUse" '
            f'x1="{mark.fmt(x1)}" y1="{mark.fmt(y1)}" x2="{mark.fmt(x2)}" y2="{mark.fmt(y2)}">{stops}</linearGradient>'
        )
        out.append(path(f"url(#{name})", mark.shape_d(tail, t)))
    return out


def symbol(x, y, height, body, middle=None, lower=None):
    """The symbol `height` tall with its top left corner at (x, y), and its width.

    Without the two stream colors it is one shape in the body's color."""
    x0, y0, x1, y1 = mark.BOX
    k = height / (y1 - y0)
    t = Transform(k, 0, 0, k, x - x0 * k, y - y0 * k)
    fills = (body, middle, lower) if middle else (body,)
    shapes = mark.streams() if middle else (mark.outline(mark.BODY), ())
    return paint(shapes, fills, t), (x1 - x0) * k


def word(x, middle, size, fill):
    """`spate` with its left edge at `x` and its x-height centered on `middle`, and its width."""
    glyphs = mark.shape("spate", mark.WEIGHT, mark.TRACKING)
    x0, _, x1, _ = mark.ink(glyphs)
    k = size / 1000
    return path(fill, mark.svg_d(glyphs, Transform(k, 0, 0, k, x - x0 * k, middle + X_HEIGHT * k / 2))), (x1 - x0) * k


def logo(x, y, height, *palette):
    """The symbol `height` tall at (x, y) and the word set at that size beside it, and the width."""
    parts, w = symbol(x, y, height, *palette)
    start = w + GAP * height
    letters, width = word(x + start, y + height / 2, height, palette[0])
    return [*parts, letters], start + width


def gen_marks():
    for ground, suffix in (("light", ""), ("dark", "-dark")):
        for mono, palette in (("", colors(ground)), ("-mono", colors(ground)[:1])):
            body, width = logo(0, 0, 112, *palette)
            write(f"wordmark{mono}{suffix}.svg", svg(f"0 0 {width:.2f} 112", body, (width, 112)))
            body, width = symbol(0, 0, 512, *palette)
            write(f"symbol{mono}{suffix}.svg", svg(f"0 0 {width:.2f} 512", body, (width, 512)))

    ink = TOKENS["dark"]["ink"]
    icon = svg("0 0 32 32", [f'<rect width="32" height="32" rx="{ICON_R}" fill="{TILE}"/>', path(ink, mark.ICON)])
    write("logo.svg", icon, STATIC)
    write("favicon.svg", icon, STATIC)

    # Full-bleed squares with no corner radius: the platform applies its own mask
    # (GitHub for the avatar, iOS for the touch icon).
    width = symbol(0, 0, AVATAR_H, ink)[1]
    left, top = (mark.CANVAS - width) / 2, (mark.CANVAS - AVATAR_H) / 2
    body = [f'<rect width="32" height="32" fill="{TILE}"/>', *symbol(left, top, AVATAR_H, *colors("dark"))[0]]
    for name, size in (("apple-touch-icon.svg", 180), ("avatar.svg", 512)):
        write(name, svg("0 0 32 32", body, (size, size)))


def streams_across(ground, width, bend, unit, turned_back=False):
    """The symbol run off both sides of a strip, `unit` px to a unit of the symbol.

    The strip is `width` wide and as tall as the symbol, and the bend's left edge is
    at x = `bend`. Returns the shapes and the strip's height."""
    x0, y0, _, y1 = mark.BOX
    left = x0 - bend / unit
    shapes = mark.streams(left, left + width / unit, turned_back)
    t = Transform(unit, 0, 0, unit, -left * unit, -y0 * unit)
    return paint(shapes, colors(ground), t), (y1 - y0) * unit


def gen_not_found():
    """The 404 page's art: the streams across the page, with the lower one turned back."""
    unit = 17
    bend = REACH * unit
    for ground, suffix in (("light", ""), ("dark", "-dark")):
        body, height = streams_across(ground, 2 * bend, bend, unit, turned_back=True)
        write(f"not-found{suffix}.svg", svg(f"0 0 {2 * bend} {height}", body, (2 * bend, height)))


# ---------------------------------------------------------------- assets

def gen_tokens():
    """Write the palette as CSS custom properties the site maps onto Infima."""
    lines = [
        "/* Generated by website/tools/brand/brandgen.py. Do not edit; change the",
        " * palette there and run website/tools/brand/generate.sh. */",
        "",
    ]
    # The light block also matches an explicit light element, so a light
    # swatch inside a dark page (the brand page) takes the light tokens.
    for ground, selector in (("light", ":root,\n[data-theme='light']"), ("dark", "[data-theme='dark']")):
        lines.append(f"{selector} {{")
        for k, v in TOKENS[ground].items():
            lines.append(f"  --spate-{k}: {v};")
        lines.append("}")
        lines.append("")
    write("brand.css", "\n".join(lines), STATIC.parent.parent / "src" / "css")


CARD_W, CARD_H = 1280, 640


def card(name, body):
    """A card on the dark ground, so that it matches the avatar."""
    ground = f'<rect width="{CARD_W}" height="{CARD_H}" fill="{TOKENS["dark"]["bg"]}"/>'
    write(name, svg(f"0 0 {CARD_W} {CARD_H}", [ground, *body], (CARD_W, CARD_H)))


def gen_social_card():
    """The site's Open Graph card: the logo, and one line on what Spate is."""
    palette = colors("dark")
    card("social-spate.svg", [
        *logo(96, 163, 203, *palette)[0],
        text("At-least-once streaming ETL framework for Rust", 96, 478, 47, 400, palette[0]),
    ])


def gen_benchmark_card():
    """The benchmark repository's card. The logo is small, so the title leads."""
    palette = colors("dark")
    ink = palette[0]
    card("social-benchmark.svg", [
        *logo(64, 72, 84, *palette)[0],
        text("Benchmark", 60, 345, 112, 700, ink, -0.035),
        text("Streaming ETL systems on one fixed pipeline:", 64, 428, 36, 400, ink),
        text("Avro from Kafka, written to ClickHouse", 64, 477, 36, 400, ink),
    ])


if __name__ == "__main__":
    ensure_fonts()
    gen_tokens()
    gen_marks()
    gen_not_found()
    gen_social_card()
    gen_benchmark_card()
    print("done")
