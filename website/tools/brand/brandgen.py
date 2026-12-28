#!/usr/bin/env python3
"""Generate the Spate brand assets.

Text is shaped with HarfBuzz and baked to outlines, so the emitted SVGs carry no
font dependency. The salmon and the shaping come from `mark.py`.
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
# clears 4.5:1 there. The logo's salmon takes the accent, and its letters take ink.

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

# The salmon's belly. On white it is under 3:1, and it forms part of the right
# edge. The head, the back, the fins and the tail take the body color.
BELLY = {"light": "#e8925f", "dark": "#fff4ea"}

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

TILE = TOKENS["dark"]["surface-2"]  # behind the salmon in the icon and the avatar

# ---------------------------------------------------------------- output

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

# The logo's box, and its parts as shares of its height.
LOGO_W, LOGO_H = 280.82, 128.20
GAP = 0.155  # between the salmon and the s
MIDDLE = 0.535  # the middle of the letters' x-height, from the top
X_HEIGHT = 496  # Atkinson Hyperlegible Next at weight 800, in font units

# The icon on its 32-unit canvas.
ICON_H = 28.5  # the salmon
ICON_R = 5  # the tile's corner radius


def colors(ground):
    """The salmon's body and belly, and the letters, on `ground`."""
    c = TOKENS[ground]
    return c["accent"], BELLY[ground], c["ink"]


def grays(ground):
    """`colors` without color. The belly keeps apart from the body on both grounds."""
    c = TOKENS[ground]
    return c["ink"], c["muted" if ground == "light" else "dim"], c["ink"]


def salmon(x, y, height, body, belly, drawing="full"):
    """The salmon `height` tall with its top left corner at (x, y), and its width."""
    x0, y0, x1, y1 = mark.salmon_box(drawing)
    k = height / (y1 - y0)
    d = mark.salmon_d(drawing, Transform(k, 0, 0, k, x - x0 * k, y - y0 * k))
    return [path(body, d[0], ' fill-rule="evenodd"'), path(belly, d[1])], (x1 - x0) * k


def word(x, middle, width, fill):
    """`spate` with its left edge at `x`, `width` wide, its x-height centered on `middle`."""
    glyphs = mark.shape("spate", mark.WEIGHT)
    x0, _, x1, _ = mark.ink(glyphs)
    k = width / (x1 - x0)
    return path(fill, mark.svg_d(glyphs, Transform(k, 0, 0, k, x - x0 * k, middle + X_HEIGHT * k / 2)))


def logo(x, y, height, body, belly, letters):
    """The salmon and the word, `height` tall with the top left corner at (x, y), and the width."""
    width = height * LOGO_W / LOGO_H
    fish, w = salmon(x, y, height, body, belly)
    start = w + GAP * height
    return [*fish, word(x + start, y + MIDDLE * height, width - start, letters)], width


def tile(fill, height, body, belly, drawing, radius=0):
    """The salmon `height` tall, centered on a 32-unit square."""
    x0, y0, x1, y1 = mark.salmon_box(drawing)
    w = (x1 - x0) * height / (y1 - y0)
    fish, _ = salmon((mark.CANVAS - w) / 2, (mark.CANVAS - height) / 2, height, body, belly, drawing)
    rx = f' rx="{radius}"' if radius else ""
    return [f'<rect width="32" height="32"{rx} fill="{fill}"/>', *fish]


def gen_marks():
    for ground, suffix in (("light", ""), ("dark", "-dark")):
        for mono, palette in (("", colors(ground)), ("-mono", grays(ground))):
            body, width = logo(0, 0, LOGO_H, *palette)
            write(f"wordmark{mono}{suffix}.svg", svg(f"0 0 {width:.2f} {LOGO_H:.2f}", body, (width, LOGO_H)))
        body, width = salmon(0, 0, 512, *colors(ground)[:2])
        write(f"salmon{suffix}.svg", svg(f"0 0 {width:.2f} 512", body, (width, 512)))
        # The grayscale icon swaps the two: an ink tile with the salmon in the ground's color.
        c = TOKENS[ground]
        icon = tile(c["ink"], ICON_H, c["bg"], c["dim"], "small", ICON_R)
        write(f"logo-mono{suffix}.svg", svg("0 0 32 32", icon))

    body, belly, _ = colors("dark")
    icon = svg("0 0 32 32", tile(TILE, ICON_H, body, belly, "small", ICON_R))
    write("logo.svg", icon, STATIC)
    write("favicon.svg", icon, STATIC)

    # Full-bleed squares with no corner radius: the platform applies its own mask
    # (GitHub for the avatar, iOS for the touch icon).
    for name, size in (("apple-touch-icon.svg", 180), ("avatar.svg", 512)):
        write(name, svg("0 0 32 32", tile(TILE, 27, body, belly, "full"), (size, size)))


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
    """A card on the dark ground, so that it matches the avatar's tile."""
    ground = f'<rect width="{CARD_W}" height="{CARD_H}" fill="{TOKENS["dark"]["bg"]}"/>'
    write(name, svg(f"0 0 {CARD_W} {CARD_H}", [ground, *body], (CARD_W, CARD_H)))


def gen_social_card():
    """The site's Open Graph card: the name and what it does, beside the salmon."""
    body, belly, ink = colors("dark")
    left = 84
    fish, _ = salmon(850, 48, 544, body, belly)
    card("social-spate.svg", [
        *fish,
        word(left, 194, 560, ink),
        text("Write the transform.", left, 398, 52, 700, ink, -0.03),
        text("Spate owns delivery.", left, 456, 52, 700, ink, -0.03),
        text("A Rust framework for at-least-once streaming ETL", left, 526, 27, 400, TOKENS["dark"]["muted"]),
    ])


def gen_benchmark_card():
    """The benchmark repository's card. The logo is small, so the title leads."""
    palette = colors("dark")
    ink = palette[2]
    card("social-benchmark.svg", [
        *logo(64, 56, 120, *palette)[0],
        text("Benchmark", 60, 345, 112, 700, ink, -0.035),
        text("Streaming ETL systems on one fixed pipeline:", 64, 428, 36, 400, ink),
        text("Avro from Kafka, written to ClickHouse", 64, 477, 36, 400, ink),
    ])


if __name__ == "__main__":
    ensure_fonts()
    gen_tokens()
    gen_marks()
    gen_social_card()
    gen_benchmark_card()
    print("done")
