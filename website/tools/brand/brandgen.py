#!/usr/bin/env python3
"""Generate the Spate brand assets.

Text is shaped with HarfBuzz and baked to outlines, so the emitted SVGs carry no
font dependency. The mark itself comes from `mark.py`.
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
# clears 4.5:1 there. `brand` is the block of the mark. It is the same orange on
# both grounds, because the white letters on it need 4.5:1.

DARK_BASE = "#16181d"
DARK_NODE = "#ff8c4a"
DARK_CORE = "#ffc9a8"

LIGHT_NODE = "#d1500b"
LIGHT_EDGE = "#e65a0f"
LIGHT_CORE = "#f16413"
LIGHT_ACCENT = "#c04409"

ON_BRAND = "#ffffff"  # letters on the block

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
        "brand": LIGHT_ACCENT,
        "accent": LIGHT_ACCENT,
        "accent-ink": "#ffffff",
        "accent-soft": "rgba(192, 68, 9, 0.08)",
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
        "brand": LIGHT_ACCENT,
        "accent": DARK_NODE,
        "accent-ink": DARK_BASE,
        "accent-soft": "rgba(255, 140, 74, 0.10)",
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

BRAND = TOKENS["light"]["brand"]

# ---------------------------------------------------------------- output

def path(fill, d):
    return f'<path fill="{fill}" d="{d}"/>'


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


# ---------------------------------------------------------------- the mark

WORDMARK_K = 0.1  # wordmark SVG units per font unit


def wordmark(t, block, letters):
    """The wordmark's two paths, mapped by `t`."""
    corners, glyphs = mark.wordmark()
    return [path(block, mark.polygon_d(corners, t)), path(letters, mark.svg_d(glyphs, t))]


def wordmark_box():
    """The wordmark's bounds in font units. The block holds every letter."""
    xs, ys = zip(*mark.wordmark()[0])
    return min(xs), min(ys), max(xs), max(ys)


def placed_wordmark(x, y, height, block=BRAND, letters=ON_BRAND):
    """The wordmark `height` tall with its top left corner at (x, y), and its width."""
    x0, y0, x1, y1 = wordmark_box()
    k = height / (y1 - y0)
    return wordmark(Transform(k, 0, 0, k, x - x0 * k, y - y0 * k), block, letters), (x1 - x0) * k


def icon(block=BRAND, letters=ON_BRAND):
    """The icon's two paths on its 32-unit canvas."""
    corners, glyphs, t = mark.icon()
    return [path(block, mark.polygon_d(corners)), path(letters, mark.svg_d(glyphs, t))]


def gen_marks():
    _, y0, _, y1 = wordmark_box()
    height = (y1 - y0) * WORDMARK_K
    light, dark = TOKENS["light"], TOKENS["dark"]
    # One drawing serves both grounds in color. Grayscale needs one per ground.
    for suffix, dest, colors in (
        ("", STATIC, (BRAND, ON_BRAND)),
        ("-mono", OUT, (light["ink"], light["bg"])),
        ("-mono-dark", OUT, (dark["ink"], dark["bg"])),
    ):
        write(f"logo{suffix}.svg", svg("0 0 32 32", icon(*colors)), dest)
        body, width = placed_wordmark(0, 0, height, *colors)
        write(f"wordmark{suffix}.svg", svg(f"0 0 {width:.2f} {height:.2f}", body, (width, height)))
    write("favicon.svg", svg("0 0 32 32", icon()), STATIC)

    # Full-bleed squares with no corner radius: the platform applies its own mask
    # (GitHub for the avatar, iOS for the touch icon).
    for name, size in (("apple-touch-icon.svg", 180), ("avatar.svg", 512)):
        square = f'<rect width="32" height="32" fill="{ON_BRAND}"/>'
        write(name, svg("0 0 32 32", [square, *icon()], (size, size)))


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
    ground = f'<rect width="{CARD_W}" height="{CARD_H}" fill="{TOKENS["light"]["bg"]}"/>'
    write(name, svg(f"0 0 {CARD_W} {CARD_H}", [ground, *body], (CARD_W, CARD_H)))


def gen_social_card():
    """The site's Open Graph card: the wordmark at the card's full width, with
    the block running off the left, right and bottom edges."""
    ink = TOKENS["light"]["ink"]
    left = 52
    glyphs = mark.shape("spate", mark.WEIGHT)
    x0, _, x1, y1 = mark.ink(glyphs)
    k = (CARD_W - 2 * left) / (x1 - x0)
    t = Transform(k, 0, 0, k, left - x0 * k, CARD_H - y1 * k)
    xs = [0, *(t.transformPoint((x, 0))[0] for x in mark.seams(glyphs)), CARD_W]
    card("social-spate.svg", [
        path(BRAND, mark.polygon_d(mark.steps(xs, (304, 232, 160, 88, 304), CARD_H))),
        path(ON_BRAND, mark.svg_d(glyphs, t)),
        text("Write the transform.", left, 71, 46, 700, ink, -0.03),
        text("Spate owns delivery.", left, 118, 46, 700, ink, -0.03),
        text("A Rust framework for at-least-once streaming ETL", left, 156.5, 21, 400, ink),
    ])


def gen_benchmark_card():
    """The benchmark repository's card. The mark is small and nothing else on the
    card climbs, so no shape reads as a result."""
    ink = TOKENS["light"]["ink"]
    logo, _ = placed_wordmark(64, 64, 104)
    card("social-benchmark.svg", [
        *logo,
        text("Benchmark", 60, 345, 112, 700, ink, -0.035),
        text("Streaming ETL systems on one fixed pipeline:", 64, 428, 36, 400, ink),
        text("Avro from Kafka, written to ClickHouse", 64, 477, 36, 400, ink),
    ])


# The 404 art, in units of the numerals' 700-unit width. The page's stylesheet
# places it with these proportions: see `.not-found__art` in site.css.
ART_W = 744
ART_BLEED = 4  # block to the left of the numerals, in art widths


def gen_not_found():
    """The 404 page's numerals on the stepped block. The block runs on to the
    left, so that it reaches the edge of any window."""
    glyphs = mark.shape("404", mark.WEIGHT, -0.03)
    x0, y0, x1, y1 = mark.ink(glyphs)
    k = 700 / (x1 - x0)
    height = (y1 - y0) * k
    step = round(height * 0.27)
    top = 46 + 2 * step
    h = round(top + height + 160)
    t = Transform(k, 0, 0, k, -x0 * k, top - y0 * k)
    left = -ART_BLEED * ART_W
    xs = [left, *(t.transformPoint((x, 0))[0] for x in mark.seams(glyphs)), ART_W]
    body = [
        path(BRAND, mark.polygon_d(mark.steps(xs, (2 * step, step, 0), h))),
        path(ON_BRAND, mark.svg_d(glyphs, t)),
    ]
    w = ART_W - left
    write("not-found.svg", svg(f"{left} 0 {w} {h}", body, (w, h), "404"))


if __name__ == "__main__":
    ensure_fonts()
    gen_tokens()
    gen_marks()
    gen_social_card()
    gen_benchmark_card()
    gen_not_found()
    print("done")
