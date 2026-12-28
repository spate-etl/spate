#!/usr/bin/env python3
"""Write the Spate starter deck, `website/static/brand/spate-slides.pptx`.

Title, section, content, code and closing slides, each on the light and the
dark ground. Layout is in pixels on a 1600×900 canvas, one pixel being 1/120
in on the 13.333×7.5 in slide. The logo, the symbol, the streams and the section
number are PNG pictures rendered by resvg at twice their size. Everything else is
an editable text box set in Atkinson Hyperlegible Next or Mono, which the
presenter installs. Reruns write the same bytes.

Needs resvg on PATH.
"""
import datetime
import io
import pathlib
import subprocess
import tempfile
import zipfile

from fontTools.misc.transform import Transform
from fontTools.ttLib import TTFont
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, MSO_AUTO_SIZE
from pptx.util import Emu, Pt

import brandgen
import mark
from brandgen import TOKENS
from mark import CODE_FONT, TEXT_FONT

OUT = brandgen.STATIC.parent / "brand" / "spate-slides.pptx"
W, H = 1600, 900
PX = 7620  # EMU per canvas pixel: 914400 EMU per inch, 120 px per inch
FIXED = datetime.datetime(2026, 1, 1)

# The family names the static files from Google Fonts install. Text uses their
# Regular and Bold cuts only, because Office selects those two by family name and
# the bold flag, and looks up any other weight under a family name of its own.
SANS, MONO = "Atkinson Hyperlegible Next", "Atkinson Hyperlegible Mono"
# Baseline to the top of the line box, per em: the fonts' hhea ascent.
ASCENT = {
    face: TTFont(path)["hhea"].ascent / TTFont(path)["head"].unitsPerEm
    for face, path in ((SANS, TEXT_FONT), (MONO, CODE_FONT))
}


def rgb(hex_color):
    return RGBColor.from_string(hex_color.lstrip("#"))


def emu(px):
    return Emu(round(px * PX))


class Deck:
    def __init__(self, scratch):
        self.scratch = scratch
        self.prs = Presentation()
        self.prs.slide_width, self.prs.slide_height = emu(W), emu(H)
        self.blank = self.prs.slide_layouts[6]

    def slide(self, c):
        s = self.prs.slides.add_slide(self.blank)
        s.background.fill.solid()
        s.background.fill.fore_color.rgb = rgb(c["bg"])
        return s

    def picture(self, s, name, svg, x, y, w, alt):
        """Render `svg` at twice `w` and place it with its top-left at (x, y), `w` wide."""
        src, png = self.scratch / f"{name}.svg", self.scratch / f"{name}.png"
        src.write_text(svg)
        subprocess.run(["resvg", "--width", str(2 * w), str(src), str(png)], check=True)
        pic = s.shapes.add_picture(str(png), emu(x), emu(y), width=emu(w))
        pic._element.nvPicPr.cNvPr.set("descr", alt)

    def logo(self, s, ground, x, y, h):
        body, w = brandgen.logo(0, 0, h, *brandgen.colors(ground))
        self.picture(s, f"logo-{ground}-{h}", brandgen.svg(f"0 0 {w:.2f} {h}", body), x, y, round(w), "Spate")

    def symbol(self, s, ground, x, y, h):
        body, w = brandgen.symbol(0, 0, h, *brandgen.colors(ground))
        self.picture(s, f"symbol-{ground}-{h}", brandgen.svg(f"0 0 {w:.2f} {h}", body), x, y, round(w), "Spate")

    def streams(self, s, ground, y, bend, unit):
        """The streams across the slide, with their top at `y` and their bend at x = `bend`."""
        body, h = brandgen.streams_across(ground, W, bend, unit)
        self.picture(s, f"streams-{ground}", brandgen.svg(f"0 0 {W} {h}", body), 0, y, W, "Three streams that join into one")

    def fill(self, shape, color):
        shape.fill.solid()
        shape.fill.fore_color.rgb = rgb(color)
        shape.line.fill.background()
        shape.shadow.inherit = False

    def text(self, s, lines, x, baseline, size, color, face=SANS, bold=False, tracking=0.0, leading=None):
        """A text box whose first baseline sits at `baseline`, one paragraph per line."""
        leading = leading or size * 1.2
        top = baseline - ASCENT[face] * size
        box = s.shapes.add_textbox(emu(x), emu(top), emu(W - x - 80), emu(leading * len(lines)))
        tf = box.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.word_wrap = False
        tf.auto_size = MSO_AUTO_SIZE.NONE
        tf.vertical_anchor = MSO_ANCHOR.TOP
        for i, line in enumerate(lines):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.line_spacing = Pt(leading * 0.6)
            run = p.add_run()
            run.text = line
            run.font.name = face
            run.font.bold = bold
            run.font.size = Pt(size * 0.6)
            run.font.color.rgb = rgb(color)
            if tracking:
                # Character spacing in hundredths of a point.
                run.font._rPr.set("spc", str(round(tracking * size * 0.6 * 100)))

    def heading(self, s, c, lines, x, baseline, size):
        self.text(s, lines, x, baseline, size, c["ink"], bold=True, tracking=-0.03, leading=size * 1.08)

    def footer(self, s, ground, number):
        c = TOKENS[ground]
        self.symbol(s, ground, 80, 796, 60)
        self.text(s, [number], 1480, 847, 24, c["ink"])

    # ------------------------------------------------------------ slides

    def title(self, ground):
        c = TOKENS[ground]
        s = self.slide(c)
        self.streams(s, ground, 310, 930, 17)
        self.logo(s, ground, 80, 56, 64)
        self.heading(s, c, ["Title of the talk,", "on two lines"], 76, 286, 100)
        self.text(s, ["One sentence the audience leaves with"], 80, 472, 34, c["ink"])
        self.text(s, ["Presenter name, organization"], 80, 846, 30, c["ink"], bold=True)

    def section(self, ground):
        c = TOKENS[ground]
        s = self.slide(c)
        # The number stands on y=820 with its left edge at x=80.
        glyphs = mark.shape("2", mark.WEIGHT)
        x0, y0, x1, y1 = mark.ink(glyphs)
        h = 608
        k = h / (y1 - y0)
        w = round((x1 - x0) * k)
        number = brandgen.path(c["accent"], mark.svg_d(glyphs, Transform(k, 0, 0, k, -x0 * k, -y0 * k)))
        self.picture(s, f"number-{ground}", brandgen.svg(f"0 0 {w} {h}", [number]), 80, 820 - h, w, "2")
        self.heading(s, c, ["Section heading", "on two lines"], 640, 323, 84)
        self.text(s, ["One line on what this section covers"], 644, 498, 32, c["ink"])
        self.symbol(s, ground, 1440, 730, 95)

    def content(self, ground):
        c = TOKENS[ground]
        s = self.slide(c)
        self.heading(s, c, ["A slide heading on one line"], 76, 153, 72)
        points = [f"The {n} point, in one sentence" for n in ("first", "second", "third")]
        self.text(s, points, 80, 289, 40, c["ink"], leading=82)
        self.footer(s, ground, "3")

    def code(self, ground):
        c = TOKENS[ground]
        s = self.slide(c)
        self.heading(s, c, ["A heading for the code"], 76, 153, 72)
        self.fill(s.shapes.add_shape(MSO_SHAPE.RECTANGLE, emu(0), emu(230), emu(W), emu(500)), c["code-bg"])
        lines = ["fn main() {", '    println!("Replace this with your code");', "}"]
        self.text(s, lines, 80, 324, 34, c["code-ink"], MONO, leading=54)
        self.footer(s, ground, "4")

    def closing(self, ground):
        c = TOKENS[ground]
        s = self.slide(c)
        self.logo(s, ground, 80, 300, 180)
        self.text(s, ["spate.kainth.dev"], 80, 632, 48, c["ink"], bold=True)
        self.text(s, ["github.com/spate-etl/spate"], 80, 694, 34, c["ink"])

    def build(self):
        for ground in ("light", "dark"):
            for make in (self.title, self.section, self.content, self.code, self.closing):
                make(ground)
        props = self.prs.core_properties
        props.title = "Spate slides"
        props.author = props.last_modified_by = "Spate"
        props.created = props.modified = props.last_printed = FIXED
        props.revision = 1
        buf = io.BytesIO()
        self.prs.save(buf)
        return buf.getvalue()


def stable_zip(blob):
    """Rewrite a zip with fixed entry timestamps, keeping the entry order."""
    src = zipfile.ZipFile(io.BytesIO(blob))
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for info in src.infolist():
            entry = zipfile.ZipInfo(info.filename, date_time=(1980, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o644 << 16
            dst.writestr(entry, src.read(info.filename))
    return out.getvalue()


def main():
    brandgen.ensure_fonts()
    with tempfile.TemporaryDirectory() as scratch:
        blob = Deck(pathlib.Path(scratch)).build()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_bytes(stable_zip(blob))
    print(f"  {OUT.relative_to(brandgen.STATIC.parent.parent)}")


if __name__ == "__main__":
    main()
