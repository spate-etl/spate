/**
 * Faults in the visible drawing of a chart's `figure`, in SVG user units from the rendered fonts: a
 * label outside the viewBox, two labels touching, or a label rendered below 11px. It runs in the page.
 */
export function labelFaults(figure: Element): string[] {
  type Box = {x0: number; y0: number; x1: number; y1: number};
  const found: string[] = [];
  const overlaps = (a: Box, b: Box) => a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1;
  const svgs = Array.from(figure.querySelectorAll<SVGSVGElement>('svg[role="img"]')).filter(
    (svg) => svg.getBoundingClientRect().width > 0,
  );
  if (svgs.length !== 1) return [`${svgs.length} chart drawings visible`];
  const [svg] = svgs;
  const view = svg.viewBox.baseVal;
  const scale = svg.getBoundingClientRect().width / view.width;
  const labels = Array.from(svg.querySelectorAll<SVGTextElement>('text')).map((el) => {
    const b = el.getBBox();
    const px = Number.parseFloat(getComputedStyle(el).fontSize) * scale;
    return {name: JSON.stringify(el.textContent), px, box: {x0: b.x, y0: b.y, x1: b.x + b.width, y1: b.y + b.height}};
  });
  labels.forEach((a, i) => {
    if (a.box.x0 < view.x || a.box.y0 < view.y || a.box.x1 > view.x + view.width || a.box.y1 > view.y + view.height) {
      found.push(`${a.name} leaves the viewBox`);
    }
    if (a.px < 11 - 1e-6) found.push(`${a.name} renders at ${a.px.toFixed(2)}px`);
    labels.slice(i + 1).forEach((b) => {
      if (overlaps(a.box, b.box)) found.push(`${a.name} overlaps ${b.name}`);
    });
  });
  return found;
}
