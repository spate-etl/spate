/** Parses `rgb()`, `rgba()` or a three- or six-digit hex into 8-bit channels. Alpha is dropped. */
export function channels(colour: string): [number, number, number] {
  const hex = colour.trim().match(/^#([\da-f]{3}|[\da-f]{6})$/i);
  if (hex) {
    const digits = hex[1].length === 3 ? [...hex[1]].map((d) => d + d) : hex[1].match(/../g)!;
    return digits.map((d) => Number.parseInt(d, 16)) as [number, number, number];
  }
  const rgb = colour.match(/^rgba?\(([^)]+)\)$/);
  if (!rgb) throw new Error(`unparseable colour: ${colour}`);
  const parts = rgb[1].split(/[\s,/]+/).filter(Boolean).slice(0, 3);
  if (parts.length !== 3) throw new Error(`unparseable colour: ${colour}`);
  return parts.map(Number) as [number, number, number];
}

function luminance(colour: string): number {
  const [r, g, b] = channels(colour).map((channel) => {
    const srgb = channel / 255;
    return srgb <= 0.03928 ? srgb / 12.92 : ((srgb + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

/** WCAG 2 relative-luminance ratio, 1 to 21. */
export function ratio(a: string, b: string): number {
  const [light, dark] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (light + 0.05) / (dark + 0.05);
}
