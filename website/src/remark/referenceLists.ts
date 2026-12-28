/**
 * Render an option table or a metric table as a list.
 *
 * A page writes an ordinary Markdown table. When its header is one of `SHAPES`,
 * each row becomes an entry: the name, then the type and the default or labels
 * on the same line, then the description at the full width of the page. Four
 * columns leave the description too narrow, and long names make the table
 * scroll sideways. Every other table keeps its columns.
 *
 * The header is matched word for word. See "Let the header choose the layout"
 * in `docs/developer/09-documentation.md`.
 *
 * Registered with `./transclude.ts` and `./repoLinks.ts` in
 * `beforeDefaultRemarkPlugins`.
 */
type Node = {
  type: string;
  value?: string;
  name?: string;
  attributes?: {type: string; name: string; value: string}[];
  children?: Node[];
  data?: {_mdxExplicitJsx: true};
  position?: {start?: {line?: number}};
};

type VFileLike = {path?: string};

/** The third column's word in an entry, and what the description opens with. */
type Shape = {third: string; opening: string};

const SHAPES = new Map<string, Shape>([
  ['Key|Type|Default|Description', {third: 'default', opening: ''}],
  ['Metric|Type|Extra labels|Description', {third: 'labels', opening: ''}],
  ['Metric|Type|Extra labels|As', {third: 'labels', opening: 'Same as '}],
]);

const text = (value: string): Node => ({type: 'text', value});

const plain = (node: Node): string => node.value ?? (node.children ?? []).map(plain).join('');

/**
 * An HTML element. The mark is the one MDX puts on a tag an author writes, and
 * keeps the site's MDX components off it: the one for `code` renders any code
 * with an element inside as a block.
 */
function element(name: string, children: Node[], className?: string): Node {
  return {
    type: ['span', 'code', 'wbr'].includes(name) ? 'mdxJsxTextElement' : 'mdxJsxFlowElement',
    name,
    attributes: className ? [{type: 'mdxJsxAttribute', name: 'className', value: className}] : [],
    children,
    data: {_mdxExplicitJsx: true},
  };
}

/** Lets a long name wrap after an underscore, so a narrow screen does not split it inside a word. */
function wrappable(nodes: Node[]): Node[] {
  return nodes.map((node) => {
    if (node.type !== 'inlineCode') return node.children ? {...node, children: wrappable(node.children)} : node;
    const parts = node.value!.split(/(?<=_)(?=[^_])/);
    if (parts.length === 1) return node;
    return element('code', parts.flatMap((part, i) => (i === 0 ? [text(part)] : [element('wbr', []), text(part)])));
  });
}

/** The type, then the default or the labels. A cell that is empty or holds a dash states nothing. */
function facts(type: Node, third: Node, word: string): Node[] {
  const stated = (cell: Node) => !['', '—'].includes(plain(cell).trim());
  const out: Node[] = stated(type) ? [...type.children!] : [];
  if (stated(third)) {
    if (out.length > 0) out.push(text(', '));
    if (word === 'default' && plain(third).trim() === 'required') out.push(text('required'));
    else out.push(text(`${word} `), ...third.children!);
  }
  return out;
}

function entry(row: Node, shape: Shape, file: VFileLike): Node {
  const cells = row.children ?? [];
  if (cells.length !== 4) {
    throw new Error(
      `${file.path ?? 'unknown page'}:${row.position?.start?.line ?? '?'}: this row has ${cells.length} cells and ` +
        'its table has 4 columns. Write a `|` inside a cell as `\\|`.',
    );
  }
  const [name, type, third, description] = cells;
  const stated = facts(type, third, shape.third);
  return element('div', [
    element('dt', [
      element('span', wrappable(name.children!), 'reference-list__name'),
      ...(stated.length > 0 ? [text(' '), element('span', stated, 'reference-list__facts')] : []),
    ]),
    element('dd', [...(shape.opening ? [text(shape.opening)] : []), ...wrappable(description.children!)]),
  ]);
}

function walk(node: Node, file: VFileLike): void {
  node.children?.forEach((child, i) => {
    if (child.type !== 'table') {
      walk(child, file);
      return;
    }
    const [head, ...rows] = child.children!;
    const shape = SHAPES.get(head.children!.map((cell) => plain(cell).trim()).join('|'));
    if (shape) node.children![i] = element('dl', rows.map((row) => entry(row, shape, file)), 'reference-list');
  });
}

export default function referenceLists() {
  return (tree: Node, file: VFileLike): void => walk(tree, file);
}
