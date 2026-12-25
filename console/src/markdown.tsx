import type { ReactNode } from 'react';
import { Link } from './router.tsx';
import { Pre } from './ui.tsx';

/**
 * The small part of Markdown that answers use. It builds elements and never HTML, so nothing in an
 * answer can run, and it shows no images, because loading one could carry data out.
 */
export function Markdown({ text }: { text: string }) {
  const blocks: ReactNode[] = [];
  const lines = text.split('\n');
  let i = 0;
  while (i < lines.length) {
    const line = lines[i]!;
    const key = blocks.length;
    if (!line.trim()) {
      i++;
    } else if (line.startsWith('```')) {
      const end = lines.findIndex((l, at) => at > i && l.startsWith('```'));
      const stop = end === -1 ? lines.length : end;
      blocks.push(<Pre key={key}>{lines.slice(i + 1, stop).join('\n')}</Pre>);
      i = stop + 1;
    } else if (/^#{1,6}\s/.test(line)) {
      blocks.push(<h3 key={key}>{inline(line.replace(/^#+\s+/, ''))}</h3>);
      i++;
    } else if (/^\s*([-*]|\d+[.)])\s/.test(line)) {
      const ordered = /^\s*\d/.test(line);
      const items: string[] = [];
      while (i < lines.length && lines[i]!.trim()) {
        const item = lines[i]!.match(/^\s*(?:[-*]|\d+[.)])\s+(.*)$/);
        if (item) items.push(item[1]!);
        else items[items.length - 1] += ` ${lines[i]!.trim()}`;
        i++;
      }
      const children = items.map((item, at) => <li key={at}>{inline(item)}</li>);
      blocks.push(ordered ? <ol key={key}>{children}</ol> : <ul key={key}>{children}</ul>);
    } else if (line.includes('|') && /^[\s|:-]+$/.test(lines[i + 1] ?? '')) {
      const cells = (row: string) =>
        row
          .trim()
          .replace(/^\||\|$/g, '')
          .split('|')
          .map(c => c.trim());
      const head = cells(line);
      const rows: string[][] = [];
      i += 2;
      while (i < lines.length && lines[i]!.includes('|')) rows.push(cells(lines[i++]!));
      blocks.push(
        <div className="scroll" key={key}>
          <table>
            <thead>
              <tr>
                {head.map(h => (
                  <th key={h}>{inline(h)}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, at) => (
                <tr key={at}>
                  {row.map((cell, c) => (
                    <td key={c}>{inline(cell)}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>,
      );
    } else {
      const start = i;
      while (i < lines.length && lines[i]!.trim() && !/^(```|#{1,6}\s|\s*([-*]|\d+[.)])\s)/.test(lines[i]!))
        i++;
      if (i === start) i++;
      blocks.push(<p key={key}>{inline(lines.slice(start, i).join(' '))}</p>);
    }
  }
  return <>{blocks}</>;
}

function inline(text: string): ReactNode[] {
  return text.split(/(`[^`]+`|\*\*[^*]+\*\*|\[[^\]]+\]\([^)\s]+\))/g).map((part, key) => {
    if (part.startsWith('`') && part.endsWith('`') && part.length > 2)
      return <code key={key}>{part.slice(1, -1)}</code>;
    if (part.startsWith('**') && part.endsWith('**') && part.length > 4)
      return <strong key={key}>{part.slice(2, -2)}</strong>;
    const link = part.match(/^\[([^\]]+)\]\(([^)\s]+)\)$/);
    if (link) return <Target key={part} label={link[1]!} href={link[2]!} />;
    return part;
  });
}

/** Only links to this console work. Any other address is shown in full and stays text. */
function Target({ label, href }: { label: string; href: string }) {
  const url = URL.canParse(href, window.location.origin) ? new URL(href, window.location.origin) : undefined;
  if (url?.origin === window.location.origin) return <Link href={url.pathname + url.search}>{label}</Link>;
  return (
    <>
      {label} (<code>{href}</code>)
    </>
  );
}
