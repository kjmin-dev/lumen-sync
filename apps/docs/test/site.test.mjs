// Checks what `astro build` wrote to apps/docs/dist.

import assert from 'node:assert/strict';
import { globSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { GUIDES, toPage } from '../scripts/generate.mjs';

const dist = join(import.meta.dirname, '../dist');
const read = (file) => readFileSync(join(dist, file), 'utf8');
const built = new Set(globSync('**/*', { cwd: dist }));

/** The file that the site serves at `path`. */
function served(path) {
  const file = path.slice(1);
  return path.endsWith('/') ? `${file}index.html` : file;
}

describe('the documentation site', () => {
  test('has every guide as a page and as Markdown, and lists it in llms.txt', () => {
    const llms = read('llms.txt');
    const full = read('llms-full.txt');
    for (const slug of Object.keys(GUIDES)) {
      const title = /^# (.+)$/m.exec(read(`${slug}.md`))?.[1];
      assert.ok(title, `${slug}.md has no title`);
      assert.ok(built.has(`${slug}/index.html`), `no page for ${slug}`);
      assert.ok(llms.includes(`/${slug}.md)`), `llms.txt does not list ${slug}`);
      assert.ok(full.includes(`# ${title}\n`), `llms-full.txt lacks ${slug}`);
    }
  });

  test('links only to pages, headings, and files that exist', () => {
    const broken = [];
    for (const page of built) {
      if (!page.endsWith('.html')) continue;
      const own = `/${page.replace(/index\.html$/, '')}`;
      for (const [, target] of read(page).matchAll(/\s(?:href|src)="([/#][^"]*)"/g)) {
        const [path, hash] = target.split('#', 2);
        const file = served(path || own);
        if (!built.has(file)) broken.push(`${page}: ${target}`);
        else if (hash && !read(file).includes(`id="${decodeURIComponent(hash)}"`)) {
          broken.push(`${page}: ${target}`);
        }
      }
    }
    assert.deepEqual(broken, []);
  });

  test('rewrites links of a guide outside of code only', () => {
    const page = toPage(
      'api',
      [
        '# API',
        '[a](design.md#5-rules) [b](../README.md) [c](#here) [d](releasing.md)',
        '```md',
        '[e](design.md)',
        '```',
      ].join('\n'),
    );
    const blob = 'https://github.com/kjmin-dev/lumen-sync/blob/main';
    assert.ok(
      page.includes(
        `[a](/design/#5-rules) [b](${blob}/README.md) [c](#here) [d](${blob}/docs/releasing.md)`,
      ),
    );
    assert.ok(page.includes('[e](design.md)'));
  });
});
