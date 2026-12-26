// Turns the guides in docs/*.md into pages of the site, so the site and GitHub cannot drift
// apart. The pages are ignored by git. Runs before `astro dev` and `astro build`.

import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join, relative, resolve } from 'node:path';

const root = resolve(import.meta.dirname, '../../..');
const pages = join(import.meta.dirname, '../src/content/docs');
const REPO = 'https://github.com/kjmin-dev/lumen-sync';

/** The guides on the site, in the order of the sidebar. The key is the file and the address. */
export const GUIDES = {
  'getting-started':
    'Build a shared task list with React that works offline, merges edits, and survives reloads.',
  authorization:
    'Decide which rows each client receives, who a request speaks for, and who may change what.',
  operations:
    'Run the authority on your own server or on Cloudflare: backups, limits, and troubleshooting.',
  api: 'The parts of the TypeScript packages that applications use.',
  design:
    'The consistency model, the binary wire protocol, and the rules of the authority’s storage.',
};

/** Links between guides become links between pages. Everything else in the repository is on GitHub. */
function link(target, file) {
  if (/^([a-z][a-z\d+.-]*:|#)/i.test(target)) return target;
  const [path, hash] = target.split('#', 2);
  const inRepo = relative(root, resolve(dirname(file), path));
  const slug = /^docs\/([^/]+)\.md$/.exec(inRepo)?.[1];
  const page = slug && slug in GUIDES ? `/${slug}/` : `${REPO}/blob/main/${inRepo}`;
  return hash ? `${page}#${hash}` : page;
}

export function toPage(slug, markdown) {
  const file = join(root, 'docs', `${slug}.md`);
  const [, title, body] = /^# (.+)\n([\s\S]*)$/.exec(markdown) ?? [];
  if (!title) throw new Error(`docs/${slug}.md does not start with a heading`);
  let fenced = false;
  const lines = body.split('\n').map((line) => {
    if (/^\s*(```|~~~)/.test(line)) fenced = !fenced;
    return fenced ? line : line.replace(/\]\(([^)\s]+)\)/g, (_, to) => `](${link(to, file)})`);
  });
  return `---
title: ${JSON.stringify(title)}
description: ${JSON.stringify(GUIDES[slug])}
editUrl: ${REPO}/edit/main/docs/${slug}.md
---

${lines.join('\n').trim()}
`;
}

if (import.meta.main) {
  await mkdir(pages, { recursive: true });
  await Promise.all(
    Object.keys(GUIDES).map(async (slug) => {
      const markdown = await readFile(join(root, 'docs', `${slug}.md`), 'utf8');
      await writeFile(join(pages, `${slug}.md`), toPage(slug, markdown));
    }),
  );
}
