// The text of each guide without the site around it, for coding agents: `/api/` is also `/api.md`.

import type { APIRoute, GetStaticPaths } from 'astro';
import { getCollection } from 'astro:content';

export const getStaticPaths = (async () => {
  const guides = await getCollection('docs', ({ id }) => id !== 'index');
  return guides.map((guide) => ({ params: { slug: guide.id }, props: { guide } }));
}) satisfies GetStaticPaths;

export const GET: APIRoute = ({ props, site }) => {
  const { data, body } = props['guide'];
  // Agents read a copy on its own, where a link needs its host. Links lead to further copies.
  const text = String(body).replace(
    /\]\(\/([a-z-]+)\/(#[^)]*)?\)/g,
    (_, slug: string, hash = '') => `](${new URL(`/${slug}.md${hash}`, site).href})`,
  );
  return new Response(`# ${data.title}\n\n${text.trim()}\n`, {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
};
