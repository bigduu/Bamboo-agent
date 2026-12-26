import {verify} from './verify.mjs';
import {chapterLinks, search, selectChapter} from './search.mjs';
const el = id => document.getElementById(id);
try {
  const loopback = ['localhost','127.0.0.1','[::1]'].includes(location.hostname);
  if (location.protocol !== 'https:' && !(location.protocol === 'http:' && loopback)) throw new Error('Serve over HTTPS or localhost');
  const fetchLocal = async path => {
    const response = await fetch(new URL(path, location.href), {credentials:'omit', redirect:'error'});
    if (!response.ok) throw new Error('Missing manual resource');
    return response;
  };
  const [manifest, index] = await Promise.all([fetchLocal('./manifest.json').then(r => r.arrayBuffer()), fetchLocal('./index.json').then(r => r.json())]);
  const bundle = await verify(manifest, index);
  el('identity').textContent = `Bamboo ${bundle.package_version} · source ${JSON.stringify(bundle.source)} · bundle ${bundle.bundle_id}`;
  function showChapter() {
    const doc = selectChapter(bundle.documents, location.hash);
    el('title').textContent = doc?.title ?? 'Chapter not found in this version';
    el('document').textContent = doc?.text ?? '';
    el('citation').replaceChildren();
    if (doc) {
      const source = document.createElement('a');
      source.id = 'source';
      source.href = chapterLinks(doc).source;
      source.textContent = 'Markdown source · ' + doc.path;
      el('citation').append(source);
    }
    if (location.hash) {
      el('title').focus({preventScroll: true});
      el('title').scrollIntoView();
    }
  }
  function render() {
    const results = search(bundle.documents, el('query').value);
    el('results').replaceChildren();
    el('status').textContent = `${results.length} matching chapters`;
    for (const doc of results) {
      const li = document.createElement('li'), link = document.createElement('a');
      link.href = chapterLinks(doc).hash;
      link.textContent = `${doc.title} (${doc.path})`;
      link.addEventListener('click', () => {
        if (link.hash === location.hash) showChapter();
      });
      li.append(link);
      el('results').append(li);
    }
  }
  el('query').disabled = false; el('query').addEventListener('input', render); render();
  window.addEventListener('hashchange', showChapter);
  showChapter();
} catch {
  el('identity').textContent = 'Manual unavailable or failed integrity verification. Use the installed bamboo-manual Skill. This site requires HTTPS or localhost and a complete matching bundle.';
}
