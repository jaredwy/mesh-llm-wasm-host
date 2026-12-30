import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { componentize } from '@bytecodealliance/componentize-js';
import { buildCombinedWit } from './wit-world.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const projectDir = resolve(__dirname, '..');
const bundlePath = resolve(projectDir, 'dist/bundle.js');
const outPath = resolve(projectDir, 'dist/jupyter-mesh.wasm');

const [jsSource, witWorld] = await Promise.all([
  readFile(bundlePath, 'utf8'),
  buildCombinedWit(projectDir),
]);

const { component } = await componentize(jsSource, {
  witWorld,
  worldName: 'jupyter-mesh-ts',
  // Disable StarlingMonkey's built-in C++ `fetch()`/`fetch-event` shims
  // (which double-free `cabi_realloc` buffers inside `post_call` in
  // componentize-js 0.19.3) and drive `wasi:http/outgoing-handler@0.2.12`
  // directly through JS WIT bindings.
  disableFeatures: ['http', 'fetch-event'],
});

await mkdir(dirname(outPath), { recursive: true });
await writeFile(outPath, component);
console.log(`Built ${outPath} (${(component.byteLength / (1024 * 1024)).toFixed(2)} MiB)`);
