import { readdir, readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';

/**
 * Assemble a single self-contained WIT document combining:
 *   - WASI 0.2.12 packages from @bytecodealliance/jco's built-in WIT tree
 *   - The canonical `mesh-llm:plugin@0.2.0` WIT files from crates/mesh-llm-wasm-host/wit
 *   - A `jupyter-mesh-ts` world that extends `mesh-plugin` with direct synchronous
 *     `wasi:http/outgoing-handler` + `wasi:cli/environment` imports.
 */
export async function buildCombinedWit(projectDir) {
  const builtinRoot = resolve(
    projectDir,
    'node_modules/@bytecodealliance/jco/lib/wit/builtin/0.2.12',
  );
  const canonicalWitDir = resolve(projectDir, '../../crates/mesh-llm-wasm-host/wit');

  const blocks = [];

  for (const pkgDir of [
    'wasi-io',
    'wasi-clocks',
    'wasi-random',
    'wasi-filesystem',
    'wasi-sockets',
    'wasi-cli',
    'wasi-http',
  ]) {
    const raw = await readFile(join(builtinRoot, pkgDir, 'package.wit'), 'utf8');
    blocks.push(wrapAsNestedPackage(raw));
  }

  const entries = (await readdir(canonicalWitDir)).filter((f) => f.endsWith('.wit')).sort();
  let pkgHeader = '';
  const meshBodies = [];
  for (const name of entries) {
    const raw = await readFile(join(canonicalWitDir, name), 'utf8');
    const kept = [];
    for (const line of raw.split('\n')) {
      const trimmed = line.trim();
      if (trimmed.startsWith('package ')) {
        if (!pkgHeader) pkgHeader = trimmed.replace(/;$/, '');
        continue;
      }
      kept.push(line);
    }
    meshBodies.push(kept.join('\n'));
  }

  const extendedWorld = `
world jupyter-mesh-ts {
    include mesh-plugin;
    import wasi:cli/environment@0.2.12;
    import wasi:io/poll@0.2.12;
    import wasi:io/streams@0.2.12;
    import wasi:http/types@0.2.12;
    import wasi:http/outgoing-handler@0.2.12;
}
`;

  const nestedDeps = blocks.join('\n\n');
  return `${pkgHeader};\n\n${meshBodies.join('\n\n')}\n${extendedWorld}\n${nestedDeps}\n`;
}

function wrapAsNestedPackage(raw) {
  let pkgHeader = '';
  const kept = [];
  for (const line of raw.split('\n')) {
    const trimmed = line.trim();
    if (trimmed.startsWith('package ')) {
      pkgHeader = trimmed.replace(/;$/, '');
      continue;
    }
    kept.push(line);
  }
  return `${pkgHeader} {\n${kept.join('\n')}\n}`;
}
