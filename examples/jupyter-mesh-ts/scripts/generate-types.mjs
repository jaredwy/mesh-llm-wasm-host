import { mkdir, rm, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { buildCombinedWit } from './wit-world.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const projectDir = resolve(__dirname, '..');
const tmpWit = resolve(projectDir, 'dist/combined.wit');
const outDir = resolve(projectDir, 'src/generated');

await mkdir(dirname(tmpWit), { recursive: true });
await writeFile(tmpWit, await buildCombinedWit(projectDir), 'utf8');

try {
  const jcoBin = resolve(projectDir, 'node_modules/.bin/jco');
  execFileSync(jcoBin, ['types', tmpWit, '--world-name', 'jupyter-mesh-ts', '-o', outDir], {
    cwd: projectDir,
    stdio: 'inherit',
  });
} finally {
  await rm(tmpWit, { force: true });
}
