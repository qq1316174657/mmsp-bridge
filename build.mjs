import { build } from 'esbuild';
import { copyFile, mkdir } from 'node:fs/promises';
await mkdir('dist/pages', {recursive: true});
await build({entryPoints: ['src/index.ts'], outfile: 'dist/main.js', platform: 'node', format: 'cjs', target: 'node22', bundle: true, minify: false, legalComments: 'eof'});
await copyFile('src/pages/config.html', 'dist/pages/config.html');
console.log('Built runtime and settings page; Node.js 22+ required.');
