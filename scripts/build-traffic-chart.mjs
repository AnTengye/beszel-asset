import { cp } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const source = resolve(root, 'node_modules/uplot/dist');
const target = resolve(root, 'internal/httpapi/web');

await cp(resolve(source, 'uPlot.iife.min.js'), resolve(target, 'uplot.min.js'));
await cp(resolve(source, 'uPlot.min.css'), resolve(target, 'uplot.min.css'));
