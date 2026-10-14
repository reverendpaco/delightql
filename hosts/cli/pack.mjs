#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// The dql command's npm packages, built from what they are given (npm pack
// into OUT); nothing here compiles.
//
//   node pack.mjs platform PLATFORM BINARY VERSION OUT [COMPANION...]
//     @delightql/cli-<platform>: that platform's dql as bin/dql, each
//     COMPANION beside it under its own name (the DuckDB adapter,
//     dql-fatboy-duckdb, which dql finds next to itself), which npm installs
//     only where its os and cpu match
//   node pack.mjs main VERSION OUT PLATFORM...
//     delightql-cli: the dql command (dql.js), which runs whichever platform
//     package npm installed, each one an optional dependency
//
// A platform is named as Node names it: <os>-<cpu> (linux-x64, darwin-arm64).
// The Linux binaries are static, so one package serves glibc and musl alike.

import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const license = join(here, '..', '..', 'LICENSE');
const meta = {
  license: 'Apache-2.0',
  homepage: 'https://delightql.org',
  repository: { type: 'git', url: 'git+https://github.com/reverendpaco/delightql.git' },
};

function fields(platform) {
  const [os, cpu, ...rest] = platform.split('-');
  if (!['linux', 'darwin', 'win32'].includes(os) || !['x64', 'arm64'].includes(cpu) || rest.length) {
    throw new Error(`not a platform name: ${platform}`);
  }
  return { os: [os], cpu: [cpu] };
}

function pack(manifest, files, out) {
  const stage = mkdtempSync(join(tmpdir(), 'delightql-cli-pack-'));
  try {
    for (const [from, to, mode] of [...files, [license, 'LICENSE']]) {
      mkdirSync(dirname(join(stage, to)), { recursive: true });
      copyFileSync(from, join(stage, to));
      if (mode) chmodSync(join(stage, to), mode);
    }
    writeFileSync(join(stage, 'package.json'), `${JSON.stringify(manifest, null, 2)}\n`);
    const name = execFileSync('npm', ['pack', '--silent', '--pack-destination', resolve(out)],
      { cwd: stage, encoding: 'utf8' }).trim();
    console.log(`✓ ${join(out, name)}`);
  } finally {
    rmSync(stage, { recursive: true, force: true });
  }
}

const [kind, ...args] = process.argv.slice(2);
if (kind === 'platform' && args.length >= 4) {
  const [platform, binary, version, out, ...companions] = args;
  const name = platform.startsWith('win32-') ? 'dql.exe' : 'dql';
  const files = [[binary, `bin/${name}`, 0o755], ...companions.map(c => [c, `bin/${basename(c)}`, 0o755])];
  pack({
    name: `@delightql/cli-${platform}`,
    version,
    description: `The dql command for ${platform}, run by the delightql-cli package`,
    ...meta,
    ...fields(platform),
    files: files.map(([, to]) => to),
  }, files, out);
} else if (kind === 'main' && args.length >= 3) {
  const [version, out, ...platforms] = args;
  platforms.forEach(fields);
  pack({
    name: 'delightql-cli',
    version,
    description: 'The dql command line for DelightQL, a query language that transpiles to SQL',
    ...meta,
    bin: { dql: 'bin/dql.js' },
    files: ['bin/dql.js', 'README.md'],
    optionalDependencies: Object.fromEntries(platforms.map(p => [`@delightql/cli-${p}`, version])),
  }, [[join(here, 'dql.js'), 'bin/dql.js', 0o755], [join(here, 'package-readme.md'), 'README.md']], out);
} else {
  console.error('usage: pack.mjs platform PLATFORM BINARY VERSION OUT [COMPANION...] | pack.mjs main VERSION OUT PLATFORM...');
  process.exit(2);
}
