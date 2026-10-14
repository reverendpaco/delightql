#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// The DuckDB adapter's npm packages for the delightql library, built from
// what they are given (npm pack into OUT); nothing here compiles.
//
//   node pack.mjs platform PLATFORM ADAPTER VERSION OUT
//     @delightql/duckdb-<platform>: that platform's dql-fatboy-duckdb as
//     bin/dql-fatboy-duckdb (no `bin` field: it is not a command and never
//     lands on PATH), which npm installs only where its os and cpu match
//   node pack.mjs main VERSION OUT PLATFORM...
//     delightql-duckdb: index.js, whose adapterDir() names the installed
//     platform package's bin/, each platform package an optional dependency
//
// A platform is named as the dql command's packages name it: <os>-<cpu>
// (linux-x64, darwin-arm64). The Linux adapters are static, so one package
// serves glibc and musl alike.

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
  const stage = mkdtempSync(join(tmpdir(), 'delightql-duckdb-pack-'));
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
if (kind === 'platform' && args.length === 4) {
  const [platform, adapter, version, out] = args;
  const name = `bin/${basename(adapter)}`;
  pack({
    name: `@delightql/duckdb-${platform}`,
    version,
    description: `The DuckDB adapter for ${platform}, found by the delightql-duckdb package`,
    ...meta,
    ...fields(platform),
    files: [name],
  }, [[adapter, name, 0o755]], out);
} else if (kind === 'main' && args.length >= 3) {
  const [version, out, ...platforms] = args;
  platforms.forEach(fields);
  pack({
    name: 'delightql-duckdb',
    version,
    description: 'The DuckDB adapter for the delightql library',
    ...meta,
    main: 'index.js',
    files: ['index.js', 'README.md'],
    optionalDependencies: Object.fromEntries(platforms.map(p => [`@delightql/duckdb-${p}`, version])),
  }, [[join(here, 'index.js'), 'index.js'], [join(here, 'package-readme.md'), 'README.md']], out);
} else {
  console.error('usage: pack.mjs platform PLATFORM ADAPTER VERSION OUT | pack.mjs main VERSION OUT PLATFORM...');
  process.exit(2);
}
