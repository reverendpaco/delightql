#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// The binding's npm packages, built from what they are given (npm pack into
// OUT); nothing here compiles.
//
//   node pack.mjs platform PLATFORM LIBRARY VERSION OUT
//     @delightql/lib-<platform>: that platform's C library alone, which npm
//     installs only where its os, cpu and libc match
//   node pack.mjs main VERSION OUT PLATFORM...
//     delightql: index.js, koffi, and each platform package as an optional
//     dependency, so an install fetches only the one that runs there
//
// A platform is named as Node names it: <os>-<cpu>, with -gnu or -musl on
// Linux (linux-x64-gnu, win32-arm64, darwin-x64).

import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const license = join(here, '..', '..', 'LICENSE');

function fields(platform) {
  const [os, cpu, libc] = platform.split('-');
  if (!['linux', 'darwin', 'win32'].includes(os) || !['x64', 'arm64'].includes(cpu)
      || (os === 'linux') !== ['gnu', 'musl'].includes(libc)) {
    throw new Error(`not a platform name: ${platform}`);
  }
  return { os: [os], cpu: [cpu], ...(libc ? { libc: [libc === 'gnu' ? 'glibc' : 'musl'] } : {}) };
}

// Each file is a path, packed under its own name, or [path, name].
function pack(manifest, files, out) {
  const stage = mkdtempSync(join(tmpdir(), 'delightql-pack-'));
  try {
    for (const file of [...files, license]) {
      const [from, to] = Array.isArray(file) ? file : [file, basename(file)];
      copyFileSync(from, join(stage, to));
    }
    writeFileSync(join(stage, 'package.json'), `${JSON.stringify(manifest, null, 2)}\n`);
    const name = execFileSync('npm', ['pack', '--silent', '--pack-destination', resolve(out)],
      { cwd: stage, encoding: 'utf8' }).trim();
    console.log(`✓ ${join(out, name)}`);
  } finally {
    rmSync(stage, { recursive: true, force: true });
  }
}

const source = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));
const links = { license: source.license, homepage: source.homepage, repository: source.repository };

const [kind, ...args] = process.argv.slice(2);
if (kind === 'platform' && args.length === 4) {
  const [platform, library, version, out] = args;
  pack({
    name: `@delightql/lib-${platform}`,
    version,
    description: `The DelightQL C library for ${platform}, loaded by the delightql package`,
    ...links,
    ...fields(platform),
    files: [basename(library)],
  }, [library], out);
} else if (kind === 'main' && args.length >= 3) {
  const [version, out, ...platforms] = args;
  platforms.forEach(fields);
  pack({
    name: source.name,
    version,
    description: source.description,
    ...links,
    main: 'index.js',
    files: ['index.js', 'README.md'],
    dependencies: source.dependencies,
    optionalDependencies: Object.fromEntries(platforms.map(p => [`@delightql/lib-${p}`, version])),
  }, [join(here, 'index.js'), [join(here, 'package-readme.md'), 'README.md']], out);
} else {
  console.error('usage: pack.mjs platform PLATFORM LIBRARY VERSION OUT | pack.mjs main VERSION OUT PLATFORM...');
  process.exit(2);
}
