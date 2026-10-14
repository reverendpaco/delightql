// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
'use strict';

// The DuckDB adapter for the delightql library: where it is installed.
//
//   const { Database } = require('delightql');
//   const { adapterDir } = require('delightql-duckdb');
//
//   const db = new Database('lake.duckdb', { adapterDir: adapterDir() });
//
// npm installs only the @delightql/duckdb-<platform> package this machine
// needs; it holds one executable, dql-fatboy-duckdb, which delightql starts
// when a handle's database is a DuckDB file and ends when the handle closes.
// The two packages meet only through that path, so each installs and
// upgrades on its own; whether they can talk is settled by their protocol
// handshake when the adapter starts, never assumed from version numbers.

const path = require('path');

function platformName() {
    return `${process.platform}-${process.arch}`;
}

// The directory holding dql-fatboy-duckdb, for `new Database(path, { adapterDir })`.
function adapterDir() {
    const platform = platformName();
    const pkg = `@delightql/duckdb-${platform}`;
    let dir;
    try {
        dir = path.dirname(require.resolve(`${pkg}/package.json`));
    } catch {
        throw new Error(`no DuckDB adapter for ${platform}: install ${pkg} (delightql-duckdb lists it as an optional dependency for each platform it is built for)`);
    }
    return path.join(dir, 'bin');
}

// The adapter executable itself.
function adapterPath() {
    return path.join(adapterDir(), process.platform === 'win32' ? 'dql-fatboy-duckdb.exe' : 'dql-fatboy-duckdb');
}

module.exports = { adapterDir, adapterPath };
