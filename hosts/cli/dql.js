#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// The dql command, as npm installs it: runs the binary in this platform's
// package (@delightql/cli-<platform>, an optional dependency npm installs only
// where it runs), with every argument, the terminal and the exit status passed
// through.
'use strict';

const { spawn } = require('child_process');

const platform = `${process.platform}-${process.arch}`;
const name = process.platform === 'win32' ? 'dql.exe' : 'dql';
let binary;
try {
    binary = require.resolve(`@delightql/cli-${platform}/bin/${name}`);
} catch {
    console.error(`dql: delightql-cli has no build for ${platform} (@delightql/cli-${platform} is not installed)`);
    process.exit(1);
}

const child = spawn(binary, process.argv.slice(2), { stdio: 'inherit' });
// The terminal sends Ctrl-C to dql itself, which decides what it means (a
// running query cancels); this process only must not die of it first.
process.on('SIGINT', () => {});
for (const signal of ['SIGTERM', 'SIGHUP']) process.on(signal, () => child.kill(signal));
child.on('error', error => {
    console.error(`dql: cannot run ${binary}: ${error.message}`);
    process.exit(1);
});
child.on('exit', (code, signal) => {
    if (signal) {
        process.removeAllListeners(signal);
        process.kill(process.pid, signal);
    } else {
        process.exit(code);
    }
});
