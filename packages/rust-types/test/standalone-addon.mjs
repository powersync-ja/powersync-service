// Build the Open Edition addon with scripts/build-rust-addon.mts, then pass its path.
// This file can also be compiled with Bun's strict AoT compiler and run against the same addon.
import assert from 'node:assert/strict';
import path from 'node:path';
import { loadRustAddon } from '../dist/index.js';

assert.ok(process.argv[2], 'Pass the path to a native addon');
const addonPath = path.resolve(process.argv[2]);
const addon = loadRustAddon(addonPath);
assert.equal(typeof addon.initializeRust, 'function');
assert.equal(loadRustAddon(addonPath), addon);

assert.throws(() => loadRustAddon(addonPath + '.missing.node'));
