// Exercise the actual Wasm file adapter with deterministic host IO failures.
import fs from 'node:fs';
import assert from 'node:assert/strict';
import { syncBuiltinESMExports } from 'node:module';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { attachmentRequest } from './attachment_wasm.mjs';

const root = fileURLToPath(new URL('..', import.meta.url));
const directory = join(root, '_interop', 'wasm-attachment');
fs.mkdirSync(directory, {recursive:true});
const report = join(directory, 'report.json');
fs.rmSync(report, {force:true});
const source = join(root, 'examples', 'files', 'zstd-summary.mcap');
const digest = path => createHash('sha256').update(fs.readFileSync(path)).digest('hex');
const original = digest(source);
const listing = await attachmentRequest(source, {operation:'list'}, {build:true});
assert.equal(listing.status, 'ok');
const [item] = listing.attachments;
assert.equal(item.offset, '6926');
const expected = Buffer.from('{"unit":"test"}');
const preview = await attachmentRequest(source, {operation:'range', offset:item.offset, start:'0', length:'15'});
assert.equal(preview.status, 'ok');
assert.equal(preview.data_hex, expected.toString('hex'));
const request = {operation:'extract', offset:item.offset};
const checks = [];
const failures = [];
for (const mode of ['success', 'existing', 'unknown', 'short', 'zero', 'collision', 'reuse', 'truncated', 'replacement', 'cleanup']) {
  const work = fs.mkdtempSync(join(directory, 'io-'));
  const destination = join(work, 'calibration.bin');
  const unrelated = Buffer.from('held by another operation');
  const {openSync, closeSync, unlinkSync, writeSync, fsyncSync} = fs;
  let descriptor, stage, injected = false;
  const extras = [];
  if (mode === 'existing') fs.writeFileSync(destination, unrelated);
  fs.openSync = function(path, flags, ...args) {
    if (flags !== 'wx' || typeof path !== 'string' || !path.endsWith('.part')) return openSync(path, flags, ...args);
    stage = path;
    if (mode === 'collision') {
      injected = true;
      fs.writeFileSync(path, unrelated);
    }
    descriptor = openSync(path, flags, ...args);
    return descriptor;
  };
  fs.writeSync = function(fd, bytes, offset, length, ...rest) {
    if (fd === descriptor && (mode === 'zero' || mode === 'short')) {
      injected = true;
      if (mode === 'zero') return 0;
      length = Math.min(3, length);
    }
    return writeSync(fd, bytes, offset, length, ...rest);
  };
  fs.fsyncSync = function(fd) {
    if (fd === descriptor && mode === 'truncated') {
      injected = true;
      fs.ftruncateSync(fd, 3);
    }
    return fsyncSync(fd);
  };
  fs.closeSync = function(fd) {
    closeSync(fd);
    if (fd !== descriptor || injected) return;
    if (mode === 'reuse') {
      injected = true;
      // The source descriptor may already have been released. Reserve it
      // as well to force reuse of the exact number whose close failed.
      while (!extras.includes(descriptor) && extras.length < 16) {
        extras.push(openSync(source, 'r'));
      }
      throw new Error('injected close failure');
    }
    if (mode === 'replacement') {
      injected = true;
      fs.renameSync(stage, join(work, 'detached'));
      fs.writeFileSync(stage, unrelated);
    }
  };
  fs.unlinkSync = function(path) {
    if (path === stage && mode === 'cleanup') {
      injected = true;
      throw new Error('injected cleanup failure');
    }
    return unlinkSync(path);
  };
  syncBuiltinESMExports();
  let result, error;
  try {
    result = await attachmentRequest(source, mode === 'unknown' ? {...request,offset:'0'} : request, {destination});
  } catch (e) {
    error = e;
  } finally {
    Object.assign(fs, {openSync, closeSync, unlinkSync, writeSync, fsyncSync});
    syncBuiltinESMExports();
  }
  try {
    if (!['success','existing','unknown'].includes(mode)) assert.ok(injected, 'fault not exercised');
    if (mode === 'success' || mode === 'short') {
      assert.ifError(error);
      assert.equal(result.status, 'ok');
      assert.equal(result.written_bytes, '15');
      assert.equal(result.payload_crc_verified, true);
      assert.deepEqual(fs.readFileSync(destination), expected);
    } else if (mode === 'existing') {
      assert.equal(error?.code, 'EEXIST');
      assert.deepEqual(fs.readFileSync(destination), unrelated);
    } else if (mode === 'cleanup') {
      assert.match(error?.message ?? '', /output published.*cleanup/);
      assert.deepEqual(fs.readFileSync(destination), expected);
    } else {
      if (mode === 'unknown') {
        assert.equal(result?.status, 'error');
        assert.match(result.error, /unknown Attachment offset/);
      } else {
        assert.ok(error, 'invalid output unexpectedly accepted');
      }
      assert.ok(!fs.existsSync(destination), 'unexpected destination');
    }
    if (mode === 'collision' || mode === 'replacement') {
      assert.deepEqual(fs.readFileSync(stage), unrelated);
    } else if (stage && mode !== 'cleanup') {
      assert.ok(!fs.existsSync(stage), 'owned staging file not cleaned up');
    }
    if (mode === 'reuse') {
      assert.ok(extras.includes(descriptor));
      assert.ok(fs.fstatSync(descriptor).isFile(), 'unrelated descriptor was closed');
    }
    assert.equal(digest(source), original);
    checks.push({mode, outcome:'passed', injected});
  } catch (e) {
    failures.push(mode + ' ' + e.message);
  } finally {
    for (const extra of extras) {
      try { closeSync(extra); } catch (e) { if (e.code !== 'EBADF') throw e; }
    }
    // Only files created by this probe in its private temporary directory.
    for (const file of fs.readdirSync(work)) fs.unlinkSync(join(work, file));
    fs.rmdirSync(work);
  }
}
assert.equal(failures.length, 0, failures.join('\n'));
fs.writeFileSync(report, JSON.stringify({result:'passed', input_sha256:original, checks}, null, 2) + '\n');
console.log('Wasm attachment host passed ' + checks.length + ' publication and cleanup cases');
