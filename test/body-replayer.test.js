import { test } from 'node:test';
import assert from 'node:assert/strict';
import zlib from 'node:zlib';
import { BodyStateMachine } from '../src/body-state-machine.js';
import {
  applyTransforms,
  BodyReplayer,
  ReplayAction,
  Recovery,
  SideEffect,
} from '../src/body-replayer.js';

test('attempt 1 sends the original stream untouched', () => {
  const machine = new BodyStateMachine({ contentLength: 5 });
  machine.read(Buffer.alloc(5));
  const replayer = new BodyReplayer(machine);
  const plan = replayer.planAttempt(1);
  assert.equal(plan.action, ReplayAction.SEND_ORIGINAL);
  assert.equal(plan.body, null);
  assert.deepEqual(plan.sideEffects, []);
});

test('small consumed body replays buffered bytes with fixed length', () => {
  const payload = Buffer.from('{"hello":"world"}');
  const machine = new BodyStateMachine({ contentLength: payload.length });
  machine.read(payload);
  const replayer = new BodyReplayer(machine);
  replayer.planAttempt(1);
  const plan = replayer.planAttempt(2);
  assert.equal(plan.action, ReplayAction.REPLAY_BUFFER);
  assert.deepEqual(plan.body, payload);
  assert.equal(plan.headers['content-length'], payload.length);
  assert.equal(plan.headers['transfer-encoding'], undefined);
  // Attempt 1 already delivered these bytes upstream.
  assert.ok(plan.sideEffects.includes(SideEffect.DUPLICATE_SIDE_EFFECT));
});

test('chunked replay strips transfer-encoding and sets content-length', () => {
  const machine = new BodyStateMachine({ transferEncoding: 'chunked' });
  machine.read(Buffer.from('a'.repeat(100)));
  machine.end();
  const replayer = new BodyReplayer(machine);
  const first = replayer.planAttempt(1);
  assert.equal(first.headers['transfer-encoding'], 'chunked');
  const retry = replayer.planAttempt(2);
  assert.equal(retry.action, ReplayAction.REPLAY_BUFFER);
  assert.equal(retry.headers['transfer-encoding'], undefined);
  assert.equal(retry.headers['content-length'], 100);
});

test('partially streamed body that overflowed cache yields empty replay', () => {
  const machine = new BodyStateMachine({ transferEncoding: 'chunked', maxCacheBytes: 4 });
  machine.read(Buffer.alloc(4));
  machine.read(Buffer.alloc(4)); // evicts the buffer mid-stream
  const replayer = new BodyReplayer(machine);
  replayer.planAttempt(1);
  const plan = replayer.planAttempt(2);
  assert.equal(plan.action, ReplayAction.EMPTY_REPLAY);
  assert.equal(plan.body.length, 0);
  assert.equal(plan.headers['content-length'], 0);
  assert.ok(plan.sideEffects.includes(SideEffect.EMPTY_REPLAY));
  assert.ok(plan.sideEffects.includes(SideEffect.TRUNCATED_BODY));
  assert.ok(plan.sideEffects.includes(SideEffect.DUPLICATE_SIDE_EFFECT));
  assert.ok(plan.recovery.includes(Recovery.BUFFER_BODY_BEFORE_RETRY));
  assert.ok(plan.recovery.includes(Recovery.DISABLE_RETRY));
  assert.ok(plan.recovery.includes(Recovery.FAIL_REQUEST));
});

test('large request beyond cache limit cannot be replayed', () => {
  const machine = new BodyStateMachine({ contentLength: 2 * 1024 * 1024 });
  machine.read(Buffer.alloc(2 * 1024 * 1024));
  const replayer = new BodyReplayer(machine);
  replayer.planAttempt(1);
  const plan = replayer.planAttempt(2);
  assert.equal(plan.action, ReplayAction.EMPTY_REPLAY);
  assert.ok(plan.sideEffects.includes(SideEffect.EMPTY_REPLAY));
});

test('gzip chain: attempt 1 decompresses, retry by another proxy double-decompresses', () => {
  const raw = Buffer.from('compressed payload');
  const gzipped = zlib.gzipSync(raw);
  const machine = new BodyStateMachine({
    contentLength: gzipped.length,
    contentEncoding: 'gzip',
  });
  machine.read(gzipped);
  const replayer = new BodyReplayer(machine, { transforms: ['decompress:gzip'] });
  replayer.planAttempt(1);
  const retry = replayer.planAttempt(2);
  assert.equal(retry.action, ReplayAction.REPLAY_BUFFER);
  assert.deepEqual(retry.body, raw);
  // The cache already holds decoded bytes; the retrying proxy applies the
  // same decompress transform again — the duplicate-decompression bug.
  assert.ok(retry.sideEffects.includes(SideEffect.DOUBLE_DECOMPRESSION));
  assert.ok(retry.recovery.includes(Recovery.RESET_TRANSFORM_CHAIN));
  assert.equal(retry.headers['content-encoding'], undefined);
});

test('gzip chain: decompressing a still-encoded replay succeeds once', () => {
  const raw = Buffer.from('compressed payload');
  const gzipped = zlib.gzipSync(raw);
  const machine = new BodyStateMachine({
    contentLength: gzipped.length,
    contentEncoding: 'gzip',
  });
  machine.read(gzipped);
  const replayer = new BodyReplayer(machine); // attempt 1: no transforms
  replayer.planAttempt(1);
  const retry = replayer.planAttempt(2, { transforms: ['decompress:gzip'] });
  assert.deepEqual(retry.body, raw);
  assert.ok(!retry.sideEffects.includes(SideEffect.DOUBLE_DECOMPRESSION));
  const again = replayer.planAttempt(3, { transforms: ['decompress:gzip'] });
  assert.ok(again.sideEffects.includes(SideEffect.DOUBLE_DECOMPRESSION));
  assert.deepEqual(again.body, raw); // bytes left untouched
});

test('stacked compression chain decodes outermost encoding first', () => {
  const raw = Buffer.from('double wrapped');
  const wrapped = zlib.gzipSync(zlib.brotliCompressSync(raw));
  const machine = new BodyStateMachine({
    contentLength: wrapped.length,
    contentEncoding: 'br, gzip',
  });
  machine.read(wrapped);
  const replayer = new BodyReplayer(machine, { transforms: ['decompress'] });
  replayer.planAttempt(1);
  const retry = replayer.planAttempt(2, { transforms: [] });
  assert.deepEqual(retry.body, zlib.brotliCompressSync(raw));
  assert.equal(retry.headers['content-encoding'], 'br');
});

test('retry while the first attempt is still streaming flags truncation', () => {
  const machine = new BodyStateMachine({ contentLength: 100 });
  machine.read(Buffer.alloc(40));
  const replayer = new BodyReplayer(machine);
  replayer.planAttempt(1);
  const retry = replayer.planAttempt(2);
  assert.equal(retry.action, ReplayAction.REPLAY_BUFFER);
  assert.equal(retry.body.length, 40);
  assert.ok(retry.sideEffects.includes(SideEffect.TRUNCATED_BODY));
  assert.ok(retry.recovery.includes(Recovery.BUFFER_BODY_BEFORE_RETRY));
});

test('multipart body replays byte-identical and flags transforms', () => {
  const boundary = '----meshboundary';
  const payload = Buffer.from(
    `--${boundary}\r\nContent-Disposition: form-data; name="f"\r\n\r\nabc\r\n--${boundary}--\r\n`,
  );
  const machine = new BodyStateMachine({
    contentLength: payload.length,
    contentType: `multipart/form-data; boundary=${boundary}`,
  });
  machine.read(payload);
  const replayer = new BodyReplayer(machine);
  replayer.planAttempt(1);
  const retry = replayer.planAttempt(2);
  assert.equal(retry.action, ReplayAction.REPLAY_BUFFER);
  assert.deepEqual(retry.body, payload);
  assert.ok(!retry.sideEffects.includes(SideEffect.MULTIPART_BOUNDARY_REWRITE));
  const transformed = replayer.planAttempt(3, { transforms: ['compress:gzip'] });
  assert.ok(transformed.sideEffects.includes(SideEffect.MULTIPART_BOUNDARY_REWRITE));
  assert.ok(transformed.recovery.includes(Recovery.REPLAY_RAW_BYTES));
});

test('cancelled body skips the retry and propagates the abort', () => {
  const machine = new BodyStateMachine({ contentLength: 10 });
  machine.read(Buffer.alloc(4));
  machine.cancel();
  const replayer = new BodyReplayer(machine);
  const plan = replayer.planAttempt(2);
  assert.equal(plan.action, ReplayAction.SKIP);
  assert.equal(plan.body, null);
  assert.ok(plan.sideEffects.includes(SideEffect.CANCELLED));
  assert.ok(plan.recovery.includes(Recovery.PROPAGATE_ABORT));
});

test('retry on a pristine body still sends the original stream', () => {
  const machine = new BodyStateMachine({ contentLength: 10 });
  const replayer = new BodyReplayer(machine);
  const plan = replayer.planAttempt(2);
  assert.equal(plan.action, ReplayAction.SEND_ORIGINAL);
});

test('applyTransforms reports failures without throwing', () => {
  const result = applyTransforms(Buffer.from('not gzip'), ['decompress:gzip'], ['gzip']);
  assert.ok(result.sideEffects.includes(SideEffect.TRANSFORM_FAILED));
  assert.deepEqual(result.bytes, Buffer.from('not gzip'));
});
