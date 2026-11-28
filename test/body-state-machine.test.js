import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  BodyState,
  BodyStateError,
  BodyStateMachine,
  parseEncodingChain,
} from '../src/body-state-machine.js';

test('fixed-length body: pristine -> streaming -> consumed', () => {
  const machine = new BodyStateMachine({ contentLength: 10 });
  assert.equal(machine.state, BodyState.PRISTINE);
  machine.read(Buffer.alloc(4));
  assert.equal(machine.state, BodyState.STREAMING);
  assert.equal(machine.bytesRead, 4);
  machine.read(Buffer.alloc(6));
  assert.equal(machine.state, BodyState.CONSUMED);
  assert.equal(machine.replayBuffer.length, 10);
});

test('chunked body has unknown length and stays streaming until end()', () => {
  const machine = new BodyStateMachine({ transferEncoding: 'chunked' });
  assert.equal(machine.chunked, true);
  assert.equal(machine.expectedLength, null);
  machine.read(Buffer.from('hello'));
  machine.read(Buffer.from('world'));
  assert.equal(machine.state, BodyState.STREAMING);
  machine.end();
  assert.equal(machine.state, BodyState.CONSUMED);
  assert.equal(machine.replayBuffer.toString(), 'helloworld');
});

test('cancel aborts the body, blocks reads and drops the buffer', () => {
  const machine = new BodyStateMachine({ contentLength: 100 });
  machine.read(Buffer.alloc(10));
  machine.cancel();
  assert.equal(machine.state, BodyState.ABORTED);
  assert.equal(machine.replayable, false);
  assert.equal(machine.replayBuffer, null);
  assert.throws(() => machine.read(Buffer.alloc(1)), BodyStateError);
});

test('cancel after full consumption is a no-op', () => {
  const machine = new BodyStateMachine({ contentLength: 3 });
  machine.read(Buffer.alloc(3));
  machine.cancel();
  assert.equal(machine.state, BodyState.CONSUMED);
});

test('body larger than maxCacheBytes is never buffered', () => {
  const machine = new BodyStateMachine({ contentLength: 2048, maxCacheBytes: 1024 });
  assert.equal(machine.replayable, false);
  machine.read(Buffer.alloc(2048));
  assert.equal(machine.state, BodyState.CONSUMED);
  assert.equal(machine.replayBuffer, null);
});

test('buffer is evicted when incremental reads overflow the cache', () => {
  const machine = new BodyStateMachine({ transferEncoding: 'chunked', maxCacheBytes: 8 });
  machine.read(Buffer.alloc(5));
  assert.equal(machine.replayable, true);
  machine.read(Buffer.alloc(5));
  assert.equal(machine.replayable, false);
  assert.equal(machine.replayBuffer, null);
});

test('reading a consumed body throws', () => {
  const machine = new BodyStateMachine({ contentLength: 2 });
  machine.read(Buffer.alloc(2));
  assert.throws(() => machine.read(Buffer.alloc(1)), BodyStateError);
});

test('parseEncodingChain splits stacked encodings and drops identity', () => {
  assert.deepEqual(parseEncodingChain('gzip, br'), ['gzip', 'br']);
  assert.deepEqual(parseEncodingChain('identity'), []);
  assert.deepEqual(parseEncodingChain(null), []);
});
