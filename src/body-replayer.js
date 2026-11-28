/**
 * BodyReplayer — computes, for every proxy attempt, what body bytes would be
 * placed on the wire, which side effects fire, and which recovery actions the
 * proxy should take.
 *
 * Pure computation only: no sockets, no real upstream connections. The input
 * is a BodyStateMachine describing what happened to the original body plus
 * the proxy transform chain (compress/decompress) applied per attempt.
 */

import zlib from 'node:zlib';
import { BodyState } from './body-state-machine.js';

export const ReplayAction = Object.freeze({
  SEND_ORIGINAL: 'send-original',
  REPLAY_BUFFER: 'replay-buffer',
  EMPTY_REPLAY: 'empty-replay',
  SKIP: 'skip',
});

export const SideEffect = Object.freeze({
  EMPTY_REPLAY: 'EMPTY_REPLAY',
  TRUNCATED_BODY: 'TRUNCATED_BODY',
  DUPLICATE_SIDE_EFFECT: 'DUPLICATE_SIDE_EFFECT',
  DOUBLE_DECOMPRESSION: 'DOUBLE_DECOMPRESSION',
  TRANSFORM_FAILED: 'TRANSFORM_FAILED',
  MULTIPART_BOUNDARY_REWRITE: 'MULTIPART_BOUNDARY_REWRITE',
  CANCELLED: 'CANCELLED',
});

export const Recovery = Object.freeze({
  BUFFER_BODY_BEFORE_RETRY: 'buffer-body-before-retry',
  DISABLE_RETRY: 'disable-retry',
  FAIL_REQUEST: 'fail-request',
  PROPAGATE_ABORT: 'propagate-abort',
  RESET_TRANSFORM_CHAIN: 'reset-transform-chain',
  REPLAY_RAW_BYTES: 'replay-raw-bytes',
});

const DECOMPRESSORS = {
  gzip: zlib.gunzipSync,
  'x-gzip': zlib.gunzipSync,
  deflate: zlib.inflateSync,
  br: zlib.brotliDecompressSync,
};

const COMPRESSORS = {
  gzip: zlib.gzipSync,
  'x-gzip': zlib.gzipSync,
  deflate: zlib.deflateSync,
  br: zlib.brotliCompressSync,
};

function normalizeTransform(transform) {
  if (typeof transform === 'string') {
    const [op, encoding] = transform.split(':');
    return { op, encoding };
  }
  return transform;
}

/**
 * Apply a proxy transform chain to buffered bytes while tracking the
 * remaining content-encoding chain. Decompressing an already-decoded body
 * (the classic "second proxy decompresses again" bug) is detected and
 * reported as DOUBLE_DECOMPRESSION instead of throwing.
 *
 * With dryRun the chain bookkeeping runs without touching the bytes; used
 * for streaming bodies whose bytes are not materialized.
 */
export function applyTransforms(body, transforms, encodingChain, { dryRun = false } = {}) {
  const chain = [...encodingChain];
  const sideEffects = [];
  const recovery = [];
  let bytes = body;

  for (const raw of transforms) {
    const { op, encoding } = normalizeTransform(raw);
    if (op === 'identity') continue;

    if (op === 'decompress') {
      const outermost = chain[chain.length - 1];
      if (outermost === undefined || (encoding && outermost !== encoding)) {
        // The bytes were already decoded by a previous attempt/proxy.
        sideEffects.push(SideEffect.DOUBLE_DECOMPRESSION);
        recovery.push(Recovery.RESET_TRANSFORM_CHAIN);
        continue;
      }
      const decode = DECOMPRESSORS[outermost];
      try {
        if (!dryRun) bytes = decode(bytes);
        chain.pop();
      } catch {
        sideEffects.push(SideEffect.TRANSFORM_FAILED);
        recovery.push(Recovery.RESET_TRANSFORM_CHAIN);
      }
      continue;
    }

    if (op === 'compress') {
      const encode = COMPRESSORS[encoding];
      if (!encode) {
        sideEffects.push(SideEffect.TRANSFORM_FAILED);
        recovery.push(Recovery.RESET_TRANSFORM_CHAIN);
        continue;
      }
      if (!dryRun) bytes = encode(bytes);
      chain.push(encoding);
      continue;
    }

    sideEffects.push(SideEffect.TRANSFORM_FAILED);
    recovery.push(Recovery.RESET_TRANSFORM_CHAIN);
  }

  return { bytes, chain, sideEffects, recovery };
}

export class BodyReplayer {
  #machine;
  #transforms;
  /** Encoding chain of the bytes the proxy currently holds. */
  #currentChain;
  /** Cached body as last forwarded (post-transform); null until available. */
  #cache = null;
  /** True once any attempt delivered body bytes upstream. */
  #deliveredBytes = false;

  constructor(machine, { transforms = [] } = {}) {
    this.#machine = machine;
    this.#transforms = transforms;
    this.#currentChain = [...machine.encodingChain];
  }

  /**
   * Compute the plan for one attempt.
   *
   * @param {number} attempt 1-based attempt number
   * @param {{transforms?: Array}} options per-attempt proxy transforms
   * @returns {{attempt:number, action:string, body:Buffer|null, headers:object,
   *           sideEffects:string[], recovery:string[]}}
   */
  planAttempt(attempt, { transforms = this.#transforms } = {}) {
    const machine = this.#machine;

    if (machine.state === BodyState.ABORTED) {
      return this.#plan(attempt, ReplayAction.SKIP, null, {}, {
        sideEffects: [SideEffect.CANCELLED],
        recovery: [Recovery.PROPAGATE_ABORT],
      });
    }

    if (attempt === 1 || machine.state === BodyState.PRISTINE) {
      // The original stream is forwarded through the transform chain. When
      // the bytes are buffered, the proxy cache evolves to hold the body
      // exactly as forwarded — this is what later attempts replay.
      const buffered = machine.replayBuffer;
      const result = applyTransforms(
        buffered ?? Buffer.alloc(0),
        transforms,
        this.#currentChain,
        { dryRun: buffered === null },
      );
      this.#currentChain = result.chain;
      if (buffered !== null) this.#cache = result.bytes;
      if (machine.bytesRead > 0) this.#deliveredBytes = true;
      return this.#plan(attempt, ReplayAction.SEND_ORIGINAL, null, {
        'content-length': machine.expectedLength,
        'transfer-encoding': machine.chunked ? 'chunked' : null,
        'content-encoding': this.#formatChain(),
      }, { sideEffects: result.sideEffects, recovery: result.recovery });
    }

    // Retry against a body that was (partially) consumed by attempt 1.
    const duplicate = this.#deliveredBytes || machine.bytesRead > 0;
    const replayBuffer = this.#cache ?? machine.replayBuffer;

    if (replayBuffer !== null) {
      const result = applyTransforms(replayBuffer, transforms, this.#currentChain);
      this.#currentChain = result.chain;
      this.#cache = result.bytes;
      const sideEffects = [...result.sideEffects];
      const recovery = [...result.recovery];
      if (duplicate) sideEffects.push(SideEffect.DUPLICATE_SIDE_EFFECT);
      if (machine.state === BodyState.STREAMING) {
        // The first attempt is still consuming the stream; the buffer only
        // holds a prefix of the body.
        sideEffects.push(SideEffect.TRUNCATED_BODY);
        recovery.push(Recovery.BUFFER_BODY_BEFORE_RETRY);
      }
      if (machine.multipart && transforms.length > 0) {
        // Re-encoding a multipart body rewrites boundaries and corrupts
        // part framing; it must be replayed byte-identical.
        sideEffects.push(SideEffect.MULTIPART_BOUNDARY_REWRITE);
        recovery.push(Recovery.REPLAY_RAW_BYTES);
      }
      this.#deliveredBytes = true;
      return this.#plan(attempt, ReplayAction.REPLAY_BUFFER, result.bytes, {
        'content-length': result.bytes.length,
        'transfer-encoding': null, // chunked framing never survives replay
        'content-encoding': this.#formatChain(),
      }, { sideEffects, recovery });
    }

    // Body was consumed/streamed away and could not be cached (too large or
    // unknown length): the retry would send an empty, truncated body.
    const sideEffects = [SideEffect.EMPTY_REPLAY, SideEffect.TRUNCATED_BODY];
    if (duplicate) sideEffects.push(SideEffect.DUPLICATE_SIDE_EFFECT);
    return this.#plan(attempt, ReplayAction.EMPTY_REPLAY, Buffer.alloc(0), {
      'content-length': 0,
      'transfer-encoding': null,
      'content-encoding': this.#formatChain(),
    }, {
      sideEffects,
      recovery: [
        Recovery.BUFFER_BODY_BEFORE_RETRY,
        Recovery.DISABLE_RETRY,
        Recovery.FAIL_REQUEST,
      ],
    });
  }

  #formatChain() {
    return this.#currentChain.length ? this.#currentChain.join(', ') : null;
  }

  #plan(attempt, action, body, headers, { sideEffects, recovery }) {
    const cleanHeaders = {};
    for (const [name, value] of Object.entries(headers)) {
      if (value !== null && value !== undefined) cleanHeaders[name] = value;
    }
    return {
      attempt,
      action,
      body,
      headers: cleanHeaders,
      sideEffects: [...new Set(sideEffects)],
      recovery: [...new Set(recovery)],
    };
  }
}
