/**
 * BodyStateMachine — tracks the lifecycle of a proxied HTTP request body.
 *
 * States:
 *   pristine  — headers seen, no body bytes read yet
 *   streaming — one or more bytes read, body not fully consumed
 *   consumed  — the body stream reached its end (known length hit, or end())
 *   aborted   — the request was cancelled before the body was consumed
 *
 * The machine also maintains a replay buffer. A body is only replayable if
 * every byte was buffered and the total size never exceeded maxCacheBytes.
 * Large or unknown-length bodies that overflow the cache are evicted and can
 * never be replayed — retries against them produce an empty replay.
 */

export const BodyState = Object.freeze({
  PRISTINE: 'pristine',
  STREAMING: 'streaming',
  CONSUMED: 'consumed',
  ABORTED: 'aborted',
});

export class BodyStateError extends Error {
  constructor(message) {
    super(message);
    this.name = 'BodyStateError';
  }
}

export const DEFAULT_MAX_CACHE_BYTES = 1024 * 1024; // 1 MiB

export function parseEncodingChain(contentEncoding) {
  if (!contentEncoding) return [];
  return String(contentEncoding)
    .split(',')
    .map((token) => token.trim().toLowerCase())
    .filter((token) => token && token !== 'identity');
}

export class BodyStateMachine {
  #chunks = [];
  #bufferedBytes = 0;
  #cacheable;

  constructor({
    contentLength = null,
    transferEncoding = null,
    contentEncoding = null,
    contentType = null,
    maxCacheBytes = DEFAULT_MAX_CACHE_BYTES,
  } = {}) {
    this.contentLength = contentLength === null ? null : Number(contentLength);
    this.transferEncoding = transferEncoding;
    this.contentType = contentType;
    this.maxCacheBytes = maxCacheBytes;
    this.encodingChain = parseEncodingChain(contentEncoding);
    this.state = BodyState.PRISTINE;
    this.bytesRead = 0;
    // A body with a declared length larger than the cache can never be
    // replayed; do not even start buffering it.
    this.#cacheable =
      this.expectedLength === null || this.expectedLength <= maxCacheBytes;
  }

  get chunked() {
    return /(?:^|,)\s*chunked\s*$/i.test(this.transferEncoding ?? '');
  }

  get multipart() {
    return /^multipart\//i.test(this.contentType ?? '');
  }

  /** Declared body length; null for chunked/unknown bodies. */
  get expectedLength() {
    if (this.chunked) return null;
    return this.contentLength;
  }

  /** True while every byte read so far is still buffered for replay. */
  get replayable() {
    return this.#cacheable && this.state !== BodyState.ABORTED;
  }

  /** Buffered replay bytes, or null when the body was (partially) evicted. */
  get replayBuffer() {
    if (!this.#cacheable || this.#chunks.length === 0) {
      return this.#cacheable && this.bytesRead === 0 ? Buffer.alloc(0) : null;
    }
    return Buffer.concat(this.#chunks, this.#bufferedBytes);
  }

  read(chunk) {
    if (this.state === BodyState.ABORTED) {
      throw new BodyStateError('cannot read: body was aborted');
    }
    if (this.state === BodyState.CONSUMED) {
      throw new BodyStateError('cannot read: body already consumed');
    }
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    if (buffer.length === 0) return;
    this.bytesRead += buffer.length;
    if (this.#cacheable) {
      if (this.#bufferedBytes + buffer.length > this.maxCacheBytes) {
        this.#evict();
      } else {
        this.#chunks.push(buffer);
        this.#bufferedBytes += buffer.length;
      }
    }
    this.state = BodyState.STREAMING;
    const expected = this.expectedLength;
    if (expected !== null && this.bytesRead >= expected) {
      this.state = BodyState.CONSUMED;
    }
  }

  /** Signal the end of the body stream (required for chunked bodies). */
  end() {
    if (this.state === BodyState.ABORTED) return;
    this.state = BodyState.CONSUMED;
  }

  /** Cancel the in-flight body. No-op once the body is fully consumed. */
  cancel() {
    if (this.state === BodyState.CONSUMED) return;
    this.state = BodyState.ABORTED;
    this.#evict();
  }

  #evict() {
    this.#cacheable = false;
    this.#chunks = [];
    this.#bufferedBytes = 0;
  }
}
