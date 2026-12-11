'use strict'

const {
  isBlobLike,
  isFormDataLike,
  isStream,
  isIterable
} = require('../core/util')
const { InvalidArgumentError } = require('../core/errors')
const { kInterceptorKind } = require('../core/symbols')

const DEFAULT_MAX_BUFFER_SIZE = 10 * 1024 * 1024

function isBufferLike (body) {
  return Buffer.isBuffer(body) ||
    body instanceof ArrayBuffer ||
    ArrayBuffer.isView(body)
}

async function collectChunks (iterable, maxBufferSize) {
  const chunks = []
  let total = 0
  for await (const chunk of iterable) {
    if (chunk == null) {
      continue
    }
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
    total += buffer.length
    if (total > maxBufferSize) {
      throw new InvalidArgumentError(
        `request body exceeds the replayable body buffer limit (${maxBufferSize} bytes)`
      )
    }
    chunks.push(buffer)
  }
  return Buffer.concat(chunks, total)
}

// Buffers the body once into a value the client can resend verbatim. Bodies
// already in-memory and replayable pass through without an extra copy.
async function materialize (body, maxBufferSize) {
  if (body == null) {
    return null
  }

  if (isBufferLike(body) || typeof body === 'string' || Array.isArray(body)) {
    return body
  }

  if (isBlobLike(body)) {
    if (body.size != null && body.size > maxBufferSize) {
      throw new InvalidArgumentError(
        `request body exceeds the replayable body buffer limit (${maxBufferSize} bytes)`
      )
    }
    return Buffer.from(await body.arrayBuffer())
  }

  if (isFormDataLike(body)) {
    // Lazily required so non-FormData callers never load the fetch stack.
    const { extractBody } = require('../web/fetch/body')
    const [bodyStream] = extractBody(body)
    return collectChunks(bodyStream.stream, maxBufferSize)
  }

  if (
    isStream(body) ||
    isIterable(body)
  ) {
    return collectChunks(body, maxBufferSize)
  }

  // Unknown body shape: leave it untouched instead of buffering it
  // incorrectly; the retry handler keeps its existing disturbed check.
  return body
}

function headersWithoutContentLength (headers) {
  if (headers == null) {
    return null
  }

  if (Array.isArray(headers)) {
    const filtered = []
    for (let i = 0; i < headers.length; i += 2) {
      if (String(headers[i]).toLowerCase() !== 'content-length') {
        filtered.push(headers[i], headers[i + 1])
      }
    }
    return filtered
  }

  const filtered = {}
  for (const key of Object.keys(headers)) {
    if (key.toLowerCase() !== 'content-length') {
      filtered[key] = headers[key]
    }
  }
  return filtered
}

/**
 * Buffers every request body exactly once into a replayable, in-memory body.
 * The buffered body is shared by the initial dispatch and every retry (the
 * RetryHandler below re-dispatches the same opts), so retries never allocate
 * a per-attempt copy and always resend the full payload.
 *
 * @param {{ maxBufferSize?: number }} [opts]
 * @returns {import('../../types/dispatcher.d.ts').default.DispatcherComposeInterceptor}
 */
module.exports = (opts = {}) => {
  const { maxBufferSize = DEFAULT_MAX_BUFFER_SIZE } = opts

  if (!Number.isFinite(maxBufferSize) || maxBufferSize <= 0) {
    throw new TypeError(
      `expected opts.maxBufferSize to be a positive finite number, got ${maxBufferSize}`
    )
  }

  const interceptor = dispatch => {
    return function replayableBodyInterceptor (options, handler) {
      if (options.body == null || options.upgrade) {
        return dispatch(options, handler)
      }

      const abortError = () => options.signal?.reason ??
        new InvalidArgumentError('request aborted')

      return materialize(options.body, maxBufferSize).then(
        body => {
          // The caller may have aborted while the body was being buffered.
          // Don't dispatch a request nobody wants anymore.
          if (options.signal?.aborted) {
            handler.onResponseError?.(null, abortError())
            return false
          }
          const replay = { ...options, body }

          // The buffer has a known length. A content-length header left over
          // from the original (e.g. streamed) body could be stale or missing;
          // the client derives the correct length from the buffer.
          if (Buffer.isBuffer(body)) {
            replay.headers = headersWithoutContentLength(options.headers)
          }

          return dispatch(replay, handler)
        },
        err => {
          handler.onResponseError?.(
            null,
            err instanceof Error ? err : new InvalidArgumentError(String(err))
          )
          return false
        }
      )
    }
  }

  interceptor[kInterceptorKind] = 'replayable-body'
  return interceptor
}
