'use strict'

const Client = require('../dispatcher/client')
const Agent = require('../dispatcher/agent')
const MemoryCacheStore = require('../cache/memory-cache-store')
const replayableBody = require('./replayable-body')
const tracing = require('./tracing')
const retry = require('./retry')
const deduplicate = require('./deduplicate')
const cache = require('./cache')

const DEFAULT_RETRY_METHODS = ['GET', 'HEAD', 'OPTIONS', 'PUT', 'DELETE', 'TRACE', 'QUERY', 'POST', 'PATCH']

// Socket-level failures observed when a queued request lands on a connection
// the peer has already reaped. With a replayable body every method is safe to
// retry, so these are always eligible regardless of the upstream policy.
const STALE_CONNECTION_ERROR_CODES = ['ECONNRESET', 'EPIPE', 'UND_ERR_SOCKET']

/**
 * Builds a dispatcher for calling a downstream service. Requests flow through
 * the interceptors outer-to-inner in this order:
 *   1. deduplicate    - concurrent identical in-flight requests share one call
 *   2. tracing        - one stable correlation id per logical request
 *   3. replayableBody - buffers the body once so every retry resends it intact
 *   4. retry          - retries failures including stale pooled connections
 *   5. cache          - HTTP cache for completed responses (transport-closest)
 *
 * @param {string | URL} origin
 * @param {object} [opts]
 * @returns {import('../dispatcher/dispatcher')}
 */
function createDownstreamClient (origin, opts = {}) {
  const {
    dispatcher,
    agent = false,
    clientOptions,
    tracing: tracingOptions,
    replayableBody: replayableBodyOptions,
    retry: retryOptions = {},
    deduplicate: deduplicateOptions,
    cache: cacheOptions = {}
  } = opts

  const base = dispatcher ?? (agent
    ? new Agent(clientOptions)
    : new Client(origin, clientOptions))

  const retryConfig = {
    minTimeout: 10,
    maxRetries: 3,
    ...retryOptions,
    methods: retryOptions.methods ?? DEFAULT_RETRY_METHODS,
    errorCodes: Array.from(new Set([
      ...(retryOptions.errorCodes ?? []),
      ...STALE_CONNECTION_ERROR_CODES
    ]))
  }

  const cacheConfig = {
    store: cacheOptions.store ?? new MemoryCacheStore(),
    ...cacheOptions
  }

  const stack = [
    // Innermost: HTTP cache for completed responses.
    cache(cacheConfig),
    // Retries run below coalescing so a waiting request observes one logical
    // attempt, and below the body buffer so every attempt can resend it.
    retry(retryConfig),
    // Buffer once so retries are possible for every body type; the single
    // buffer is shared across attempts, so concurrency adds no extra buffer.
    replayableBody(replayableBodyOptions),
    // Outermost: tag the logical request once, before any retry happens.
    tracing(tracingOptions),
    // Coalesce identical concurrent in-flight requests into one downstream
    // call before anything else can fan them out; only the primary request's
    // buffered body ever reaches the network.
    deduplicate(deduplicateOptions)
  ]

  // A full Dispatcher composes directly; a bare dispatch function (or an
  // object exposing one) is wrapped manually so callers can instrument the
  // transport-facing layer.
  if (typeof base.compose === 'function') {
    // compose() wraps left-to-right: the last argument is the outermost
    // interceptor (first to see each request), the first is transport-closest.
    return base.compose(stack)
  }

  const rootDispatch = typeof base === 'function' ? base : base.dispatch.bind(base)
  const composed = stack.reduce(
    (dispatch, interceptor) => interceptor(dispatch, null),
    rootDispatch
  )
  return {
    dispatch: composed,
    close: () => base.close?.(),
    destroy: (...args) => base.destroy?.(...args)
  }
}

module.exports = { createDownstreamClient }
