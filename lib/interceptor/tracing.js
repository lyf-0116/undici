'use strict'

const { randomUUID } = require('node:crypto')
const { kTraceId, kInterceptorKind } = require('../core/symbols')

function hasHeader (headers, name) {
  if (Array.isArray(headers)) {
    for (let i = 0; i < headers.length; i += 2) {
      if (String(headers[i]).toLowerCase() === name.toLowerCase()) {
        return true
      }
    }
    return false
  }
  return headers != null && Object.keys(headers).some(
    key => key.toLowerCase() === name.toLowerCase()
  )
}

function setHeader (headers, name, value) {
  if (Array.isArray(headers)) {
    for (let i = 0; i < headers.length; i += 2) {
      if (String(headers[i]).toLowerCase() === name.toLowerCase()) {
        headers[i + 1] = value
        return headers
      }
    }
    headers.push(name, value)
    return headers
  }

  const copy = { ...(headers ?? {}) }
  for (const key of Object.keys(copy)) {
    if (key.toLowerCase() === name.toLowerCase()) {
      delete copy[key]
    }
  }
  copy[name] = value
  return copy
}

/**
 * Injects a request correlation id once per logical request. The id is stored
 * on the dispatch opts and reused by every transparent retry, so the
 * downstream sees one stable id even when several attempts hit it. Callers may
 * supply their own id per request through opts[kTraceId].
 *
 * @param {{ header?: string, generateId?: () => string }} [opts]
 * @returns {import('../../types/dispatcher.d.ts').default.DispatcherComposeInterceptor}
 */
module.exports = (opts = {}) => {
  const { header = 'x-request-id', generateId = randomUUID } = opts

  if (typeof header !== 'string' || header.length === 0) {
    throw new TypeError(`expected opts.header to be a non-empty string, got ${header}`)
  }
  if (typeof generateId !== 'function') {
    throw new TypeError('expected opts.generateId to be a function')
  }

  const interceptor = dispatch => {
    return function tracingInterceptor (options, handler) {
      // Retries re-dispatch the same options object: never mint a second id.
      const requestId = options[kTraceId] ?? generateId()
      // A re-entrant dispatch already carries the injected header; keep it
      // instead of appending a duplicate.
      const headers = options[kTraceId] && hasHeader(options.headers, header)
        ? options.headers
        : setHeader(options.headers, header, requestId)
      const replay = {
        ...options,
        headers,
        [kTraceId]: requestId
      }
      return dispatch(replay, handler)
    }
  }

  interceptor[kInterceptorKind] = 'tracing'
  return interceptor
}

module.exports.kTraceId = kTraceId
