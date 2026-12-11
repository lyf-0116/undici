'use strict'

const { test } = require('node:test')
const assert = require('node:assert')
const { createServer } = require('node:http')
const { once } = require('node:events')
const { Readable } = require('node:stream')
const { Client, interceptors } = require('../..')
const tracingInterceptor = require('../../lib/interceptor/tracing')
const { kTraceId } = require('../../lib/interceptor/tracing')

test('injects one stable request id across every retry attempt', async t => {
  const ids = []
  const server = createServer((req, res) => {
    ids.push(req.headers['x-request-id'])
    if (ids.length < 3) {
      res.writeHead(503, { 'retry-after': '0' })
      res.end()
    } else {
      res.end('ok')
    }
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    interceptors.retry({ minTimeout: 1, maxRetries: 3, methods: ['POST'] }),
    interceptors.replayableBody(),
    interceptors.tracing()
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'POST',
    path: '/',
    body: Readable.from(['trace-payload'])
  })
  await response.body.text()

  assert.strictEqual(ids.length, 3)
  assert.strictEqual(new Set(ids).size, 1)
  assert.match(ids[0], /^[0-9a-f-]{36}$/)
})

test('mints a distinct id for each logical request', async t => {
  const ids = []
  const server = createServer((req, res) => {
    ids.push(req.headers['x-request-id'])
    res.end('ok')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    interceptors.tracing()
  )
  t.after(() => client.destroy())

  const first = await client.request({ method: 'GET', path: '/a' })
  await first.body.text()
  const second = await client.request({ method: 'GET', path: '/b' })
  await second.body.text()

  assert.strictEqual(ids.length, 2)
  assert.notStrictEqual(ids[0], ids[1])
})

test('honours a caller-supplied id and a custom header name', async t => {
  const seen = []
  const server = createServer((req, res) => {
    seen.push({ id: req.headers['x-correlation-id'], trace: req.headers['x-request-id'] })
    res.end('ok')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    tracingInterceptor({ header: 'x-correlation-id' })
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'GET',
    path: '/',
    [kTraceId]: 'fixed-id-123'
  })
  await response.body.text()

  assert.strictEqual(seen[0].id, 'fixed-id-123')
  assert.strictEqual(seen[0].trace, undefined)
})

test('overwrites an existing id header rather than duplicating it', async t => {
  const server = createServer((req, res) => {
    res.setHeader('x-request-id', req.headers['x-request-id'])
    res.end('ok')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    tracingInterceptor({ generateId: () => 'generated-id' })
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'GET',
    path: '/',
    headers: { 'x-request-id': 'stale-id' }
  })
  assert.strictEqual(response.headers['x-request-id'], 'generated-id')
  await response.body.text()
})

test('validates its options', () => {
  assert.throws(() => tracingInterceptor({ header: '' }), /non-empty string/)
  assert.throws(() => tracingInterceptor({ generateId: 42 }), /generateId to be a function/)
})

test('works with headers given as an array of pairs', async t => {
  let received
  const server = createServer((req, res) => {
    received = req.rawHeaders
    res.end('ok')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    tracingInterceptor({ generateId: () => 'array-header-id' })
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'GET',
    path: '/',
    headers: ['accept', 'text/plain']
  })
  await response.body.text()

  const occurrences = []
  for (let i = 0; i < received.length; i += 2) {
    if (received[i].toLowerCase() === 'x-request-id') {
      occurrences.push(received[i + 1])
    }
  }
  assert.deepStrictEqual(occurrences, ['array-header-id'])
})
