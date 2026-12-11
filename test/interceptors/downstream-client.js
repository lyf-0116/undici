'use strict'

const { test } = require('node:test')
const assert = require('node:assert')
const net = require('node:net')
const { createServer } = require('node:http')
const { once } = require('node:events')
const { setTimeout: sleep } = require('node:timers/promises')
const { Readable } = require('node:stream')
const { createDownstreamClient, Client, request } = require('../..')

test('coalesces concurrent identical requests into one downstream call', async t => {
  let hits = 0
  const server = createServer(async (req, res) => {
    hits++
    await sleep(60)
    res.writeHead(200, { 'cache-control': 'max-age=60' })
    res.end('shared-response')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = createDownstreamClient(`http://localhost:${server.address().port}`)
  t.after(() => client.destroy())

  const responses = await Promise.all(
    Array.from({ length: 8 }, () => client.request({ method: 'GET', path: '/resource' }))
  )
  const bodies = await Promise.all(responses.map(response => response.body.text()))

  assert.strictEqual(hits, 1)
  assert.deepStrictEqual(bodies, Array.from({ length: 8 }, () => 'shared-response'))

  // A second wave is served from the cache without another downstream call.
  const cached = await Promise.all(
    Array.from({ length: 8 }, () => client.request({ method: 'GET', path: '/resource' }))
  )
  await Promise.all(cached.map(response => response.body.text()))
  assert.strictEqual(hits, 1)
})

test('keeps one correlation id across retries and resends the full buffered body', async t => {
  const attempts = []
  const server = createServer((req, res) => {
    let chunks = ''
    req.on('data', chunk => { chunks += chunk })
    req.on('end', () => {
      attempts.push({ id: req.headers['x-request-id'], body: chunks })
      if (attempts.length < 3) {
        res.writeHead(503, { 'retry-after': '0' })
        res.end()
      } else {
        res.end('ok')
      }
    })
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = createDownstreamClient(`http://localhost:${server.address().port}`, {
    retry: { maxRetries: 3, minTimeout: 1 }
  })
  t.after(() => client.destroy())

  const payload = 'replayed-'.repeat(100)
  const response = await client.request({
    method: 'POST',
    path: '/',
    body: Readable.from([payload])
  })
  await response.body.text()

  assert.strictEqual(attempts.length, 3)
  assert.strictEqual(new Set(attempts.map(attempt => attempt.id)).size, 1)
  for (const attempt of attempts) {
    assert.strictEqual(attempt.body, payload)
  }
})

test('retries a queued request whose pooled connection was closed by the peer', async t => {
  const server = net.createServer(socket => {
    let answered = false
    socket.on('data', () => {
      if (!answered) {
        answered = true
        socket.write('HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: keep-alive\r\n\r\nok')
      } else {
        socket.resetAndDestroy()
      }
    })
    socket.on('error', () => {})
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = createDownstreamClient(`http://localhost:${server.address().port}`, {
    clientOptions: {
      connections: 1,
      keepAliveTimeout: 600_000,
      keepAliveMaxTimeout: 600_000
    },
    retry: { maxRetries: 3, minTimeout: 1 }
  })
  t.after(() => client.destroy())

  const primed = await client.request({ method: 'GET', path: '/prime' })
  await primed.body.text()

  const results = await Promise.allSettled(
    Array.from({ length: 5 }, (_, index) => client.request({
      method: 'POST',
      path: `/queued-${index}`,
      body: Readable.from([`payload-${index}`.repeat(20)])
    }).then(response => response.body.text()))
  )

  const failures = results.filter(result => result.status === 'rejected')
  assert.strictEqual(failures.length, 0)
  assert.strictEqual(results.filter(result => result.status === 'fulfilled').length, 5)
})

test('does not add a per-attempt body buffer when retrying', async t => {
  let hits = 0
  const server = createServer((req, res) => {
    req.resume()
    req.on('end', () => {
      hits++
      if (hits < 3) {
        res.writeHead(503, { 'retry-after': '0' })
        res.end()
      } else {
        res.end('ok')
      }
    })
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const seen = []
  const base = new Client(`http://localhost:${server.address().port}`)
  const probingDispatcher = {
    dispatch (opts, handler) {
      if (Buffer.isBuffer(opts.body)) {
        seen.push(opts.body)
      }
      return base.dispatch(opts, handler)
    },
    close () { return base.close() },
    destroy (...args) { return base.destroy(...args) }
  }
  const client = createDownstreamClient(`http://localhost:${server.address().port}`, {
    dispatcher: probingDispatcher,
    retry: { maxRetries: 3, minTimeout: 1 }
  })
  t.after(() => client.destroy())

  const response = await request(`http://localhost:${server.address().port}/`, {
    dispatcher: client,
    method: 'POST',
    body: Readable.from(['buffered-once-'.repeat(100)])
  })
  await response.body.text()

  assert.strictEqual(hits, 3)
  assert.strictEqual(seen.length, 3)
  assert.ok(seen.every(body => body === seen[0]))
  assert.strictEqual(seen[0].length, 'buffered-once-'.length * 100)
})
