'use strict'

const { test } = require('node:test')
const assert = require('node:assert')
const { createServer } = require('node:http')
const { once } = require('node:events')
const { Readable } = require('node:stream')
const { Client, FormData, interceptors } = require('../..')

const retry = opts => interceptors.retry({ minTimeout: 1, maxRetries: 3, ...opts })

async function startFailingServer (t, failures = 2) {
  const received = []
  const server = createServer((req, res) => {
    let chunks = ''
    req.on('data', chunk => { chunks += chunk })
    req.on('end', () => {
      received.push({
        contentLength: req.headers['content-length'] ?? null,
        transferEncoding: req.headers['transfer-encoding'] ?? null,
        body: chunks
      })
      if (received.length <= failures) {
        res.writeHead(503, { 'retry-after': '0' })
        res.end()
      } else {
        res.writeHead(200).end('ok')
      }
    })
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')
  return { origin: `http://localhost:${server.address().port}`, received }
}

for (const [label, makeBody] of [
  ['stream', () => Readable.from(['payload-'.repeat(100)])],
  ['async iterable', () => (async function * () { yield 'payload-'.repeat(60); yield 'payload-'.repeat(40) })()],
  ['blob', () => new Blob(['payload-'.repeat(100)])],
  ['FormData', () => {
    const form = new FormData()
    form.append('field', 'value-'.repeat(50))
    return form
  }
  ]
]) {
  test(`replays a buffered ${label} body intact on every retry`, async t => {
    const { origin, received } = await startFailingServer(t)
    const client = new Client(origin).compose(
      retry({ methods: ['POST'] }),
      interceptors.replayableBody()
    )
    t.after(() => client.destroy())

    const response = await client.request({ method: 'POST', path: '/', body: makeBody() })
    assert.strictEqual(response.statusCode, 200)
    await response.body.text()

    assert.strictEqual(received.length, 3)
    const expectedLength = received[0].body.length
    assert.ok(expectedLength > 0)
    for (const attempt of received) {
      assert.strictEqual(attempt.body.length, expectedLength)
      assert.strictEqual(attempt.body, received[0].body)
    }
  })
}

test('derives a correct content-length for a buffered stream body', async t => {
  const { origin, received } = await startFailingServer(t, 1)
  const client = new Client(origin).compose(
    retry({ methods: ['POST'] }),
    interceptors.replayableBody()
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'POST',
    path: '/',
    headers: { 'content-length': '700' },
    body: Readable.from(['x'.repeat(700)])
  })
  await response.body.text()

  assert.strictEqual(received.length, 2)
  for (const attempt of received) {
    assert.strictEqual(attempt.contentLength, '700')
    assert.strictEqual(attempt.body.length, 700)
  }
})

test('buffers a body once and reuses the same buffer across retries', async t => {
  const { origin } = await startFailingServer(t, 2)
  const seen = []
  const probe = dispatch => (opts, handler) => {
    seen.push(opts.body)
    return dispatch(opts, handler)
  }
  const client = new Client(origin).compose(
    retry({ methods: ['POST'] }),
    probe,
    interceptors.replayableBody()
  )
  t.after(() => client.destroy())

  const response = await client.request({
    method: 'POST',
    path: '/',
    body: Readable.from(['shared-'.repeat(250)])
  })
  await response.body.text()

  assert.strictEqual(seen.length, 1)
  assert.ok(Buffer.isBuffer(seen[0]))
  assert.strictEqual(seen[0].length, 'shared-'.length * 250)
})

test('passes already replayable bodies through without copying', async t => {
  const { origin } = await startFailingServer(t, 1)
  const seen = []
  const probe = dispatch => (opts, handler) => {
    seen.push(opts.body)
    return dispatch(opts, handler)
  }
  const buffer = Buffer.from('already-buffered')
  const client = new Client(origin).compose(
    retry({ methods: ['POST'] }),
    probe,
    interceptors.replayableBody()
  )
  t.after(() => client.destroy())

  const response = await client.request({ method: 'POST', path: '/', body: buffer })
  await response.body.text()

  assert.strictEqual(seen.length, 1)
  assert.strictEqual(seen[0], buffer)
})

test('rejects a body larger than the buffer limit', async t => {
  const server = createServer((req, res) => res.end('ok'))
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    interceptors.replayableBody({ maxBufferSize: 16 })
  )
  t.after(() => client.destroy())

  await assert.rejects(
    client.request({ method: 'POST', path: '/', body: Readable.from(['x'.repeat(32)]) }),
    /replayable body buffer limit/
  )
})

test('rejects a non-positive buffer limit', () => {
  assert.throws(() => interceptors.replayableBody({ maxBufferSize: 0 }), /positive finite number/)
})

test('does not dispatch when the request was aborted while buffering', async t => {
  let reachedServer = false
  const server = createServer((req, res) => {
    reachedServer = true
    res.end('ok')
  })
  t.after(() => server.close())
  server.listen(0)
  await once(server, 'listening')

  const controller = new AbortController()
  const slowStream = new Readable({
    read () {
      setImmediate(() => {
        controller.abort()
        this.push('x')
        this.push(null)
      })
    }
  })

  const client = new Client(`http://localhost:${server.address().port}`).compose(
    interceptors.replayableBody()
  )
  t.after(() => client.destroy())

  await assert.rejects(
    client.request({ method: 'POST', path: '/', body: slowStream, signal: controller.signal }),
    /abort/i
  )
  await new Promise(resolve => setTimeout(resolve, 20))
  assert.strictEqual(reachedServer, false)
})
