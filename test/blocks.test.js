// The part of the index that stays on disk (lib/blocks.js). The fuzzer runs with
// blocks of 3 keys too, so every operation is also compared with real RocksDB
// there. This checks what the fuzzer can't see from outside.

const test = require('brittle')
const log = require('../lib/log')
const tree = require('../lib/tree')
const { Engine, config } = require('../lib/engine')
const { storePath, writeAll, readAll, logFiles, dirOf } = require('./helpers')

const NONE = new Uint8Array(0)
const key = (i) => new TextEncoder().encode('key-' + String(i).padStart(6, '0'))
const put = (i, value = 'v' + i) => (
  { type: log.OP_PUT, cf: 0, key: key(i), value: new TextEncoder().encode(value) }
)
const text = (buffer) => buffer === null ? null : new TextDecoder().decode(buffer)
const puts = (count) => Array.from({ length: count }, (_, i) => put(i))

function entriesInMemory(engine) {
  const count = (node) => node === null ? 0 : 1 + count(node.left) + count(node.right)
  return count(engine.roots.get(0) || tree.EMPTY)
}

async function scan(engine, bounds = {}) {
  const none = { gt: NONE, gte: NONE, lt: NONE, lte: NONE }
  const all = { ...none, reverse: false, keysOnly: true, ...bounds }
  const iterator = engine.iterator(0, all)
  const { keys } = await iterator.read(100000)
  iterator.close()
  return keys.map((k) => Number(text(k).slice(4)))
}

test('after a compaction memory has one entry per block, also after opening again', async (t) => {
  const p = storePath()
  let engine = await Engine.open(p, {}, [])
  await engine.write(puts(1000))
  t.is(entriesInMemory(engine), 1000, 'control, before it every key is an entry')
  await engine.compact()
  const blocks = Math.ceil(1000 / config.keysPerBlock)
  t.is(entriesInMemory(engine), blocks)
  t.is(engine.numKeys(0), 1000, 'the count is still exact')
  const size = engine.liveBytes()
  await engine.close()

  engine = await Engine.open(p, {}, [])
  t.is(entriesInMemory(engine), blocks)
  t.is(engine.numKeys(0), 1000)
  t.is(engine.liveBytes(), size)
  t.is(text(await engine.get(0, key(777))), 'v777')
  t.is(await engine.get(0, key(1000)), null)
  t.alike(await scan(engine), Array.from({ length: 1000 }, (_, i) => i))
  await engine.close()
})

test('a write inside a block only splits that one, a snapshot keeps the old block', async (t) => {
  const engine = await Engine.open(storePath(), {}, [])
  await engine.write(puts(1000))
  await engine.compact()
  const before = entriesInMemory(engine)
  const view = engine.createView()
  await engine.write([put(500, 'new'), { type: log.OP_DELETE, cf: 0, key: key(501) }])
  t.ok(entriesInMemory(engine) <= before + 2, 'one block became 2 parts and the new key')
  t.is(text(await engine.get(0, key(500))), 'new')
  t.is(await engine.get(0, key(501)), null)
  t.is(text(await engine.get(0, key(502))), 'v502')
  t.is(engine.numKeys(0), 999)
  t.is(text(await engine.get(0, key(500), view)), 'v500')
  t.is(text(await engine.get(0, key(501), view)), 'v501')
  engine.releaseView(view)
  await engine.close()
})

test('iterators start and end inside blocks, in both directions', async (t) => {
  const engine = await Engine.open(storePath(), {}, [])
  await engine.write(puts(600))
  await engine.compact()
  await engine.write([{ type: log.OP_DELETE_RANGE, cf: 0, start: key(200), end: key(400) }])
  const range = (from, to) => Array.from({ length: to - from }, (_, i) => from + i)
  const around = [...range(190, 200), ...range(400, 410)]
  t.alike(await scan(engine, { gte: key(190), lt: key(410) }), around)
  t.alike(await scan(engine, { gt: key(190), lte: key(195) }), range(191, 196))
  t.alike(
    await scan(engine, { gte: key(195), lt: key(403), reverse: true }),
    [402, 401, 400, 199, 198, 197, 196, 195]
  )
  await engine.close()
})

test('many single keys in memory start a compaction', async (t) => {
  const before = config.autoCompactMaxLooseKeys
  config.autoCompactMaxLooseKeys = 500
  t.teardown(() => { config.autoCompactMaxLooseKeys = before })
  const engine = await Engine.open(storePath(), {}, [])
  await engine.write(puts(400))
  await new Promise((resolve) => setTimeout(resolve, 20))
  t.is(engine.counters.compactions, 0, 'control, below the limit nothing happens')
  await engine.write(puts(600))
  for (let i = 0; i < 100 && engine.counters.compactions === 0; i++) {
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  t.is(engine.counters.compactions, 1)
  t.is(engine.numKeys(0), 600)
  await engine.close()
})

test('deletes that split many blocks start a compaction', async (t) => {
  const before = config.autoCompactMaxLooseKeys
  config.autoCompactMaxLooseKeys = 300
  t.teardown(() => { config.autoCompactMaxLooseKeys = before })
  const engine = await Engine.open(storePath(), {}, [])
  await engine.write(puts(1000))
  await engine.compact()
  const { compactions } = engine.counters
  const odd = Array.from({ length: 500 }, (_, i) => 2 * i + 1)
  await engine.write(odd.map((i) => ({ type: log.OP_DELETE, cf: 0, key: key(i) })))
  t.ok(entriesInMemory(engine) >= 499, 'control, every key that is left is an entry of its own')
  for (let i = 0; i < 100 && engine.counters.compactions === compactions; i++) {
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  t.is(entriesInMemory(engine), Math.ceil(500 / config.keysPerBlock))
  t.is(text(await engine.get(0, key(500))), 'v500')
  t.is(await engine.get(0, key(501)), null)
  await engine.close()
})

test('a base written before there were blocks still opens', async (t) => {
  const p = storePath()
  await (await Engine.open(p, {}, [])).close()
  const { record } = log.encodeBatch(puts(300))
  const parts = [log.encodeHeader(log.FILE_BASE), record, log.encodeBaseEnd(300)]
  await writeAll(p, '000009.log', Buffer.concat(parts), { create: true })
  const engine = await Engine.open(p, {}, [])
  t.is(entriesInMemory(engine), 300)
  t.is(text(await engine.get(0, key(123))), 'v123')
  await engine.compact()
  const full = Math.ceil(300 / config.keysPerBlock)
  t.is(entriesInMemory(engine), full, 'the next compaction makes blocks')
  await engine.close()
})

test('a damaged block of keys throws, it never gives a wrong answer', async (t) => {
  const p = storePath()
  const engine = await Engine.open(p, {}, [])
  await engine.write(puts(300))
  await engine.compact()
  const run = engine.roots.get(0).value
  const [name] = (await logFiles(p)).slice(-1)
  const bytes = await readAll(p, name)
  bytes[run.at + log.FRAME_SIZE + 6] ^= 1
  const file = engine.files.get(run.file)
  file.blob = new Blob([bytes])
  const inside = engine.roots.get(0).key
  await t.exception(engine.get(0, inside), /Bad block of keys/)
  file.blob = null
  t.ok(await engine.get(0, inside), 'control, the real file still answers')
  await engine.close()
  await dirOf(p)
})
