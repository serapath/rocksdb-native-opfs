// The part of the index that stays on disk.
//
// Compaction writes the keys of a store in sorted blocks (KEYS records, see
// log.js), a fixed number of entries each. In memory a whole block is one entry
// of the tree (tree.js): its first key, and a "run" that says where the block
// is. So memory grows with the number of blocks, not with the number of keys.
// Keys written since the last compaction are normal entries next to them.
//
//   tree entry   key        value
//   one key      the key    { file, offset, length }              where its value is
//   a run        first key  { file, at, from, to, last, count, bytes, whole }
//
// A run covers the entries [from, to) of the block at `at`. Nothing in a tree
// ever changes in place, so a write inside a run replaces it by two shorter
// runs of the same block and the new entry between them. Those are not `whole`
// any more and count as loose, like single keys, until a compaction writes full
// blocks again. Snapshots keep the tree they had.
//
// Runs never overlap each other or a single key, so the entry a key belongs to
// is always the last one whose key is <= it.

const tree = require('./tree')

function isRun(value) {
  return value.count !== undefined
}

function makeRun(file, at, from, to, last, bytes) {
  return { file, at, from, to, last, count: to - from, bytes }
}

// The run for a whole block. `rows` are its entries, [{ key, offset, length }].
function wholeRun(file, at, rows) {
  const { length } = rows
  const run = makeRun(file, at, 0, length, rows[length - 1].key, bytesOf(rows, 0, length))
  run.whole = true
  return run
}

function bytesOf(rows, from, to) {
  let total = 0
  for (let i = from; i < to; i++) total += rows[i].key.byteLength + rows[i].length
  return total
}

// The position of the first row in [from, to) with a key >= `key`.
function lowerBound(rows, key, from, to) {
  while (from < to) {
    const mid = (from + to) >>> 1
    if (tree.compare(rows[mid].key, key) < 0) from = mid + 1
    else to = mid
  }
  return from
}

// The run a key falls into as { key, run }, or null.
function runAround(root, key) {
  const node = tree.floor(root, key)
  if (node === null || !isRun(node.value) || tree.compare(key, node.value.last) > 0) return null
  return { key: node.key, run: node.value }
}

function locationOf(run, row) {
  return { file: run.file, offset: row.offset, length: row.length }
}

// Every function below that may need a block takes `load`, an async function
// (run) => rows of its whole block.

// Where the value of a key is, or undefined.
async function get(root, key, load) {
  const around = runAround(root, key)
  if (around === null) return tree.get(root, key)
  const { run } = around
  const rows = await load(run)
  const i = lowerBound(rows, key, run.from, run.to)
  if (i === run.to || tree.compare(rows[i].key, key) !== 0) return undefined
  return locationOf(run, rows[i])
}

// Splits the run around `key`, if there is one, so that no run spans it any
// more. With `drop` the entry of the key itself is left out.
async function cut(root, key, load, drop) {
  const around = runAround(root, key)
  if (around === null) return drop ? tree.remove(root, key) : root
  const { run } = around
  const rows = await load(run)
  const i = lowerBound(rows, key, run.from, run.to)
  const found = i < run.to && tree.compare(rows[i].key, key) === 0
  const after = drop && found ? i + 1 : i

  root = tree.remove(root, around.key)
  if (i > run.from) root = setPart(root, run, rows, run.from, i)
  if (after < run.to) root = setPart(root, run, rows, after, run.to)
  return root
}

function setPart(root, run, rows, from, to) {
  const part = makeRun(run.file, run.at, from, to, rows[to - 1].key, bytesOf(rows, from, to))
  return tree.set(root, rows[from].key, part)
}

async function set(root, key, location, load) {
  return tree.set(await cut(root, key, load, true), key, location)
}

function remove(root, key, load) {
  return cut(root, key, load, true)
}

// Removes every key with start <= key < end.
async function removeRange(root, start, end, load) {
  if (tree.compare(start, end) >= 0) return root
  root = await cut(root, start, load, false)
  root = await cut(root, end, load, false)
  return tree.removeRange(root, start, end)
}

// Walks the entries of a fixed root in key order (or reverse), with every run
// opened up. The bounds are the ones of tree.Cursor.
class Cursor {
  constructor(root, reverse, load) {
    this.root = root
    this.reverse = reverse
    this.load = load
    this.cursor = new tree.Cursor(root, reverse)
    this.run = null // the run it is in, with its rows and the next position
    this.rows = null
    this.position = 0
  }

  seekToEdge() {
    this.cursor.seekToEdge()
  }

  // Forward: on the first key >= key (> key when exclusive).
  async seekForward(key, exclusive) {
    const around = runAround(this.root, key)
    this.cursor.seekForward(key, exclusive)
    if (around === null) return
    // The run starts at or before the key, so the entries after it come next.
    this.cursor.seekForward(around.key, true)
    await this._enter(around.run)
    const i = lowerBound(this.rows, key, this.run.from, this.run.to)
    const same = i < this.run.to && tree.compare(this.rows[i].key, key) === 0
    this.position = same && exclusive ? i + 1 : i
  }

  // Reverse: on the last key <= key (< key when exclusive).
  async seekBackward(key, exclusive) {
    const around = runAround(this.root, key)
    this.cursor.seekBackward(key, exclusive)
    if (around === null) return
    this.cursor.seekBackward(around.key, true)
    await this._enter(around.run)
    const i = lowerBound(this.rows, key, this.run.from, this.run.to)
    const same = i < this.run.to && tree.compare(this.rows[i].key, key) === 0
    this.position = same && !exclusive ? i : i - 1
  }

  async _enter(run) {
    this.rows = await this.load(run)
    this.run = run
    this.position = this.reverse ? run.to - 1 : run.from
  }

  // The next entry as { key, value }, null at the end.
  async next() {
    for (;;) {
      if (this.run !== null) {
        const { run, position } = this
        if (position >= run.from && position < run.to) {
          this.position += this.reverse ? -1 : 1
          const row = this.rows[position]
          return { key: row.key, value: locationOf(run, row) }
        }
        this.run = this.rows = null
      }
      const node = this.cursor.next()
      if (node === null) return null
      if (!isRun(node.value)) return { key: node.key, value: node.value }
      await this._enter(node.value)
    }
  }
}

// Keeps the blocks that were read last. A block that is being read is kept
// too, so two reads of it at once read it from disk once.
class BlockCache {
  constructor(limit) {
    this.limit = limit
    this.blocks = new Map() // least recently used first
  }

  get(run, read) {
    const id = `${run.file}:${run.at}`
    let rows = this.blocks.get(id)
    if (rows !== undefined) {
      this.blocks.delete(id)
    } else {
      rows = read(run)
      rows.catch(() => this.blocks.delete(id))
    }
    this.blocks.set(id, rows)
    if (this.blocks.size > this.limit) this.blocks.delete(this.blocks.keys().next().value)
    return rows
  }
}

module.exports = { wholeRun, isRun, get, set, remove, removeRange, Cursor, BlockCache }
