// SPDX-License-Identifier: Apache-2.0
'use strict'

const fs = require('node:fs')
const path = require('node:path')
const v8 = require('node:v8')
const { createHash } = require('node:crypto')
const { createRequire } = require('node:module')
const { channel } = require('node:diagnostics_channel')

const format = 1
const cache = process.env.FRAKTOR_QUINT_FRONTEND_DIR
const cli = process.env.FRAKTOR_QUINT_FRONTEND_CLI
const lock = process.env.FRAKTOR_QUINT_FRONTEND_LOCK
const audit = channel('fraktor.quint.frontend')

if (cache && cli && lock && process.argv[1] && process.platform === 'linux' &&
    process.env.GITHUB_ACTIONS === 'true' && process.env.RUNNER_ENVIRONMENT === 'github-hosted') {
  try {
    if (fs.realpathSync(process.argv[1]) === cli) install(createRequire(cli))
  } catch {
    publish('unavailable')
  }
}

function sha256(bytes) {
  return createHash('sha256').update(bytes).digest('hex')
}

function publish(decision, detail = {}) {
  if (audit.hasSubscribers) audit.publish({ decision, ...detail })
}

function readSource(file, parsedText) {
  const resolved = fs.realpathSync(file)
  const bytes = fs.readFileSync(resolved)
  if (parsedText !== undefined && !Buffer.from(parsedText, 'utf8').equals(bytes)) {
    throw Error('Source differs from the parser input')
  }
  return [file, resolved, sha256(bytes)]
}

function checksum(sources, body) {
  return createHash('sha256').update(JSON.stringify(sources)).update('\0').update(body).digest('hex')
}

function readSnapshot(file, version, entry) {
  let bytes
  try {
    bytes = fs.readFileSync(file)
  } catch (error) {
    return { decision: error.code === 'ENOENT' ? 'miss' : 'unreadable' }
  }
  const boundary = bytes.indexOf(10)
  if (boundary < 0) return { decision: 'corrupt' }
  try {
    const header = JSON.parse(bytes.toString('utf8', 0, boundary))
    if (header.format !== format || header.version !== version) return { decision: 'version' }
    const body = bytes.subarray(boundary + 1)
    const sources = header.sources
    if (!Array.isArray(sources) || JSON.stringify(sources.find(([name]) => name === entry[0])) !== JSON.stringify(entry) ||
        header.sha256 !== checksum(sources, body)) {
      return { decision: 'corrupt' }
    }
    try {
      const current = sources.map(([name]) => name === entry[0] ? entry : readSource(name))
      if (JSON.stringify(sources) !== JSON.stringify(current)) return { decision: 'input-changed' }
    } catch {
      return { decision: 'input-changed' }
    }
    return { decision: 'hit', stage: v8.deserialize(body) }
  } catch {
    return { decision: 'corrupt' }
  }
}

function writeSnapshot(file, version, typed) {
  const { args, idGen, resolver, unusedDefinitions, defaultModuleName, ...data } = typed
  const { collector, unusedDefinitions: unusedResolverMethod, ...resolverState } = resolver
  const sources = [...data.sourceCode].map(([name, text]) => readSource(name, text))
  const body = v8.serialize({ ...data, resolverState, collectorState: collector,
    lastId: idGen._lastId, main: defaultModuleName.isJust() ? defaultModuleName.unwrap() : null })
  const header = Buffer.from(JSON.stringify({ format, version, sources, sha256: checksum(sources, body) }) + '\n')
  const temporary = file + '.' + process.pid
  try {
    fs.writeFileSync(temporary, Buffer.concat([header, body]), { flag: 'wx', mode: 0o600 })
    fs.renameSync(temporary, file)
  } finally {
    fs.rmSync(temporary, { force: true })
  }
}

function install(useQuint) {
  const packageVersion = useQuint('../../package.json').version
  if (packageVersion !== '0.35.0') return
  const commands = useQuint('./cliCommands')
  const { parse, typecheck } = commands
  const { NameResolver } = useQuint('./names/resolver')
  const { newIdGenerator } = useQuint('./idGenerator')
  const { just, none } = useQuint('@sweet-monads/maybe')
  const { right } = useQuint('@sweet-monads/either')
  const version = sha256(JSON.stringify([packageVersion, lock, process.versions.node,
    process.versions.v8, sha256(fs.readFileSync(__filename))]))
  const cachePaths = new WeakMap()
  const restored = new WeakSet()

  commands.parse = async loaded => {
    if (loaded.args.sourceMap || !['test', 'run'].includes(loaded.args._[0])) return parse(loaded)
    let file
    try {
      const entry = readSource(loaded.path, loaded.sourceCode.get(loaded.path))
      file = path.join(cache, sha256(JSON.stringify([version, entry])) + '.stage')
      const found = readSnapshot(file, version, entry)
      if (found.stage) {
        const { resolverState, collectorState, lastId, main, ...data } = found.stage
        const resolver = new NameResolver()
        Object.assign(resolver.collector, collectorState)
        Object.assign(resolver, resolverState)
        const typed = { ...data, args: loaded.args, resolver, idGen: newIdGenerator(lastId),
          defaultModuleName: main === null ? none() : just(main), unusedDefinitions: resolver.unusedDefinitions }
        restored.add(typed)
        publish('hit')
        return right(typed)
      }
      publish(found.decision)
    } catch {
      publish('unavailable')
    }
    const result = await parse(loaded)
    if (file && result.isRight()) cachePaths.set(result.value, file)
    return result
  }

  commands.typecheck = async parsed => {
    if (restored.has(parsed)) return right(parsed)
    const result = await typecheck(parsed)
    const file = cachePaths.get(parsed)
    if (file && result.isRight()) {
      try {
        writeSnapshot(file, version, result.value)
        publish('stored')
      } catch {
        publish('store-failed')
      }
    }
    return result
  }
}
