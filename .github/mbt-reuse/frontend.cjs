// SPDX-License-Identifier: Apache-2.0
'use strict'

const origin = process.hrtime.bigint()
const epochMs = Date.now()
const fs = require('node:fs')
const path = require('node:path')
const v8 = require('node:v8')
const { createHash } = require('node:crypto')
const Module = require('node:module')
const children = require('node:child_process')

const cache = process.env.FRAKTOR_FRONTEND_CACHE
const log = process.env.FRAKTOR_PHASE_LOG
const call = process.env.FRAKTOR_PHASE_CALL
const namespace = [process.env.FRAKTOR_FRONTEND_BUILD, process.versions.node, process.versions.v8]
const events = []
const sources = new Map()
const loadedFromDisk = new WeakSet()
let lookup
let decision = cache ? 'bypass' : 'regular'
let snapshotBytes = 0
let active = false
let stopped = false
let depth = 0

function mark(kind, edge) {
  const timeNs = Number(process.hrtime.bigint() - origin)
  const { user, system } = process.cpuUsage()
  events.push({ kind, edge, timeNs, cpuUs: user + system })
}

function timed(kind, action) {
  mark(kind, 'begin')
  try {
    return action()
  } finally {
    mark(kind, 'end')
  }
}

async function timedStage(kind, action, input) {
  mark(kind, 'begin')
  try {
    return await action(input)
  } finally {
    mark(kind, 'end')
  }
}

function digest(bytes) {
  return createHash('sha256').update(bytes).digest('hex')
}

const readFile = fs.readFileSync
fs.readFileSync = function (file, ...options) {
  if (!active || stopped || typeof file !== 'string' || !file.endsWith('.qnt')) {
    return Reflect.apply(readFile, this, arguments)
  }
  return timed('qnt-read', () => {
    if (!cache || (options.length !== 0 && options[0] !== 'utf8')) {
      return Reflect.apply(readFile, this, [file, ...options])
    }
    const resolved = fs.realpathSync.native(file)
    const bytes = readFile(resolved)
    sources.set(path.resolve(file), [resolved, digest(bytes)])
    return options[0] === 'utf8' ? bytes.toString('utf8') : bytes
  })
}

function sameSource(left, right) {
  return left?.[0] === right?.[0] && left?.[1] === right?.[1]
}

function restore(bytes, args, useQuint) {
  const { resolverState, collectorState, lastId, main, ...stage } = v8.deserialize(bytes)
  const { NameResolver } = useQuint('./names/resolver')
  const { newIdGenerator } = useQuint('./idGenerator')
  const { just, none } = useQuint('@sweet-monads/maybe')
  const resolver = new NameResolver()
  Object.assign(resolver.collector, collectorState)
  Object.assign(resolver, resolverState)
  return {
    ...stage, args, resolver, idGen: newIdGenerator(lastId),
    defaultModuleName: main === null ? none() : just(main),
    unusedDefinitions: resolver.unusedDefinitions,
  }
}

function tryLoad(input, useQuint) {
  const entry = sources.get(input.path)
  if (!entry) throw Error('The entry bytes passed to Quint were not captured')
  lookup = path.join(cache, digest(JSON.stringify([namespace, input.path, entry])) + '.stage')
  let stored
  try {
    stored = timed('cache-load', () => readFile(lookup))
  } catch (error) {
    if (error.code !== 'ENOENT') throw error
    decision = 'miss'
    return
  }
  const endOfHeader = stored.indexOf(10)
  const manifest = JSON.parse(stored.toString('utf8', 0, endOfHeader))
  const matches = timed('verify-inputs', () => {
    for (const [name, expected] of manifest) {
      if (name !== input.path) {
        try {
          // Go through the source-observation hook used by both sides.
          fs.readFileSync(name)
        } catch (error) {
          if (error.code !== 'ENOENT' && error.code !== 'ENOTDIR') throw error
          return false
        }
      }
      if (!sameSource(sources.get(name), expected)) return false
    }
    return true
  })
  if (!matches) {
    decision = 'dependency-changed'
    return
  }
  decision = 'hit'
  snapshotBytes = stored.length
  return timed('cache-decode', () => restore(stored.subarray(endOfHeader + 1), input.args, useQuint))
}

function persist(stage) {
  if (!lookup) return
  timed('cache-store', () => {
    const { args, idGen, resolver, unusedDefinitions, defaultModuleName, ...data } = stage
    const { collector, unusedDefinitions: unusedResolverMethod, ...resolverState } = resolver
    const manifest = [...stage.sourceCode.keys()].map(file => {
      const source = sources.get(file)
      if (!source) throw Error('Dependency bytes not captured: ' + file)
      return [file, source]
    })
    const payload = v8.serialize({
      ...data, resolverState, collectorState: collector, lastId: idGen._lastId,
      main: defaultModuleName.isJust() ? defaultModuleName.unwrap() : null,
    })
    const snapshot = Buffer.concat([Buffer.from(JSON.stringify(manifest) + '\n'), payload])
    const temporary = lookup + '.' + process.pid
    fs.writeFileSync(temporary, snapshot, { flag: 'wx' })
    fs.renameSync(temporary, lookup)
    snapshotBytes = snapshot.length
  })
}

function hookStages(commands, useQuint) {
  const { load, parse, typecheck } = commands
  commands.load = args => timedStage('load', load, args)
  commands.parse = async input => {
    if (cache && !input.args.sourceMap && ['test', 'run'].includes(input.args._[0])) {
      const restored = timed('cache-lookup', () => tryLoad(input, useQuint))
      if (restored) {
        loadedFromDisk.add(restored)
        return useQuint('@sweet-monads/either').right(restored)
      }
    }
    return timedStage('parse', parse, input)
  }
  commands.typecheck = async input => {
    if (loadedFromDisk.has(input)) return useQuint('@sweet-monads/either').right(input)
    const result = await timedStage('typecheck', typecheck, input)
    if (result.isRight()) persist(result.value)
    return result
  }
}

const loadModule = Module._load
Module._load = function (request, parent, isMain) {
  if (isMain) {
    active = true
    return Reflect.apply(loadModule, this, arguments)
  }
  if (!active || stopped) return Reflect.apply(loadModule, this, arguments)
  const outer = depth++ === 0
  if (outer) mark('module', 'begin')
  try {
    const exports = Reflect.apply(loadModule, this, arguments)
    if (request === './cliCommands' && parent?.filename?.endsWith('/quint/dist/src/cli.js')) {
      hookStages(exports, Module.createRequire(parent.filename))
    }
    return exports
  } finally {
    depth--
    if (outer) mark('module', 'end')
  }
}

const spawn = children.spawn
children.spawn = function (file, ...args) {
  if (!stopped && path.basename(file) === 'quint_evaluator') {
    mark('firstEvaluator', 'point')
    stopped = true
  }
  return Reflect.apply(spawn, this, arguments)
}

process.on('exit', () => {
  const row = { call, epochMs, decision, snapshotBytes, inputs: [...sources], events }
  if (log) fs.appendFileSync(path.join(log, 'frontend.jsonl'), JSON.stringify(row) + '\n')
})
