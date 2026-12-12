// SPDX-License-Identifier: Apache-2.0
'use strict'

const fs = require('node:fs')
const path = require('node:path')
const { createHash } = require('node:crypto')
const { createRequire } = require('node:module')
const { subscribe } = require('node:diagnostics_channel')

const directory = process.env.FRAKTOR_PHASE_LOG
const cli = process.env.MBT_CLI_REAL
if (directory && cli && process.argv[1] && fs.existsSync(process.argv[1]) &&
    fs.realpathSync(process.argv[1]) === cli) observe()

function digest(value) {
  return createHash('sha256').update(value).digest('hex')
}

function metadataEnd(text) {
  const prefix = '{"#meta":'
  if (!text.startsWith(prefix)) throw Error('ITF metadata is not the first property')
  let depth = 0
  let quoted = false
  for (let index = prefix.length; index < text.length; index++) {
    const char = text[index]
    if (quoted) {
      if (char === '\\') index += 1
      else if (char === '"') quoted = false
    } else if (char === '"') quoted = true
    else if (char === '{') depth += 1
    else if (char === '}' && --depth === 0) return index + 1
  }
  throw Error('Incomplete ITF metadata')
}

function outputTraces(args) {
  const order = args.indexOf('--out-itf')
  const template = order >= 0 ? args[order + 1] : args.find(x => x.startsWith('--out-itf='))?.slice(10)
  if (!template) return []
  const dir = path.dirname(template)
  const captures = []
  for (const name of fs.readdirSync(dir).sort()) {
    if (!name.endsWith('.itf.json')) continue
    const filename = path.join(dir, name)
    const bytes = fs.readFileSync(filename)
    const text = bytes.toString('utf8')
    const data = JSON.parse(text)
    captures.push([name, data['#meta'].status, digest(text.slice(metadataEnd(text))), data.states.length, bytes.length])
    if (process.env.MBT_KEEP_ITF === '1') {
      fs.copyFileSync(filename, path.join(directory, String(process.pid) + '-' + name))
    }
  }
  return captures
}

function observe() {
  const args = process.argv.slice(2)
  if (!['run', 'test'].includes(args[0])) return
  const startEpoch = performance.timeOrigin
  const row = { pid: process.pid, argv: args, cwd: process.cwd(), startEpoch, sources: [], evaluator: [], cache: [] }
  const log = path.join(directory, 'node.jsonl')
  fs.appendFileSync(log, JSON.stringify({ event: 'begin', pid: row.pid, startEpoch, argv: args }) + '\n')

  subscribe('fraktor.quint.frontend', state => row.cache.push(state.decision))
  subscribe('child_process', ({ process: child }) => {
    const launch = { wall_ns: Math.round(performance.now() * 1e6), cpu: process.cpuUsage() }
    child.once('close', (code, signal) => {
      if (typeof child.spawnfile !== 'string' || path.basename(child.spawnfile) !== 'quint_evaluator') return
      row.evaluator.push({ pid: child.pid, command: child.spawnfile, args: child.spawnargs.slice(1), code, signal, launch })
    })
  })

  const commands = createRequire(cli)('./cliCommands')
  const parse = commands.parse
  const workspace = process.env.MBT_ARM_SOURCE
  commands.parse = async input => {
    const result = await parse(input)
    const before = process.cpuUsage()
    try {
      const root = path.dirname(input.path)
      row.sources = [...input.sourceCode.keys(), ...((result.isRight() && result.value.sourceCode)
        ? result.value.sourceCode.keys() : [])]
      row.sources = [...new Set(row.sources)].sort().map(file => [
        workspace && file.startsWith(workspace + path.sep)
          ? 'checkout/' + path.relative(workspace, file) : 'entry/' + path.relative(root, file),
        digest(fs.readFileSync(file)),
      ])
    } catch (error) {
      row.sourceError = error.message
    }
    row.sourceObserverCpu = process.cpuUsage(before)
    return result
  }

  process.once('exit', code => {
    row.exit = code
    row.wall_ns = Math.round(performance.now() * 1e6)
    row.cpu = process.cpuUsage()
    const before = process.cpuUsage()
    try {
      const outputs = outputTraces(args)
      row.itf = digest(JSON.stringify(outputs.map(line => line.slice(0, 4))))
      row.files = outputs.length
      row.states = outputs.reduce((sum, line) => sum + line[3], 0)
      row.bytes = outputs.reduce((sum, line) => sum + line[4], 0)
      if (process.env.MBT_KEEP_ITF === '1') row.itfFiles = outputs
    } catch (error) {
      row.traceError = error.message
    }
    row.itfObserverCpu = process.cpuUsage(before)
    fs.appendFileSync(log, JSON.stringify({ event: 'end', ...row }) + '\n')
  })
}
