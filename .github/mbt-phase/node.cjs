// SPDX-License-Identifier: Apache-2.0
'use strict'

const bootNs = process.hrtime.bigint()
const bootEpochMs = Date.now()
const bootCpu = process.cpuUsage()

const childProcess = require('node:child_process')
const fs = require('node:fs')
const path = require('node:path')
const { createHash } = require('node:crypto')
const { getCompileCacheDir } = require('node:module')

function digest(value) {
  return createHash('sha256').update(value).digest('hex')
}

const workspace = process.env.FRAKTOR_PHASE_WORKSPACE
const modelDirectory = path.dirname(path.resolve(process.argv[3] ?? '.'))
const sources = new Map()
const readFile = fs.readFileSync
fs.readFileSync = function (file, ...args) {
  const data = readFile.call(this, file, ...args)
  if (typeof file === 'string' && file.endsWith('.qnt')) {
    const absolute = path.resolve(file)
    const name = absolute.startsWith(workspace + path.sep)
      ? 'checkout/' + path.relative(workspace, absolute)
      : 'entry/' + path.relative(modelDirectory, absolute)
    sources.set(name, digest(data))
  }
  return data
}

let firstEvaluator
let files = 0
let states = 0
const windows = []

const itf = new Map()
globalThis.__fraktorMbtItfEmitted = (filename, n, status, serializedBody) => {
  files += 1
  states += n
  itf.set(path.basename(filename), digest(JSON.stringify(status) + serializedBody))
}

const spawn = childProcess.spawn
childProcess.spawn = function (file, ...args) {
  if (path.basename(file) !== 'quint_evaluator') {
    return spawn.call(this, file, ...args)
  }
  const start = process.hrtime.bigint()
  firstEvaluator ??= {
    epochMs: bootEpochMs + Number(start - bootNs) / 1e6,
    cpu: process.cpuUsage(),
  }
  const window = {}
  windows.push(window)
  const child = spawn.call(this, file, ...args)
  window.pid = child.pid
  child.on('close', (code) => {
    window.wallMs = Number(process.hrtime.bigint() - start) / 1e6
    window.code = code
  })
  return child
}

process.on('exit', (code) => {
  const cpu = process.cpuUsage()
  const record = {
    event: 'end',
    call: process.env.FRAKTOR_PHASE_CALL,
    pid: process.pid,
    bootEpochMs,
    bootCpu,
    firstEvaluator,
    windows,
    files,
    states,
    qntSources: [...sources].sort(),
    itfContent: digest([...itf.values()].sort().join('')),
    itfByFilename: digest(JSON.stringify([...itf].sort())),
    compileCacheDir: getCompileCacheDir() ?? null,
    cpu,
    code,
  }
  fs.appendFileSync(path.join(process.env.FRAKTOR_PHASE_LOG, 'node.jsonl'), JSON.stringify(record) + '\n')
})
