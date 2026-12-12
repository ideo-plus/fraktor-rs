// SPDX-License-Identifier: Apache-2.0
'use strict'

const bootNs = process.hrtime.bigint()
const bootEpochMs = Date.now()
const bootCpu = process.cpuUsage()

const childProcess = require('node:child_process')
const fs = require('node:fs')
const path = require('node:path')

let firstEvaluator
let files = 0
let states = 0
const windows = []

globalThis.__fraktorMbtItfEmitted = n => {
  files += 1
  states += n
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
    cpu,
    code,
  }
  fs.appendFileSync(path.join(process.env.FRAKTOR_PHASE_LOG, 'node.jsonl'), JSON.stringify(record) + '\n')
})
