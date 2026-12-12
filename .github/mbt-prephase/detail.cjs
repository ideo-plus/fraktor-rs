// SPDX-License-Identifier: Apache-2.0
'use strict'

const origin = process.hrtime.bigint()
const epochMs = Date.now()
const Module = require('node:module')
const fs = require('node:fs')
const path = require('node:path')
const children = require('node:child_process')

const events = []
let active = false
let stopped = false
let depth = 0

function mark(kind, edge, detail) {
  const timeNs = Number(process.hrtime.bigint() - origin)
  const cpu = process.cpuUsage()
  events.push({ kind, edge, detail, timeNs, cpuUs: cpu.user + cpu.system })
}

function wrapStages(exports) {
  for (const stage of ['load', 'parse', 'typecheck']) {
    const original = exports[stage]
    if (typeof original !== 'function') {
      throw Error('Expected the pinned Quint CLI command functions')
    }
    exports[stage] = async function (...args) {
      mark(stage, 'begin')
      try {
        return await Reflect.apply(original, this, args)
      } finally {
        mark(stage, 'end')
      }
    }
  }
}

const load = Module._load
Module._load = function (request, parent, isMain) {
  if (isMain) {
    active = true
    mark('main', 'point')
    return Reflect.apply(load, this, arguments)
  }
  if (!active || stopped) {
    return Reflect.apply(load, this, arguments)
  }
  const outer = depth++ === 0
  if (outer) mark('module', 'begin', request)
  try {
    const exports = Reflect.apply(load, this, arguments)
    if (request === './cliCommands' && parent?.filename?.endsWith('/quint/dist/src/cli.js')) {
      wrapStages(exports)
    }
    return exports
  } finally {
    depth--
    if (outer) mark('module', 'end', request)
  }
}

const readFile = fs.readFileSync
fs.readFileSync = function (file, ...args) {
  if (!active || stopped || typeof file !== 'string' || !file.endsWith('.qnt')) {
    return Reflect.apply(readFile, this, arguments)
  }
  mark('read', 'begin', file)
  try {
    return Reflect.apply(readFile, this, [file, ...args])
  } finally {
    mark('read', 'end', file)
  }
}

const spawn = children.spawn
children.spawn = function (file, ...args) {
  if (!stopped && path.basename(file) === 'quint_evaluator') {
    mark('firstEvaluator', 'point')
    stopped = true
  }
  return Reflect.apply(spawn, this, [file, ...args])
}

process.on('exit', () => {
  const file = path.join(process.env.FRAKTOR_PHASE_LOG, 'detail.json')
  fs.writeFileSync(file, JSON.stringify({ call: process.env.FRAKTOR_PHASE_CALL, epochMs, events }))
})
