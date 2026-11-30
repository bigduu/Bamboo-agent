#!/usr/bin/env node
'use strict'

const { spawn } = require('node:child_process')
const { createHash } = require('node:crypto')
const { once } = require('node:events')
const { constants } = require('node:fs')
const { lstat, open } = require('node:fs/promises')
const os = require('node:os')
const path = require('node:path')
const manifest = require('../bamboo-sidecars-v3.json')
const { name, version } = require('../package.json')
const targets = require('../targets.json')

async function matchesPublishedBinary(file, entry) {
  let stat
  try {
    stat = await lstat(file)
  } catch (error) {
    if (error.code === 'ENOENT') return false
    throw error
  }
  if (!stat.isFile() || stat.size !== entry.sizeBytes) return false
  const handle = await open(file, constants.O_RDONLY | (constants.O_NOFOLLOW || 0))
  try {
    const hash = createHash('sha256')
    for await (const chunk of handle.createReadStream({ autoClose: false })) hash.update(chunk)
    return hash.digest('hex') === entry.sha256
  } finally {
    await handle.close()
  }
}

async function installedExecutable(platform, entry) {
  const packageName = name + '-' + platform
  let metadataPath
  try {
    metadataPath = require.resolve(packageName + '/package.json')
  } catch (error) {
    if (error.code !== 'MODULE_NOT_FOUND') throw error
    throw new Error(`Missing ${packageName}@${version}. Reinstall ${name}@${version} with optional dependencies enabled.`)
  }
  const installed = require(metadataPath)
  if (installed.name !== packageName || installed.version !== version) {
    throw new Error(`Expected ${packageName}@${version}`)
  }
  const executable = path.join(path.dirname(metadataPath), 'bin', entry.assetName)
  if (!await matchesPublishedBinary(executable, entry)) {
    throw new Error('The installed executable does not match the published Bamboo SHA-256 and size')
  }
  return executable
}

async function main() {
  if (manifest.schemaVersion !== 3 || manifest.version !== version) {
    throw new Error('The included Bamboo release manifest does not match this package version')
  }
  const platform = process.platform + '-' + process.arch
  const target = targets[platform]
  const entry = manifest.artifacts.find((candidate) => candidate.target === target)
  if (!entry) throw new Error('Bamboo ' + version + ' has no executable for ' + process.platform + '/' + process.arch)
  const executable = await installedExecutable(platform, entry)
  const env = {
    ...process.env,
    BAMBOO_BROWSER_HOST_SCRIPT: process.env.BAMBOO_BROWSER_HOST_SCRIPT || path.join(__dirname, '..', 'browser-runtime', 'host.cjs'),
    BAMBOO_BROWSER_NODE: process.env.BAMBOO_BROWSER_NODE || process.execPath,
  }
  const child = spawn(executable, process.argv.slice(2), { stdio: 'inherit', env })
  const signals = ['SIGINT', 'SIGTERM']
  const handlers = signals.map((signal) => () => child.kill(signal))
  signals.forEach((signal, index) => process.on(signal, handlers[index]))
  try {
    const [code, signal] = await once(child, 'exit')
    process.exitCode = code ?? 128 + (os.constants.signals[signal] ?? 1)
  } finally {
    signals.forEach((signal, index) => process.off(signal, handlers[index]))
  }
}

main().catch((error) => {
  process.stderr.write('Bamboo: ' + error.message + '\n')
  process.exitCode = 1
})
