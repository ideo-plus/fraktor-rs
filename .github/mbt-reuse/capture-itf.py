# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys

path = Path(sys.argv[1])
source = path.read_text()
line = "  itf.set(path.basename(filename), digest(JSON.stringify(status) + serializedBody))"
assert source.count(line) == 1
extra = """
  if (process.env.FRAKTOR_FRONTEND_CAPTURE === '1') {
    const output = path.join(process.env.FRAKTOR_PHASE_LOG, 'itf', process.env.FRAKTOR_PHASE_CALL)
    fs.mkdirSync(output, { recursive: true })
    fs.copyFileSync(filename, path.join(output, path.basename(filename)))
  }"""
path.write_text(source.replace(line, line + extra))
