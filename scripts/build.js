'use strict';
// just call the system compiler. no node-gyp, no header downloads (￣▽￣)
const { execFileSync } = require('child_process');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const inc = process.env.NODE_INCLUDE || path.resolve(process.execPath, '../../include/node');
if (!fs.existsSync(path.join(inc, 'node_api.h'))) {
  throw new Error(`node_api.h not found in ${inc}; set NODE_INCLUDE`);
}
const args = ['-std=c++17', '-O3', '-fPIC', '-shared', '-DNAPI_VERSION=8', `-I${inc}`,
  'src/node.cc', '-o', 'shmipc.node'];
if (process.env.SHMIPC_PORTABLE) args.push('-DSHMIPC_PORTABLE');
if (process.platform === 'darwin') args.push('-undefined', 'dynamic_lookup');
execFileSync(process.env.CXX || 'c++', args, { cwd: root, stdio: 'inherit' });
