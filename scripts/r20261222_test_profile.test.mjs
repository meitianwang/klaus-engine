// Each Rust test target has its own entry point. A dev dependency or a hook
// on the library's unit tests alone does not cover the integration binaries.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync, realpathSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')

test('every engine test executable installs the private profile before libtest', () => {
  const { packages } = JSON.parse(execFileSync('cargo', [
    'metadata', '--locked', '--no-deps', '--format-version', '1',
  ], { cwd: root, encoding: 'utf8', maxBuffer: 4 * 1024 * 1024 }))
  const engine = new Set(['klaus-agent-core'])
  for (const name of engine) {
    for (const pkg of packages) {
      if (pkg.dependencies.some(dep => dep.name === name)) engine.add(pkg.name)
    }
  }
  const profile = realpathSync(join(root, 'crates/test_profile.rs'))
  for (const pkg of packages.filter(pkg => engine.has(pkg.name))) {
    for (const target of pkg.targets.filter(target => target.test)) {
      const source = readFileSync(target.src_path, 'utf8')
      const hook = /^#\[cfg\(test\)\]\s*#\[path = "([^"]+)"\]\s*mod test_profile;/m.exec(source)
      assert.ok(hook, `missing test profile in ${target.src_path}`)
      assert.equal(realpathSync(resolve(dirname(target.src_path), hook[1])), profile)
    }
  }
})
