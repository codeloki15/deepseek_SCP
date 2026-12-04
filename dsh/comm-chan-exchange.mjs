// Comm_Chan's exchange, run by DeepSeek Harness: dsh starts it with itself and stops it with itself, then joins the app "dsh".
// An exchange already answering at the address is used as it is and left running (it was started some other way).
// No package imports, so this file loads from anywhere (see README: DeepSeek Harness).
import { spawn } from 'node:child_process'
import { openSync } from 'node:fs'
import { join } from 'node:path'

export const name = 'comm-chan-exchange'

const up = url => fetch(`${url}/apps`, { signal: AbortSignal.timeout(2000) }).then(r => r.ok, () => false)

export function apply(ctx, config) {
  for (const k of ['url', 'dir', 'envFile', 'join']) {
    if (!config?.[k]) throw new Error(`comm-chan-exchange: config.${k} is required`)
  }
  const { url, dir, envFile } = config
  let child, stopped = false

  async function start() {
    if (!(await up(url))) {
      const { port } = new URL(url)
      const log = openSync(join(dir, 'comm.out'), 'a')
      child = spawn('uv', ['run', 'uvicorn', 'exchange:app', '--host', '127.0.0.1', '--port', port, '--env-file', envFile],
        { cwd: dir, stdio: ['ignore', log, log] })
      child.on('exit', code => stopped || ctx.logger.warn(`comm-chan-exchange: the exchange stopped (${code}); see ${dir}/comm.out`))
      for (let i = 0; !(await up(url)); i++) {
        if (i > 60 || child.exitCode !== null) throw new Error(`the exchange did not start; see ${dir}/comm.out`)
        await new Promise(r => setTimeout(r, 500))
      }
      ctx.logger.info(`comm-chan-exchange: started the exchange at ${url}`)
    }
    // joined once: a later run keeps what the page changed (grants, kinds)
    const auth = process.env.COMM_TOKEN ? { authorization: `Bearer ${process.env.COMM_TOKEN}` } : {}
    const apps = await (await fetch(`${url}/apps`, { headers: auth })).json()
    if (!apps.some(a => a.name === config.join.name)) {
      const r = await fetch(`${url}/apps`, { method: 'POST', headers: { ...auth, 'content-type': 'application/json' }, body: JSON.stringify(config.join) })
      if (!r.ok) throw new Error(`joining ${config.join.name} failed: ${r.status} ${await r.text()}`)
    }
  }

  ctx.effect(() => {
    start().catch(e => ctx.logger.warn(`comm-chan-exchange: ${e?.message ?? e}`))
    return () => { stopped = true; child?.kill() } // shortcut: a crashed dsh leaves the exchange running; the next start reuses it
  }, 'comm-chan-exchange')
}
