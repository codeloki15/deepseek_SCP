// node --test dsh/comm-chan.test.mjs : the plugin against a stand-in dsh context (the live check is README: DeepSeek Harness).
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { test } from 'node:test'
import { apply } from './comm-chan.mjs'

test('a delivery with the key starts one Session; a repeat, an answer or a wrong key starts none', async () => {
  const dispatched = [], rules = []
  let route
  const ctx = {
    credentials: { resolve: async ref => (ref === 'KEY' ? { value: 'k1' } : undefined) },
    webServer: { register: r => { route = r; return () => {} } },
    webhookRuntime: { dispatch: d => dispatched.push(d), register: r => { rules.push(r); return () => {} } },
    effect: fn => fn(),
    logger: { warn: () => {} },
  }
  apply(ctx, { path: '/comm', tokenEnv: 'KEY', server: 'comm', workspacePath: '/w', agentPreset: 'standard', permissionPreset: 'workspace-write' })
  assert.throws(() => apply(ctx, { path: '/comm' }), /config.tokenEnv is required/)

  const server = createServer(route.handler).listen(0)
  const post = (key, uid, body) => fetch(`http://127.0.0.1:${server.address().port}/comm`, {
    method: 'POST', body: JSON.stringify(body),
    headers: { authorization: `Bearer ${key}`, 'x-comm-id': uid, 'content-type': 'application/json' },
  }).then(r => r.status)
  try {
    const task = { app: 'crm', kind: 'agent.task', title: 'Find the lead' }
    assert.deepEqual(
      [await post('k1', 'u1', task), await post('k1', 'u1', task), await post('k2', 'u2', task), await post('k1', 'u3', [1])],
      [202, 202, 401, 400],
    )
    assert.deepEqual(dispatched.map(d => d.deliveryId), ['u1'])

    const [rule] = rules
    const session = rule.run(dispatched[0])
    assert.equal(session.title, 'crm: Find the lead')
    assert.match(session.prompt, /kind "done", parent "u1"/)
    assert.match(session.prompt, /message_json: \{"app":"crm"/)
    assert.equal(rule.run({ event: { uid: 'u4', message: { kind: 'done' } } }), null)
  } finally {
    server.close()
  }
})
