// Regression tests for the docker-proxy bot gate (b75a6e00),
// ported from upstream n8n-io/nod tests/sandbox.test.ts bot cases.
// Run with: node --test deployment/self-host/docker-proxy.test.mjs
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { allowedBotEnv, createRuntimeProxy, isBotUser } from './docker-proxy.mjs';

const THREAD = '11111111-2222-3333-4444-555555555555';
const BOT = '66666666-7777-8888-9999-aaaaaaaaaaaa';
const HOME = `/workspace/${THREAD}/bots/${BOT}/.home`;

// Mirrors crates/nod-providers/src/workspace/protocol.rs
// bot_environment(): the exact five entries the launcher emits.
function botEnv(home = HOME) {
  return [
    `HOME=${home}`,
    `NPM_CONFIG_PREFIX=${home}/.local`,
    `PIPX_HOME=${home}/.local/pipx`,
    `PIPX_BIN_DIR=${home}/.local/bin`,
    `PATH=${home}/.local/bin:/opt/nod-artifacts/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin`,
  ];
}

describe('isBotUser', () => {
  const accepted = [
    '100000:1003', // minimum uid
    '100001:1003',
    '500000:1003',
    '999999:1003',
    '1000000:1003',
    '999999999:1003',
    '1000000000:1003', // maximum uid
  ];
  for (const user of accepted) {
    test(`accepts ${user}`, () => {
      assert.equal(isBotUser(user), true);
    });
  }

  const rejected = [
    ['99999:1003', 'uid below the 100000 minimum'],
    ['1000000001:1003', 'uid above the 1000000000 maximum'],
    ['0100000:1003', 'leading zero in uid'],
    ['9999999999:1003', 'ten digits but above the maximum'],
    ['10000000000:1003', 'eleven digits'],
    ['10000:1003', 'five digits'],
    ['0:1003', 'zero uid'],
    ['100000:1002', 'group 1002 instead of 1003'],
    ['100000:10033', 'group with trailing digit'],
    ['100000:100', 'truncated group'],
    ['100000', 'missing group'],
    ['100000:', 'empty group'],
    [':1003', 'missing uid'],
    ['', 'empty string'],
    ['node', 'named user'],
    ['100000:1003 ', 'trailing space'],
    [' 100000:1003', 'leading space'],
    ['100000:1003\n', 'trailing newline'],
    ['-100000:1003', 'negative sign'],
    ['+100000:1003', 'plus sign'],
    ['100000.0:1003', 'decimal point'],
    ['10000a:1003', 'letter in uid'],
    ['a100000:1003', 'letter prefix'],
    [undefined, 'undefined'],
    [null, 'null'],
    [100000, 'numeric input'],
  ];
  for (const [user, why] of rejected) {
    test(`rejects ${JSON.stringify(user)} (${why})`, () => {
      assert.equal(isBotUser(user), false);
    });
  }
});

describe('allowedBotEnv', () => {
  test('accepts the launcher env with /var/tmp workdir', () => {
    assert.equal(allowedBotEnv(botEnv(), '/var/tmp'), true);
  });

  test('accepts the launcher env with the thread-root workdir', () => {
    assert.equal(allowedBotEnv(botEnv(), `/workspace/${THREAD}`), true);
  });

  const rejectedEnvs = [
    [
      'env is undefined',
      () => allowedBotEnv(undefined, '/var/tmp'),
    ],
    ['env is null', () => allowedBotEnv(null, '/var/tmp')],
    [
      'env is a string, not an array',
      () => allowedBotEnv(botEnv().join('\n'), '/var/tmp'),
    ],
    ['env is empty', () => allowedBotEnv([], '/var/tmp')],
    [
      'env has only four entries',
      () => allowedBotEnv(botEnv().slice(0, 4), '/var/tmp'),
    ],
    [
      'env has a sixth entry',
      () => allowedBotEnv([...botEnv(), 'EXTRA=1'], '/var/tmp'),
    ],
    [
      'env has a non-string entry',
      () => {
        const env = botEnv();
        env[4] = 42;
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'env has a null entry',
      () => {
        const env = botEnv();
        env[1] = null;
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME is missing the /.home suffix',
      () => {
        const env = botEnv();
        env[0] = `HOME=/workspace/${THREAD}/bots/${BOT}`;
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME points outside /workspace',
      () => {
        const env = botEnv('/root/.home');
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME thread id has uppercase hex',
      () => {
        const env = botEnv(
          `/workspace/AAAAAAAA-2222-3333-4444-555555555555/bots/${BOT}/.home`,
        );
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME thread id is 35 chars',
      () => {
        const env = botEnv(
          `/workspace/${THREAD.slice(0, 35)}/bots/${BOT}/.home`,
        );
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME thread id is 37 chars',
      () => {
        const env = botEnv(
          `/workspace/${THREAD}x/bots/${BOT}/.home`,
        );
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME is missing the bots segment',
      () => {
        const env = botEnv(`/workspace/${THREAD}/.home`);
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME has a trailing segment after /.home',
      () => {
        const env = botEnv(`${HOME}/extra`);
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'HOME entry is not first',
      () => {
        const env = botEnv();
        [env[0], env[1]] = [env[1], env[0]];
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'NPM_CONFIG_PREFIX uses a different home',
      () => {
        const env = botEnv();
        env[1] =
          'NPM_CONFIG_PREFIX=/workspace/11111111-2222-3333-4444-555555555555/bots/77777777-8888-9999-aaaa-bbbbbbbbbbbb/.home/.local';
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'PIPX_HOME and PIPX_BIN_DIR are swapped',
      () => {
        const env = botEnv();
        [env[2], env[3]] = [env[3], env[2]];
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'PATH is missing the artifacts segment',
      () => {
        const env = botEnv();
        env[4] = env[4].replace(':/opt/nod-artifacts/bin', '');
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'PATH has an extra entry appended',
      () => {
        const env = botEnv();
        env[4] = `${env[4]}:/tmp/evil`;
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
    [
      'PATH is only the stock directories',
      () => {
        const env = botEnv();
        env[4] = 'PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin';
        return allowedBotEnv(env, '/var/tmp');
      },
    ],
  ];
  for (const [why, run] of rejectedEnvs) {
    test(`rejects when ${why}`, () => {
      assert.equal(run(), false);
    });
  }

  const rejectedWorkdirs = [
    [undefined, 'undefined'],
    [null, 'null'],
    ['', 'empty'],
    ['/tmp', '/tmp'],
    ['/workspace', 'workspace root'],
    [`/workspace/${BOT}`, 'bot id instead of thread id'],
    [`/workspace/${THREAD}/`, 'thread root with trailing slash'],
    ['/var/tmp/', '/var/tmp with trailing slash'],
    [HOME, 'the bot home itself'],
    [`/workspace/${THREAD}/bots/${BOT}/.home`, 'bot home path'],
  ];
  for (const [workdir, why] of rejectedWorkdirs) {
    test(`rejects workdir ${why}`, () => {
      assert.equal(allowedBotEnv(botEnv(), workdir), false);
    });
  }

  test('rejects a workdir naming a different thread than HOME', () => {
    const other = '22222222-3333-4444-5555-666666666666';
    assert.equal(allowedBotEnv(botEnv(), `/workspace/${other}`), false);
  });
});

// End-to-end gate wiring through createRuntimeProxy: a request that
// passes the bot gate reaches the (missing) upstream socket and gets
// 502, while a refused request gets 403 before any upstream contact.
describe('docker proxy bot gate wiring', () => {
  const workspace = 'nod-workspace-test1';
  const browser = 'nod-browser-test1';

  async function withProxy(run) {
    const server = createRuntimeProxy({
      socketPath: '/nonexistent/docker.sock',
      workspace,
      browser,
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const base = `http://127.0.0.1:${server.address().port}`;
    try {
      await run(base);
    } finally {
      server.closeAllConnections?.();
      await new Promise((resolve) => server.close(resolve));
    }
  }

  function execBody({ user, env, workdir }) {
    return {
      User: user,
      WorkingDir: workdir,
      Cmd: ['true'],
      AttachStdin: true,
      AttachStdout: true,
      AttachStderr: true,
      Env: env,
    };
  }

  async function postExec(base, container, body) {
    const response = await fetch(`${base}/containers/${container}/exec`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    return { status: response.status, text: await response.text() };
  }

  test('valid bot exec passes the gate (502 from missing upstream)', async () => {
    await withProxy(async (base) => {
      const { status, text } = await postExec(
        base,
        workspace,
        execBody({ user: '100000:1003', env: botEnv(), workdir: '/var/tmp' }),
      );
      assert.equal(status, 502);
      assert.equal(text, 'Runtime unavailable.');
    });
  });

  test('valid bot exec passes with the thread-root workdir', async () => {
    await withProxy(async (base) => {
      const { status } = await postExec(
        base,
        workspace,
        execBody({
          user: '1000000000:1003',
          env: botEnv(),
          workdir: `/workspace/${THREAD}`,
        }),
      );
      assert.equal(status, 502);
    });
  });

  test('bot exec with uid below the range is refused with 403', async () => {
    await withProxy(async (base) => {
      const { status, text } = await postExec(
        base,
        workspace,
        execBody({ user: '99999:1003', env: botEnv(), workdir: '/var/tmp' }),
      );
      assert.equal(status, 403);
      assert.equal(text, 'Runtime operation refused.');
    });
  });

  test('bot exec with a leading-zero uid is refused with 403', async () => {
    await withProxy(async (base) => {
      const { status } = await postExec(
        base,
        workspace,
        execBody({ user: '0100000:1003', env: botEnv(), workdir: '/var/tmp' }),
      );
      assert.equal(status, 403);
    });
  });

  test('bot exec with a tampered PATH env is refused with 403', async () => {
    await withProxy(async (base) => {
      const env = botEnv();
      env[4] = 'PATH=/usr/bin:/bin';
      const { status } = await postExec(
        base,
        workspace,
        execBody({ user: '100000:1003', env, workdir: '/var/tmp' }),
      );
      assert.equal(status, 403);
    });
  });

  test('bot exec with a wrong workdir is refused with 403', async () => {
    await withProxy(async (base) => {
      const { status } = await postExec(
        base,
        workspace,
        execBody({ user: '100000:1003', env: botEnv(), workdir: '/tmp' }),
      );
      assert.equal(status, 403);
    });
  });

  test('bot user on the browser container is refused with 403', async () => {
    await withProxy(async (base) => {
      const { status } = await postExec(
        base,
        browser,
        execBody({ user: '100000:1003', env: botEnv(), workdir: '/var/tmp' }),
      );
      assert.equal(status, 403);
    });
  });
});
