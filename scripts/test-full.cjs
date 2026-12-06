'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const {
  CONFIG, artifactRecords, checked, equalNames, parseList, processRun, reportProcess, runtimeEnv,
} = require('./test-groups.cjs');
const { SERVER_FILTERS, SERVER_LIB_SHARDS } = require('./run-feature-tests.cjs');

const ISOLATED_TARGETS = new Set([
  'bamboo-agent/actor_dispatch',
  'bamboo-agent/actor_recovery',
  'bamboo-agent/local_actor',
  'bamboo-agent/tailscale_access',
  'bamboo-broker/bamboo_broker',
  'bamboo-broker/bus_e2e',
  'bamboo-subagent/e2e_subprocess',
  'bamboo-storage/interrupted_history_append',
  'bamboo-tools/project_shell',
]);

const SERVER_SUBPROCESS_TARGETS = new Set([
  'bamboo-server/ordinary_root_owned_inbox_restart',
  'bamboo-server/patrol_ready_assembly',
  'bamboo-server/patrol_runtime_observation',
]);

const SERVER_ISOLATED_CASES = [
  'app_state::supervised_root_run::tests::exact_background_snapshot_preserves_output_after_provider_failure',
  'browser::storage::prepare::tests::first_use_persists_pending_before_a_native_mutation_and_cannot_run_it_in_unit_tests',
];
const NOVA_INSTALLER_TESTS = 'handlers::agent::plugin::official_nova::tests::';
const SERVER_SKILL_TESTS = 'skill_runtime::tests::';

function serverSelections(target) {
  const names = ['server-skills', ...SERVER_LIB_SHARDS];
  const filters = [SERVER_SKILL_TESTS, ...SERVER_FILTERS];
  return names.map((name, index) => ({
    name,
    target,
    args: [
      ...[...SERVER_ISOLATED_CASES, NOVA_INSTALLER_TESTS].flatMap(filter => ['--skip', filter]),
      ...filters.slice(0, index).flatMap(filter => ['--skip', filter]),
      ...filters.slice(index, index + 1),
    ],
  }));
}

function runCounts(stdout) {
  const start = stdout.match(/^running (\d+) tests?$/m);
  const summaries = [...stdout.matchAll(
    /^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out; finished in [\d.]+s$/gm,
  )];
  if (!start || !summaries.length) throw new Error('Missing libtest result');
  const [, status, passed, failed, ignored, measured, filtered] = summaries.at(-1);
  const counts = { status, passed: Number(passed), failed: Number(failed), ignored: Number(ignored),
    measured: Number(measured), filtered: Number(filtered) };
  if (counts.passed + counts.failed + counts.ignored + counts.measured !== Number(start[1])) {
    throw new Error('Reported results differ from the libtest selection');
  }
  return counts;
}

function schedule(targets) {
  const isolated = [], host = [], server = [], ordinary = [];
  for (const target of targets) {
    const job = { name: target.package + '/' + target.target, target, args: [] };
    if (ISOLATED_TARGETS.has(job.name)) {
      isolated.push(job);
    } else if (target.package === 'bamboo-agent' || SERVER_SUBPROCESS_TARGETS.has(job.name)) {
      host.push(job);
    } else if (target.package === 'bamboo-server' && target.kind.includes('test')) {
      server.push(job);
    } else if (target.package === 'bamboo-server' && target.kind.includes('lib')) {
      for (const name of SERVER_ISOLATED_CASES) {
        isolated.push({ name: target.package + '/' + name, target, args: ['--exact', name] });
      }
      isolated.push({ name: target.package + '/' + NOVA_INSTALLER_TESTS, target, args: [NOVA_INSTALLER_TESTS] });
      ordinary.push(...serverSelections(target));
    } else {
      ordinary.push(job);
    }
  }

  // Run the longer groups early so they overlap with the other packages.
  const first = [
    'server-other', 'server-handlers', 'bamboo-engine/bamboo_engine', 'server-skills',
    'bamboo-storage/bamboo_storage', 'server-app-state', 'bamboo-tickets/offline_migration',
    'bamboo-config/bamboo_config', 'server-execute', 'server-chat', 'server-settings', 'server-browser',
  ];
  const order = name => {
    const priority = first.indexOf(name);
    return priority < 0 ? first.length : priority;
  };
  ordinary.sort((a, b) => order(a.name) - order(b.name));
  return { isolated, host, server, ordinary };
}

async function testFull(root, evidence, execute = processRun) {
  root = fs.realpathSync(root);
  const available = os.availableParallelism?.() ?? os.cpus().length;
  const processes = Number(process.env.BAMBOO_FULL_TEST_PROCESSES ?? Math.min(3, available));
  if (!Number.isSafeInteger(processes) || processes < 1 || processes > available) {
    throw new Error('BAMBOO_FULL_TEST_PROCESSES must be between 1 and ' + available);
  }
  fs.mkdirSync(evidence);
  const invoke = (log, command, args, options = {}) => execute(command, args, {
    cwd: root, log: path.join(evidence, log), ...options,
  });
  const [metadata, targetLibdir] = await Promise.all([
    invoke('metadata', 'cargo', ['metadata', '--locked', '--no-deps', '--format-version=1'])
      .then(checked).then(JSON.parse),
    invoke('target-libdir', 'rustc', ['--print', 'target-libdir']).then(checked).then(output => output.trim()),
  ]);
  const compile = await invoke('compile', 'cargo', [
    'test', '--locked', '--no-run', '--message-format=json-render-diagnostics',
  ]);
  const profile = CONFIG.profiles.default;
  const { targets, directories } = artifactRecords(metadata, profile, checked(compile), root);
  const manifest = {
    dynamicDirectories: [...new Set([...directories, targetLibdir])],
    runtimeEnv: { BAMBOO_TICKET_FIXTURE_TMPDIR: os.tmpdir() },
  };

  const { isolated, host, server, ordinary } = schedule(targets);
  const runJob = (log, job, args) => invoke(log, job.target.executable, args, {
    cwd: job.target.cwd, env: runtimeEnv(manifest, job.target),
  });

  const slices = [...isolated, ...ordinary].filter(job =>
    job.target.package === 'bamboo-server' && job.target.kind.includes('lib'));
  if (slices.length) {
    const list = async (log, job, args) => parseList(checked(await runJob(log, job, [...args, '--list'])));
    const catalog = await list('server-catalog', slices[0], []);
    const selections = [];
    for (const [index, job] of slices.entries()) {
      const names = await list('server-selection-' + index + '-catalog', job, job.args);
      job.expectedCount = names.length;
      job.expectedFiltered = catalog.length - names.length;
      selections.push(...names);
    }
    equalNames(selections, catalog);
  }

  const jobs = [...isolated, ...host, ...server, ...ordinary];
  const executions = new Map();
  const indexes = new Map(jobs.map((job, index) => [job, index]));
  let interrupted = false;
  const run = async job => {
    const log = 'test-' + String(indexes.get(job)).padStart(3, '0');
    const result = await runJob(log, job, job.args);
    interrupted ||= result.interrupted;
    let counts = null, error = null;
    try {
      checked(result);
      counts = runCounts(result.stdout);
      const total = counts.passed + counts.failed + counts.ignored + counts.measured;
      if (counts.status !== 'ok' || counts.failed !== 0 || counts.filtered !== (job.expectedFiltered ?? 0) ||
          (job.expectedCount !== undefined && total !== job.expectedCount)) {
        throw new Error('Test counts differ from the planned selection');
      }
    } catch (failure) {
      error = failure.message;
    }
    executions.set(job, { name: job.name, ...reportProcess(result), counts, error });
    console.log([error ? 'FAIL' : 'PASS', job.name, (result.durationMs / 1000).toFixed(2) + 's', log].join(' '));
  };

  const drain = async queue => {
    while (!interrupted && queue.length) await run(queue.shift());
  };
  // Preserve startup and free-space budgets for the fixtures that rely on them.
  await drain(isolated);
  if (processes === 1 || interrupted) {
    await drain([...host, ...server, ...ordinary]);
  } else {
    const take = (queue, name) => {
      const index = queue.findIndex(job => job.name === name);
      return index < 0 ? null : queue.splice(index, 1)[0];
    };
    const agentLibrary = take(host, 'bamboo-agent/bamboo_agent');
    const serverOther = take(ordinary, 'server-other');
    const agentReady = agentLibrary ? run(agentLibrary) : Promise.resolve();
    // The Agent library probes real executables with short deadlines. Keep its
    // startup separate from the Server integration harnesses.
    const runServer = async () => {
      if (serverOther && !interrupted) await run(serverOther);
      await agentReady;
      await drain(server);
      await drain(ordinary);
    };
    await Promise.all([
      agentReady.then(() => drain(host)).then(() => drain(ordinary)),
      runServer(),
      ...Array.from({ length: processes - 2 }, () => drain(ordinary)),
    ]);
  }

  const doctests = interrupted ? null : await invoke('doctests', 'cargo', [
    'test', '--locked', '--doc', '--no-fail-fast',
  ]);
  let docsOk = false;
  if (doctests) {
    try { checked(doctests); docsOk = true; }
    catch (failure) { console.error(failure.message); }
  }
  const results = jobs.map(job => executions.get(job) || { name: job.name, error: 'Not run' });
  const passed = docsOk && results.every(result => !result.error);
  const summary = { passed, artifacts: targets.length, results, doctests: doctests ? reportProcess(doctests) : null };
  fs.writeFileSync(path.join(evidence, 'summary.json'), JSON.stringify(summary, null, 2) + '\n', { flag: 'wx' });
  return summary;
}

module.exports = { runCounts, testFull };

if (require.main === module) {
  const [directory, ...extra] = process.argv.slice(2);
  if (extra.length || directory === '--help') {
    console.error('Usage: node scripts/test-full.cjs [new-evidence-directory]');
    process.exitCode = extra.length ? 2 : 0;
  } else {
    const evidence = path.resolve(directory || path.join(os.tmpdir(), 'bamboo-full-tests-' + randomUUID()));
    console.log('Evidence', evidence);
    testFull(path.join(__dirname, '..'), evidence)
      .then(result => {
        console.log(result.passed ? 'Full default Rust suite passed' : 'Full default Rust suite failed');
        if (!result.passed) process.exitCode = 1;
      })
      .catch(error => { console.error(error.message); process.exitCode = 1; });
  }
}
