"""Check the shell bootstrap on local and CI runners."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(os.getenv('WORKFLOWS_SOURCE', '/workflows'))


@pytest.mark.parametrize('app', ['ocr-extraction', 'embeddings-extraction'])
@pytest.mark.parametrize('ci_run', [0, 1])
def test_unit_precheck_has_a_base_on_fresh_local_and_preloaded_ci(tmp_path, app, ci_run):
    # Simulate the SDK registry and Compose. A unit launch still requires its base.
    app_dir = tmp_path / 'apps' / app
    app_dir.mkdir(parents=True)
    shutil.copyfile(ROOT / '.commonrc', tmp_path / '.commonrc')
    shutil.copyfile(ROOT / 'apps' / app / 'test.sh', app_dir / 'test.sh')
    ready = tmp_path / 'base-ready'
    events = tmp_path / 'events.jsonl'
    if ci_run:
        ready.touch()
    compose = tmp_path / 'compose.sh'
    compose.write_text('''#!/usr/bin/env python
import json, os, pathlib, sys
args = sys.argv[1:]
operation = next(value for value in args if value in {'build', 'run', 'up', 'logs', 'down'})
with open(os.environ['BOOTSTRAP_EVENTS'], 'a') as stream:
    stream.write(json.dumps({'operation': operation, 'args': args}) + '\\n')
ready = pathlib.Path(os.environ['BOOTSTRAP_BASE'])
if operation == 'build' and args[-1] == 'base':
    wheels = sorted(path.name for path in pathlib.Path(os.environ['SDK_WHEEL_DIR']).glob('*.whl'))
    assert wheels == ['aperturedb-1.0.3-py3-none-any.whl',
                      'aperturedb_workflows-1.0.3-py3-none-any.whl'], wheels
    ready.touch()
if operation == 'run' and 'unit-tests' in args and not ready.exists():
    print('The unit precheck has no locally built or preloaded base.', file=sys.stderr)
    sys.exit(73)
''')
    compose.chmod(0o755)
    tools = tmp_path / 'tools'
    tools.mkdir()
    oras = tools / 'oras'
    oras.write_text('#!/bin/sh\n'
                    'test "$1 $3" = "pull --output" || exit 1\n'
                    'case "$2" in\n'
                    '  registry-1.docker.io/aperturedata/aperturedb-python:dev) '
                    'touch "$4/aperturedb-1.0.3-py3-none-any.whl" ;;\n'
                    '  registry-1.docker.io/aperturedata/aperturedb-workflows:dev) '
                    'touch "$4/aperturedb_workflows-1.0.3-py3-none-any.whl" ;;\n'
                    '  *) exit 1 ;;\n'
                    'esac\n')
    oras.chmod(0o755)
    pause = tools / 'sleep'
    pause.write_text('#!/bin/sh\nexit 0\n')
    pause.chmod(0o755)
    environment = dict(os.environ, CI_RUN=str(ci_run), CLEANUP_ON_EXIT='1',
                       PATH=str(tools) + os.pathsep + os.environ['PATH'],
                       BOOTSTRAP_BASE=str(ready), BOOTSTRAP_EVENTS=str(events))
    result = subprocess.run(['bash', 'test.sh'], cwd=app_dir, env=environment,
                            text=True, capture_output=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr
    commands = [json.loads(line) for line in events.read_text().splitlines()]
    unit_index = next(index for index, command in enumerate(commands)
                      if command['operation'] == 'run' and 'unit-tests' in command['args'])
    preceding_builds = [command for command in commands[:unit_index]
                        if command['operation'] == 'build' and command['args'][-1] == 'base']
    assert bool(preceding_builds) == (ci_run == 0)
    assert any(command['operation'] == 'up' for command in commands)
