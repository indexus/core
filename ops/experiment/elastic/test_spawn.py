"""Execute the real spawn hook with fake AWS/agents, never real resources."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

SCRIPT = Path(__file__).with_name('spawn.sh').resolve()


class SpawnTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'agents').write_text('\n'.join(f'http://host{i}' for i in range(16)))
        self.policy(16)
        (self.root / 'fleet').write_text('16')
        (self.root / 'count').write_text('2 0')
        self.command('aws', '''#!/usr/bin/env python3
import json,os,pathlib,sys
p=pathlib.Path(os.environ['MOCK_ROOT']); a=sys.argv[1:]
if a[:2] == ['s3','cp']:
 print((p/'policy').read_text())
elif a[:2] == ['ec2','describe-instances']:
 assert 'Name=tag:Name,Values=test-h*' in a, 'must exclude load machines'
 print((p/'fleet').read_text())
elif a[:2] == ['ec2','run-instances']:
 with (p/'launches').open('a') as f: f.write(json.dumps(a)+'\\n')
 if os.environ.get('MOCK_ACCEPT'):
  temporary = p/'fleet.tmp'; temporary.write_text(str(int((p/'fleet').read_text())+int(a[a.index('--count')+1])))
  os.replace(temporary, p/'fleet')
 sys.exit(1) # simulate an uncertain response after acceptance, or immediate failure
else:
 sys.exit(2)
''')
        self.command('curl', '''#!/usr/bin/env python3
import os,pathlib,sys
if sys.argv[-1].endswith('/count'): print((pathlib.Path(os.environ['MOCK_ROOT'])/'count').read_text())
else: print('local-33')
''')
        self.command('sleep', '#!/bin/sh\nexit 0\n')
        self.env = dict(os.environ, MOCK_ROOT=str(self.root), INDEXUS_ELASTIC_DIR=str(self.root),
                        PATH=str(self.root)+os.pathsep+os.environ['PATH'], CAPACITY_S3='s3://test/policy',
                        EXPERIMENT_RUN='test', LAUNCH_TEMPLATE='test-host', SLOTS='2')

    def command(self, name, content):
        p = self.root / name
        p.write_text(content)
        p.chmod(0o755)

    def policy(self, maximum, slots=2):
        (self.root / 'policy').write_text(json.dumps(dict(max_machines=maximum, slots=slots, reason='operator')))

    def run_hook(self):
        return subprocess.run(['bash', str(SCRIPT)], env=self.env, text=True, capture_output=True, timeout=10)

    def test_live_policy_lifts_32_vnode_limit(self):
        first = self.run_hook()
        self.assertNotEqual(first.returncode, 0)
        self.assertIn('capacity=16', first.stderr)
        self.assertFalse((self.root / 'launches').exists())
        self.policy(64)
        second = self.run_hook()
        self.assertIn('capacity=64', second.stderr)
        deadline = time.monotonic() + 3
        while not (self.root / 'launches').exists() and time.monotonic() < deadline:
            time.sleep(.01)
        launches = [json.loads(line) for line in (self.root / 'launches').read_text().splitlines()]
        self.assertEqual(len(launches), 1)
        self.assertGreater(int(launches[0][launches[0].index('--count')+1]), 0)
        self.assertIn('--client-token', launches[0])

    def test_unregistered_pending_machines_count_against_limit(self):
        self.policy(64)
        (self.root / 'fleet').write_text('64')
        result = self.run_hook()
        self.assertIn('accounted=64', result.stderr)
        self.assertFalse((self.root / 'launches').exists())

    def test_available_slot_still_usable_at_machine_limit(self):
        (self.root / 'count').write_text('1 1')
        result = self.run_hook()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), 'local-33')
        self.assertFalse((self.root / 'launches').exists())

    def test_busy_calculation_lock_fails_closed(self):
        self.policy(64)
        (self.root / 'booting.d' / '.calc.lock').mkdir(parents=True)
        result = self.run_hook()
        self.assertIn('capacity calculation busy', result.stderr)
        self.assertFalse((self.root / 'launches').exists())

    def test_unissued_reservations_prevent_overshoot(self):
        self.policy(17)
        boot = self.root / 'booting.d'
        boot.mkdir()
        (boot / 'reserved.boot').write_text(str(int(time.time())))
        result = self.run_hook()
        self.assertIn('booting=1 launched=0', result.stderr)
        self.assertFalse((self.root / 'launches').exists())

    def test_concurrent_spawns_cannot_reserve_the_last_machine_twice(self):
        self.policy(17)
        self.env['MOCK_ACCEPT'] = '1'
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: self.run_hook(), range(2)))
        deadline = time.monotonic() + 3
        while int((self.root / 'fleet').read_text()) != 17 and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertEqual(int((self.root / 'fleet').read_text()), 17)
        self.assertEqual(len((self.root / 'launches').read_text().splitlines()), 1)
        self.assertTrue(all(r.returncode != 0 for r in results))

    def test_invalid_or_incompatible_policy_fails_closed(self):
        for content in ('invalid json', json.dumps(dict(max_machines=64, slots=8, reason='budget'))):
            (self.root / 'policy').write_text(content)
            result = self.run_hook()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('invalid capacity policy', result.stderr)
            self.assertFalse((self.root / 'launches').exists())


if __name__ == '__main__':
    unittest.main()
