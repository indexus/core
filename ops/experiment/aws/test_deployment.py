"""Deployment wiring of the AWS harness: static, no network or AWS resources.

A host only has what host.sh.tftpl downloads. On 2026-11-26 run.sh uploaded
elastic/facts.sh and the host template did not fetch it, so a fresh cluster
would have fallen back to the slot-count placement without saying so.
"""
from pathlib import Path
import re
import unittest

HERE = Path(__file__).resolve().parent
HOST = (HERE / "host.sh.tftpl").read_text()
RUN = (HERE / "run.sh").read_text()
ELASTIC = HERE.parent / "elastic"


class DeploymentWiringTests(unittest.TestCase):
    def test_host_fetches_every_elastic_hook(self):
        whole = 's3 cp --recursive "s3://${bucket}/bin/elastic/" /opt/indexus/elastic/' in HOST
        for hook in sorted(ELASTIC.glob("*.sh")):
            with self.subTest(hook=hook.name):
                self.assertTrue(whole or f"elastic/{hook.name}" in HOST, f"{hook.name} is uploaded but never fetched")
        self.assertIn('cp "$ROOT"/ops/experiment/elastic/*.sh "$BIN/elastic/"', RUN)

    def test_fleet_observer_is_deployed_independently_of_pinned_loader(self):
        self.assertIn('$HERE/../fleet.py', RUN)
        scenario=(HERE/'scenarios.sh').read_text()
        self.assertIn('/plan/fleet.py',scenario)
        self.assertIn('python3 $live machines "$dir/agents" "$dir"',scenario)
        self.assertIn('machines.jsonl',(HERE.parent/'evidence.py').read_text())

    def test_agent_is_built_from_the_version_under_test(self):
        # The load generator may be pinned (LOADER_ROOT); the machine agent may not.
        self.assertRegex(RUN, r'\(cd "\$ROOT" && [^\n]*-o "\$BIN/agent" \./cmd/experiment\)')
        self.assertIn("ExecStart=/opt/indexus/agent agent ", HOST)
        self.assertNotIn("/opt/indexus/experiment", HOST)
        self.assertRegex(HOST, r"for f in [^\n]*\bagent\b")

    def test_every_template_variable_is_rendered(self):
        used = set(re.findall(r"(?<!\$)\$\{([a-z_0-9]+)\}", HOST))
        given = set(re.findall(r"\b([a-z_0-9]+)=", RUN))
        self.assertEqual(used - given, set(), "host.sh.tftpl variables run.sh never passes to render")

    def test_resource_signals_reach_the_spawned_agent(self):
        self.assertIn('resource_signals="${RESOURCE_SIGNALS:-true}"', RUN)
        # Go bool flags need =value or the following flags become positional.
        self.assertIn('-resource-signals=${resource_signals}', HOST)
        agent = (HERE.parents[2] / "cmd/experiment/agent.go").read_text()
        self.assertIn('"resource_signals": c.resourceSignals', agent)

    def test_cpu_profile_reaches_the_h3_node_and_the_agent(self):
        self.assertIn("-debug-base ${debug_base}", HOST)
        quic = re.search(r'\(cd "\$ROOT/quic" && [^\n]*', RUN).group(0)
        self.assertIn("node_tags", quic)
        diagnostic = (HERE.parents[2] / "quic/cmd/node/diagnostic.go").read_text()
        self.assertIn("//go:build diagnostic", diagnostic)


if __name__ == "__main__":
    unittest.main()
