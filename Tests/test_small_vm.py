import os
import unittest
from unittest.mock import patch

from cluster.simulation import SimulationSettings
from statistics_lab.benchmark import BenchmarkSettings
from deployment.small_vm import run


class SmallVmTests(unittest.TestCase):
    def test_profile(self):
        with patch.dict(os.environ, {}, clear=True), patch("deployment.small_vm.main") as start:
            run()
            settings = start.call_args.kwargs
            self.assertEqual(settings["worker_count"], 1)
            self.assertEqual(settings["initial_job"]["width"], 400)
            self.assertEqual(settings["host"], "127.0.0.1")
            self.assertEqual(len(settings["node_addresses"]), 3)
            self.assertEqual(os.environ["FARM_DOCKER_MEMORY"], "160m")

    def test_limits_apply_to_simulations_and_benchmarks(self):
        job = {"width": 400, "height": 300, "tile_size": 50}
        with patch.dict(os.environ, {"FARM_SMALL_VM": "1"}):
            for model in (SimulationSettings, BenchmarkSettings):
                for worker_count in (1, 2, 3):
                    self.assertEqual(model(worker_count=worker_count, job=job).worker_count, worker_count)
                for overrides in ({"worker_count": 0}, {"worker_count": 4}, {"job": {**job, "width": 800}},
                                  {"job": {**job, "tile_size": 1}}, {"job": {**job, "max_iterations": 201}}):
                    with self.assertRaises(ValueError):
                        model(**({"worker_count": 1, "job": job} | overrides))

    def test_regular_local_mode_keeps_existing_limits(self):
        with patch.dict(os.environ, {"FARM_SMALL_VM": "0"}):
            settings = SimulationSettings(worker_count=7, job={"width": 800, "height": 600})
            self.assertEqual(settings.worker_count, 7)


if __name__ == "__main__":
    unittest.main()
