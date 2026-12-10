import json

from events.history import EventHistory
from statistics_lab.events import EventStatistics


class SimulationSummary:
    def __init__(self, events_root):
        self.history = EventHistory(events_root)

    def read(self, simulation_id, timeline=None):
        simulation = self.history.get_simulation(simulation_id)
        identifier = simulation["simulation_id"]
        snapshot = self.history.refresh(identifier)
        statistics = EventStatistics()
        for line in self.history.export(identifier, snapshot, "jsonl"):
            event = json.loads(line)
            statistics.add(event)
            if timeline is not None:
                timeline.add(event)
        warnings = self.history.read(identifier, snapshot, limit=1)["warnings"]
        return {"simulation": simulation, "snapshot": snapshot, **statistics.result(),
                "warnings": warnings,
                "measurement_note": "Counts come from recorded events; crashes can lose buffered events. Replica replays are excluded. This summary does not prove that no committed operations were lost."}
