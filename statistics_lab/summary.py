import json

from events.history import EventHistory
from statistics_lab.events import EventStatistics
from statistics_lab.simulation_timeline import SimulationTimeline, timestamp


class SimulationSummary:
    def __init__(self, events_root):
        self.history = EventHistory(events_root)

    def read(self, simulation_id, timeline=None):
        simulation = self.history.get_simulation(simulation_id)
        identifier = simulation["simulation_id"]
        snapshot = self.history.refresh(identifier)
        statistics = EventStatistics()
        last = None
        for line in self.history.export(identifier, snapshot, "jsonl"):
            event = json.loads(line)
            last = event
            statistics.add(event)
            if timeline is not None:
                timeline.add(event)
        warnings = self.history.read(identifier, snapshot, limit=1)["warnings"]
        chart = None
        if timeline is None and statistics.job_started is not None:
            chart = SimulationTimeline(timestamp(statistics.job_started),
                                       timestamp(statistics.job_finished or last))
            for line in self.history.export(identifier, snapshot, "jsonl"):
                chart.add(json.loads(line))
        return {"simulation": simulation, "snapshot": snapshot, **statistics.result(),
                "timeline": chart.result() if chart is not None else None,
                "warnings": warnings,
                "measurement_note": "Counts come from recorded events; crashes can lose buffered events. Replica replays are excluded. This summary does not prove that no committed operations were lost."}
