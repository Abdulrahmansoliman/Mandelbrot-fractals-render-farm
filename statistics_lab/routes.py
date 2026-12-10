import json

from fastapi import APIRouter, HTTPException
from fastapi.responses import Response
from uuid import UUID

from statistics_lab.benchmark import BenchmarkSettings
from statistics_lab.summary import SimulationSummary


class BenchmarkRequest(BenchmarkSettings):
    run_id: str


def install_statistics(app, service, events_root):
    summary = SimulationSummary(events_root)
    router = APIRouter(tags=["Statistics and comparison"])

    @router.get("/dashboard/summary/{simulation_id}")
    def get_summary(simulation_id: str):
        try:
            result = summary.read(simulation_id)
        except ValueError as error:
            raise HTTPException(404, "No saved simulation with this ID") from error
        result["benchmarks"] = [run for benchmark in service.list_results() for run in benchmark["runs"]
                                if run["simulation_id"] == result["simulation"]["simulation_id"]]
        return result

    @router.get("/benchmarks")
    def results():
        return {"benchmarks": service.list_results()}

    @router.post("/benchmarks", status_code=202)
    def start(request: BenchmarkRequest):
        try:
            identifier = service.start(BenchmarkSettings.model_validate(request.model_dump(exclude={"run_id"})), request.run_id)
            return {"benchmark_id": identifier}
        except ValueError as error:
            raise HTTPException(409, str(error)) from error

    @router.post("/benchmarks/{identifier}/cancel")
    def cancel(identifier: str):
        try:
            service.cancel(identifier)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        return {"status": "cancelling"}

    @router.get("/benchmarks/{identifier}/export")
    def export(identifier: str):
        try:
            identifier = UUID(identifier).hex
            result = next(item for item in service.list_results() if item["benchmark_id"] == identifier)
        except (ValueError, StopIteration) as error:
            raise HTTPException(404, "No saved comparison with this ID") from error
        return Response(json.dumps(result, indent=2), media_type="application/json",
                        headers={"Content-Disposition": f'attachment; filename="comparison-{identifier}.json"'})

    app.include_router(router)
