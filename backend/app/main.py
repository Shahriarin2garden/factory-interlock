import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from .api import router
from .controller import SimulatedController
from .db import ConcurrencyError, PostgresRepo, SqliteRepo
from .domain.engine import EngineError
from .mqtt import start_mqtt
from .runtime import JunctionRuntime

ROOT = Path(__file__).resolve().parents[2]


def make_repo(db_path=None):
    """Postgres when POSTGRES_DSN is set, otherwise SQLite at db_path / IOT_DB_PATH."""
    dsn = os.getenv("POSTGRES_DSN")
    if dsn:
        return PostgresRepo(dsn)
    return SqliteRepo(db_path or os.getenv("IOT_DB_PATH", str(ROOT / "backend" / "data" / "junctions.db")))


def create_app(db_path=None, clock=None, tick_interval=0.25):
    @asynccontextmanager
    async def lifespan(app):
        repo = make_repo(db_path)
        kwargs = {"clock": clock} if clock else {}
        runtime = JunctionRuntime(repo, SimulatedController(), tick_interval=tick_interval, **kwargs)
        runtime.start()
        if not runtime.engines:
            await runtime.create_junction("A", "Junction A", {})
        app.state.runtime = runtime
        task = asyncio.create_task(runtime.run())
        mqtt_transport = start_mqtt(runtime, asyncio.get_running_loop())
        yield
        if mqtt_transport:
            mqtt_transport.stop()
        task.cancel()
        repo.close()

    app = FastAPI(title="Factory Floor Traffic & Bay Interlock", lifespan=lifespan)

    @app.exception_handler(EngineError)
    async def engine_error(_: Request, e: EngineError):
        return JSONResponse({"error": {"code": e.code, "message": e.message}}, status_code=e.http)

    @app.exception_handler(ConcurrencyError)
    async def conc_error(_: Request, e: ConcurrencyError):
        return JSONResponse({"error": {"code": "CONCURRENT_MODIFICATION", "message": str(e)}}, status_code=409)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, e: RequestValidationError):
        details = json.loads(json.dumps(e.errors(), default=str))
        return JSONResponse({"error": {"code": "VALIDATION_ERROR", "message": "malformed payload",
                                       "details": details}}, status_code=422)

    app.include_router(router)
    dist = ROOT / "frontend" / "dist"
    if dist.is_dir():
        app.mount("/", StaticFiles(directory=dist, html=True), name="ui")
    return app


app = create_app()
