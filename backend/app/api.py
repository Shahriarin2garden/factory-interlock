"""Transport layer: translates HTTP to runtime calls. No business rules live here."""
import asyncio
import json
from typing import Optional

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from .schemas import AckIn, CommandIn, JunctionCreate, TelemetryEvent

router = APIRouter(prefix="/api")


def rt(request: Request):
    return request.app.state.runtime


@router.get("/health")
async def health():
    return {"status": "ok"}


@router.get("/junctions")
async def list_junctions(request: Request):
    return await rt(request).list_junctions()


@router.post("/junctions", status_code=201)
async def create_junction(body: JunctionCreate, request: Request):
    return await rt(request).create_junction(body.id, body.name, body.config)


@router.get("/junctions/{jid}")
async def get_junction(jid: str, request: Request):
    return await rt(request).snapshot(jid)


@router.post("/junctions/{jid}/commands")
async def post_command(jid: str, body: CommandIn, request: Request):
    return await rt(request).command(jid, body.model_dump())


@router.get("/junctions/{jid}/history")
async def get_history(jid: str, request: Request,
                      type: Optional[str] = Query(None, description="comma separated event types"),
                      direction: Optional[str] = None, mode: Optional[str] = None,
                      since: Optional[float] = None, until: Optional[float] = None,
                      limit: int = 200, offset: int = 0):
    types = [t for t in (type or "").split(",") if t] or None
    return rt(request).history(jid, types=types, direction=direction, mode=mode,
                               since=since, until=until, limit=limit, offset=offset)


@router.post("/telemetry/events")
async def post_event(body: TelemetryEvent, request: Request):
    ev = body.model_dump(mode="json")
    return await rt(request).ingest(body.junction_id, ev)


@router.get("/junctions/{jid}/events")
async def junction_events(jid: str, request: Request):
    """Server-sent events stream of audit batches for real-time frontend updates."""
    rt_ = rt(request)
    rt_._get(jid)  # 404 if unknown
    q = rt_.sse_subscribe(jid)

    async def event_stream():
        try:
            while True:
                event = await q.get()
                yield f"data: {json.dumps(event)}\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            rt_.sse_unsubscribe(jid, q)

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@router.post("/controller/ack")
async def controller_ack(body: AckIn, request: Request):
    return await rt(request).controller_ack(body.junction_id, body.result, body.command_id,
                                            body.delay_ms, body.reported_signals, body.auto_ack)
