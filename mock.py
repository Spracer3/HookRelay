import asyncio
from collections import defaultdict
from typing import Literal

from fastapi import FastAPI, Request, Response

app = FastAPI(title="HookRelay Mock")

mode: Literal["up", "down", "slow"] = "up"
received: dict[str, int] = defaultdict(int)


@app.post("/hook")
async def hook(request: Request):
    event_id = request.headers.get("x-razorpay-event-id", "unknown")
    received[event_id] += 1

    if mode == "down":
        return Response(status_code=500)
    if mode == "slow":
        await asyncio.sleep(10)
    return {"status": "ok"}


@app.get("/mode")
async def get_mode():
    return {"mode": mode}


@app.post("/mode/{new_mode}")
async def set_mode(new_mode: Literal["up", "down", "slow"]):
    global mode
    mode = new_mode
    return {"mode": mode}


@app.get("/received")
async def get_received():
    return dict(received)
