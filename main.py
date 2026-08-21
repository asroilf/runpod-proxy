from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import StreamingResponse
from starlette.background import BackgroundTask
import websockets
import os, asyncio, httpx
from typing import Annotated

app = FastAPI()
BASE_URL = os.environ.get('RUNPOD_BASE_URL')
KEY = os.environ.get("RUNPOD_KEY")
client = httpx.AsyncClient(timeout=None)

@app.api_route("/api/{path:path}", methods=['GET', 'POST', 'DELETE'], include_in_schema=False)
async def relay(path:str, request: Request, user_id: Annotated[int | None, Query(ge=0) ]= None):
    headers = {}

    if ct:=request.headers.get("content-type"):
        headers['content-type']=ct

    if KEY:
        headers['authorization'] = f"Bearer {KEY}"


    rqst = client.build_request(
        request.method,
        f"{BASE_URL}/{path}",
        params=request.query_params,
        content= await request.body(),
        headers=headers)

    rqs = await client.send(rqst, stream=True)

    return StreamingResponse(
        rqs.aiter_bytes(),
        status_code=rqs.status_code,
        media_type=rqs.headers.get("content-type"),
        background=BackgroundTask(rqs.aclose))

@app.websocket("/ws/{path:path}")
async def relay(path: str, websocket: WebSocket):

    await websocket.accept()

    async with websockets.connect(
        f"{BASE_URL}/{path}",
        max_size=None,
        ping_interval=20,
        ping_timeout=20,
    ) as upstream:

        async def clnt2servr():         # Browser to Runpod
            while True:
                msg = await websocket.receive()

                if msg["type"] == "websocket.disconnect":
                    await upstream.close()
                    return

                if b := msg.get("bytes") is not None:
                    await upstream.send(b)

                elif t:=msg.get("text") is not None:
                    await upstream.send(t)


        async def srvr2clnt():          # Runpod to Browser

            async for msg in upstream:
                if isinstance(msg, bytes):
                    await websocket.send_bytes(msg)
                else:
                    await websocket.send_text(msg)

            if websocket.appication_state == WebSocketState.CONNECTED:
                await websocket.close()

        _, pending = await asyncio.wait(
            {asyncio.create_task(clnt2servr), asyncio.create_task(srvr2clnt)},
            return_when=asyncio.FIRST_COMPLETE
        )

        for i in pending:
            i.cancel()

