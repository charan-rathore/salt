import asyncio

import aiohttp.web
import pytest

import salt.transport.ws

pytestmark = [pytest.mark.core_test]


@pytest.mark.parametrize("channel", ["request", "publish"])
@pytest.mark.parametrize("master", ["salt.example.test", "127.0.0.1", None])
async def test_websocket_routes_by_master_name(io_loop, channel, master):
    host = "127.0.0.1"

    async def route(request):
        ws = aiohttp.web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_str(request.host)
        await ws.close()
        return ws

    app = aiohttp.web.Application()
    app.router.add_get("/", route)
    app.router.add_get("/ws", route)
    runner = aiohttp.web.AppRunner(app)
    await runner.setup()
    try:
        await aiohttp.web.TCPSite(runner, host, 0).start()
        port = runner.addresses[0][1]
        opts = {
            "master": master,
            "master_ip": host,
            "master_port": port,
            "master_uri": f"tcp://{host}:{port}",
        }
        if channel == "request":
            client = salt.transport.ws.RequestClient(opts, io_loop)
            try:
                await asyncio.wait_for(client.connect(), timeout=2)
                actual = await client.ws.receive_str(timeout=2)
            finally:
                client.close()
                await client.close_task
        else:
            client = salt.transport.ws.PublishClient(opts, io_loop, host=host, port=port)
            try:
                ws, session = await client.getstream(timeout=2)
                assert ws is not None
                async with session:
                    actual = await ws.receive_str(timeout=2)
            finally:
                client.close()

        assert actual == f"{master or host}:{port}"
    finally:
        await runner.cleanup()
