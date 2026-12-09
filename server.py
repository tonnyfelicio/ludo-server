import asyncio
import websockets

async def handler(websocket):
    print("Jogador conectado!")

    try:
        async for message in websocket:
            print("Mensagem recebida:", message)
            await websocket.send(message)

    except websockets.exceptions.ConnectionClosed:
        print("Jogador desconectado!")

async def main():
    async with websockets.serve(
        handler,
        "0.0.0.0",
        10000
    ):
        print("Servidor WebSocket iniciado!")
        await asyncio.Future()

asyncio.run(main())
