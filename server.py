"""Servidor de salas do LUDO.

Protocolo (mensagens JSON):

Cliente -> servidor
  {"type": "create", "name": "Ana"}
  {"type": "join", "code": "ABCD", "name": "Bia"}
  {"type": "start"}
  {"type": "leave"}
  {"type": "ping"}
  {"type": "game", "data": {...}}   # entrada de jogador ou estado do anfitriao

Servidor -> cliente
  {"type": "created", "code", "you", "host", "players"}
  {"type": "joined",  "code", "you", "host", "players"}
  {"type": "room",    "code", "you", "host", "players"}
  {"type": "started"}
  {"type": "error",   "message"}
  {"type": "closed",  "message"}
  {"type": "game",    "from", "data"}
  {"type": "pong"}

O anfitriao e sempre o criador (assento 0). Mensagens de jogo enviadas pelo
anfitriao sao repassadas a todos; mensagens dos demais jogadores vao apenas
para o anfitriao, que executa as regras e distribui o estado autoritativo.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import string
from dataclasses import dataclass, field
from typing import Any

try:
    from websockets.asyncio.server import ServerConnection, serve
except ImportError:  # websockets < 13
    from websockets.server import WebSocketServerProtocol as ServerConnection
    from websockets.server import serve

MAX_PLAYERS = 4
MAX_NAME_LENGTH = 20
MAX_ROOMS = 500
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_LENGTH = 4
SAFE_TEXT = re.compile(r"[\x00-\x1f\x7f]+")


@dataclass
class Member:
    websocket: Any
    seat: int
    name: str


@dataclass
class Room:
    code: str
    members: dict[int, Member] = field(default_factory=dict)
    started: bool = False

    @property
    def host_seat(self) -> int:
        return 0

    def players(self) -> list[dict[str, Any]]:
        return [
            {"seat": member.seat, "name": member.name}
            for member in sorted(self.members.values(), key=lambda item: item.seat)
        ]

    def free_seat(self) -> int:
        for seat in range(MAX_PLAYERS):
            if seat not in self.members:
                return seat
        return -1


rooms: dict[str, Room] = {}


def clean_name(value: Any) -> str:
    name = SAFE_TEXT.sub(" ", str(value or "")).strip()
    if not name:
        name = "Jogador"
    return name[:MAX_NAME_LENGTH]


def new_room_code() -> str:
    for _ in range(200):
        code = "".join(random.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))
        if code not in rooms:
            return code
    raise RuntimeError("Nao foi possivel gerar um codigo de sala.")


async def send(websocket: Any, payload: dict[str, Any]) -> None:
    try:
        await websocket.send(json.dumps(payload, separators=(",", ":")))
    except Exception:
        pass


async def broadcast(
    room: Room, payload: dict[str, Any], exclude: Any = None
) -> None:
    targets = [
        member.websocket
        for member in list(room.members.values())
        if member.websocket is not exclude
    ]
    if targets:
        await asyncio.gather(
            *(send(target, payload) for target in targets),
            return_exceptions=True,
        )


async def room_snapshot(room: Room, seat: int) -> dict[str, Any]:
    return {
        "type": "room",
        "code": room.code,
        "you": seat,
        "host": room.host_seat,
        "players": room.players(),
    }


async def close_room(room: Room, message: str) -> None:
    rooms.pop(room.code, None)
    await broadcast(room, {"type": "closed", "message": message})
    room.members.clear()


async def drop_member(websocket: Any, room: Room | None, seat: int) -> None:
    if room is None or rooms.get(room.code) is not room:
        return
    member = room.members.get(seat)
    if member is None or member.websocket is not websocket:
        return
    del room.members[seat]

    if not room.members:
        rooms.pop(room.code, None)
        return

    if room.started:
        await close_room(
            room,
            "Um jogador saiu da partida. A sala foi encerrada.",
        )
        return

    if room.host_seat not in room.members:
        await close_room(room, "O anfitriao saiu da sala.")
        return

    for remaining_seat in list(room.members):
        await send(
            room.members[remaining_seat].websocket,
            await room_snapshot(room, remaining_seat),
        )


async def handler(websocket: Any) -> None:
    room: Room | None = None
    seat = -1
    try:
        async for raw in websocket:
            if isinstance(raw, bytes):
                try:
                    raw = raw.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            try:
                message = json.loads(raw)
            except (TypeError, ValueError):
                continue
            if not isinstance(message, dict):
                continue

            kind = message.get("type")

            if kind == "ping":
                await send(websocket, {"type": "pong"})
                continue

            if kind == "create":
                if room is not None:
                    await send(
                        websocket,
                        {"type": "error", "message": "Voce ja esta em uma sala."},
                    )
                    continue
                if len(rooms) >= MAX_ROOMS:
                    await send(
                        websocket,
                        {
                            "type": "error",
                            "message": "Servidor cheio. Tente novamente em instantes.",
                        },
                    )
                    continue
                code = new_room_code()
                room = Room(code=code)
                seat = 0
                room.members[seat] = Member(websocket, seat, clean_name(message.get("name")))
                rooms[code] = room
                await send(
                    websocket,
                    {
                        "type": "created",
                        "code": code,
                        "you": seat,
                        "host": room.host_seat,
                        "players": room.players(),
                    },
                )
                continue

            if kind == "join":
                if room is not None:
                    await send(
                        websocket,
                        {"type": "error", "message": "Voce ja esta em uma sala."},
                    )
                    continue
                code = str(message.get("code", "")).strip().upper()
                target = rooms.get(code)
                if target is None:
                    await send(
                        websocket,
                        {"type": "error", "message": "Sala nao encontrada. Confira o codigo."},
                    )
                    continue
                if target.started:
                    await send(
                        websocket,
                        {"type": "error", "message": "Essa partida ja comecou."},
                    )
                    continue
                free = target.free_seat()
                if free < 0:
                    await send(
                        websocket,
                        {"type": "error", "message": "A sala ja esta cheia (4 jogadores)."},
                    )
                    continue
                room = target
                seat = free
                room.members[seat] = Member(
                    websocket, seat, clean_name(message.get("name"))
                )
                await send(
                    websocket,
                    {
                        "type": "joined",
                        "code": room.code,
                        "you": seat,
                        "host": room.host_seat,
                        "players": room.players(),
                    },
                )
                await broadcast(
                    room,
                    {
                        "type": "room",
                        "code": room.code,
                        "you": -1,
                        "host": room.host_seat,
                        "players": room.players(),
                    },
                    exclude=websocket,
                )
                continue

            if room is None or rooms.get(room.code) is not room:
                await send(
                    websocket,
                    {"type": "error", "message": "Entre em uma sala primeiro."},
                )
                continue

            if kind == "start":
                if seat != room.host_seat:
                    await send(
                        websocket,
                        {"type": "error", "message": "Apenas o anfitriao pode iniciar."},
                    )
                    continue
                if room.started:
                    continue
                if len(room.members) < 2:
                    await send(
                        websocket,
                        {
                            "type": "error",
                            "message": "Sao necessarios pelo menos 2 jogadores para iniciar.",
                        },
                    )
                    continue
                room.started = True
                await broadcast(room, {"type": "started"})
                continue

            if kind == "game":
                if not room.started:
                    await send(
                        websocket,
                        {"type": "error", "message": "A partida ainda nao comecou."},
                    )
                    continue
                data = message.get("data")
                if not isinstance(data, dict):
                    continue
                packet = {"type": "game", "from": seat, "data": data}
                if seat == room.host_seat:
                    await broadcast(room, packet, exclude=websocket)
                else:
                    host = room.members.get(room.host_seat)
                    if host is not None:
                        await send(host.websocket, packet)
                continue

            if kind == "leave":
                break

            await send(
                websocket,
                {"type": "error", "message": "Mensagem desconhecida."},
            )
    except Exception:
        pass
    finally:
        await drop_member(websocket, room, seat)


async def main() -> None:
    port = int(os.environ.get("PORT", "9080"))
    print(f"[LUDO] Servidor de salas ouvindo em 0.0.0.0:{port}", flush=True)
    async with serve(
        handler,
        "0.0.0.0",
        port,
        ping_interval=20,
        ping_timeout=20,
        max_size=1_500_000,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
