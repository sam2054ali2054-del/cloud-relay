"""
Cloud Relay Server - Global Deployment Ready
WebSocket relay between phone (drone) and ground station (gcs)
"""

import asyncio
import json
import os
import time
import websockets
from urllib.parse import urlparse, parse_qs

rooms = {}

class Room:
    def __init__(self, room_id, password=""):
        self.room_id = room_id
        self.password = password
        self.drone = None
        self.gcs = None
    
    def get_peer(self, role):
        return self.gcs if role == "drone" else self.drone
    
    def set_client(self, role, ws):
        if role == "drone":
            self.drone = ws
        elif role == "gcs":
            self.gcs = ws
    
    def remove_client(self, role):
        if role == "drone":
            self.drone = None
        elif role == "gcs":
            self.gcs = None
    
    def is_empty(self):
        return self.drone is None and self.gcs is None
    
    def peer_connected(self, role):
        return self.get_peer(role) is not None


async def handler(websocket):
    path = websocket.request.path if hasattr(websocket, 'request') else websocket.path
    parsed = urlparse(path)
    params = parse_qs(parsed.query)
    
    room_id = params.get("room", [None])[0]
    role = params.get("role", [None])[0]
    password = params.get("password", [""])[0]
    
    if not room_id or not role:
        await websocket.send(json.dumps({"type": "error", "message": "Missing room or role"}))
        await websocket.close()
        return
    
    if role not in ("drone", "gcs"):
        await websocket.send(json.dumps({"type": "error", "message": "role must be drone or gcs"}))
        await websocket.close()
        return
    
    if room_id not in rooms:
        rooms[room_id] = Room(room_id, password)
        print(f"[NEW ROOM] {room_id}")
    
    room = rooms[room_id]
    
    existing = room.drone if role == "drone" else room.gcs
    if existing is not None:
        try:
            await existing.close()
        except:
            pass
    
    room.set_client(role, websocket)
    print(f"[+] {role} joined room {room_id}")
    
    await websocket.send(json.dumps({
        "type": "relay_connected",
        "room": room_id,
        "role": role,
        "peerConnected": room.peer_connected(role)
    }))
    
    peer = room.get_peer(role)
    if peer:
        try:
            await peer.send(json.dumps({"type": "peer_connected", "peerRole": role}))
        except:
            pass
    
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
                msg_type = data.get("type", "")
                
                if msg_type in ("relay_heartbeat", "heartbeat"):
                    await websocket.send(json.dumps({"type": "relay_heartbeat_ack"}))
                    continue
                
                peer = room.get_peer(role)
                if peer:
                    try:
                        await peer.send(message)
                    except:
                        pass
                        
            except json.JSONDecodeError:
                peer = room.get_peer(role)
                if peer:
                    try:
                        await peer.send(message)
                    except:
                        pass
                        
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        room.remove_client(role)
        print(f"[-] {role} left room {room_id}")
        
        peer = room.get_peer(role)
        if peer:
            try:
                await peer.send(json.dumps({"type": "peer_disconnected", "peerRole": role}))
            except:
                pass
        
        if room.is_empty():
            del rooms[room_id]
            print(f"[DELETED] empty room: {room_id}")


async def main():
    # Cloud platforms set PORT env variable
    port = int(os.environ.get("PORT", 8080))
    host = "0.0.0.0"
    
    print(f"Cloud Relay Server running on ws://{host}:{port}")
    print("Waiting for connections...")
    
    async with websockets.serve(handler, host, port):
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Server stopped")
