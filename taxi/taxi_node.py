import asyncio
import json
import sys
import time

from common.udp_bus import UdpNodeBus
from common.messages import State  # not strictly needed but fine to keep
from common.config import TAXI_PORTS, ALL_BUS_PORTS, BUILDINGS, GRID_W, GRID_H

# Precompute building cells as a set for fast lookup
BUILDING_CELLS = set(BUILDINGS)

BID_WINDOW = 0.5  # seconds


class TaxiNode:
    def __init__(self, taxi_id: str, start_pos=(0, 0)):
        self.id = taxi_id
        self.pos = list(start_pos)
        self.status = "idle"

        # ride_id -> best bid dict {taxi_id, cost, timestamp}
        self.best_bid = {}
        # ride_id -> deadline timestamp
        self.ride_deadline = {}
        # ride_id -> bool (has this ride been assigned?)
        self.ride_assigned = {}
        # ride_id -> {"pickup": [x,y], "dropoff": [x2,y2]}
        self.rides = {}

        self.current_ride_id = None

        listen_port = TAXI_PORTS[self.id]

        # This taxi listens on its own port, and broadcasts to all taxis + visualizer.
        self.bus = UdpNodeBus(
            listen_port=listen_port,
            peer_ports=ALL_BUS_PORTS,
            on_message=self._on_datagram,
        )

    async def start(self):
        await self.bus.start()
        print(f"[{self.id}] taxi node started")
        asyncio.create_task(self._ride_timeout_task())
        asyncio.create_task(self._state_broadcast_task())
        await asyncio.Future()  # run forever

    # --- networking helpers ---

    def _broadcast(self, msg_dict):
        raw = json.dumps(msg_dict).encode("utf-8")
        self.bus.broadcast(raw)

    def _on_datagram(self, data: bytes, addr):
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            return

        t = msg.get("type")
        if t == "NEW_RIDE":
            self._handle_new_ride(msg)
        elif t == "BID":
            self._handle_bid(msg)
        elif t == "ACCEPT":
            self._handle_accept(msg)
        # STATE is for visualizer; taxis ignore it

    # ---------- handlers ----------

    def _handle_new_ride(self, msg):
        ride_id = msg["ride_id"]

         # Only bid when truly free:
        # - status must be idle
        # - and we must not already have a current_ride_id
        if self.status != "idle" or self.current_ride_id is not None:
            print(f"[{self.id}] busy (status={self.status}, ride={self.current_ride_id}), ignoring NEW_RIDE {ride_id}")
            return

        if self.ride_assigned.get(ride_id):
            return

        pickup = msg["pickup"]
        dropoff = msg["dropoff"]

        # Remember where this ride starts/ends
        self.rides[ride_id] = {
            "pickup": pickup,
            "dropoff": dropoff,
        }

        # Compute cost as shortest path length to pickup, avoiding buildings
        path = self._find_path(self.pos, pickup)
        if path is None:
            # Unreachable pickup: do not bid on this ride
            print(f"[{self.id}] pickup for {ride_id} unreachable from {self.pos}, not bidding")
            return

        my_cost = len(path) - 1  # number of steps
        now_ts = time.time()

        self.best_bid[ride_id] = {
            "taxi_id": self.id,
            "cost": my_cost,
            "timestamp": now_ts,
        }
        self.ride_deadline[ride_id] = now_ts + BID_WINDOW
        self.ride_assigned.setdefault(ride_id, False)

        bid_msg = {
            "type": "BID",
            "ride_id": ride_id,
            "taxi_id": self.id,
            "cost": my_cost,
            "timestamp": now_ts,
        }
        self._broadcast(bid_msg)
        print(f"[{self.id}] NEW_RIDE {ride_id}, cost={my_cost}")


    def _handle_bid(self, msg):
        ride_id = msg["ride_id"]
        new = (msg["taxi_id"], msg["cost"], msg["timestamp"])
        current = self.best_bid.get(ride_id)

        if current is None or self._is_better(
            new, (current["taxi_id"], current["cost"], current["timestamp"])
        ):
            self.best_bid[ride_id] = {
                "taxi_id": msg["taxi_id"],
                "cost": msg["cost"],
                "timestamp": msg["timestamp"],
            }
            # gossip better bid
            self._broadcast(msg)
            print(f"[{self.id}] updated best bid for {ride_id} -> {msg}")

    
    def _handle_accept(self, msg):
        ride_id = msg["ride_id"]
        winner = msg["taxi_id"]
        self.ride_assigned[ride_id] = True

        if winner != self.id:
            print(f"[{self.id}] lost ride {ride_id} to {winner}")
            return

        # winner == self.id
        # If we already have a different active ride, ignore this ACCEPT
        if self.current_ride_id is not None and self.current_ride_id != ride_id:
            print(
                f"[{self.id}] ignoring ACCEPT for {ride_id}; "
                f"already on ride {self.current_ride_id}"
            )
            return

        # If we didn't mark current_ride_id yet (e.g., another taxi initiated ACCEPT),
        # set it now.
        if self.current_ride_id is None:
            self.current_ride_id = ride_id

        print(f"[{self.id}] WON ride {ride_id}")
        # Start full ride (pickup -> dropoff)
        asyncio.create_task(self._serve_ride(ride_id))



    # ---------- periodic tasks ----------

    async def _ride_timeout_task(self):
        while True:
            now_ts = time.time()

            # If we already have an active ride, do not self-accept anything
            if self.current_ride_id is not None:
                await asyncio.sleep(0.1)
                continue

            for ride_id, deadline in list(self.ride_deadline.items()):
                # If we picked a ride in this iteration, stop looking at others
                if self.current_ride_id is not None:
                    break

                if not self.ride_assigned.get(ride_id, False) and now_ts >= deadline:
                    best = self.best_bid.get(ride_id)
                    if best and best["taxi_id"] == self.id:
                        # Commit to THIS ride only
                        self.current_ride_id = ride_id
                        # Pre-mark as non-idle so we won't bid on new rides
                        if self.status == "idle":
                            self.status = "to_pickup"

                        acc_msg = {
                            "type": "ACCEPT",
                            "ride_id": ride_id,
                            "taxi_id": self.id,
                            "timestamp": now_ts,
                        }
                        self._broadcast(acc_msg)
                        print(f"[{self.id}] self-accept ride {ride_id}")
                        self.ride_assigned[ride_id] = True

            await asyncio.sleep(0.1)


    async def _state_broadcast_task(self):
        while True:
            msg_dict = {
                "type": "STATE",
                "taxi_id": self.id,
                "pos": self.pos,
                "status": self.status,
            }

            # If we are actively serving a ride, include its pickup and dropoff
            ride_id = self.current_ride_id
            if ride_id and ride_id in self.rides:
                ride = self.rides[ride_id]
                msg_dict["ride_id"] = ride_id
                msg_dict["pickup"] = ride["pickup"]
                msg_dict["dropoff"] = ride["dropoff"]

            msg = json.dumps(msg_dict)
            self.bus.broadcast(msg.encode("utf-8"))
            await asyncio.sleep(0.1)



    async def _move_to(self, target):
        """
        Move one grid step at a time toward target (x, y),
        following a BFS shortest path that avoids BUILDING_CELLS.
        """
        # Compute a path from current position to target
        start = (self.pos[0], self.pos[1])
        path = self._find_path(start, target)

        if not path or len(path) <= 1:
            print(f"[{self.id}] No path from {start} to {target} (blocked?)")
            return

        # Follow the path, skipping the first cell (it's our current position)
        for (nx, ny) in path[1:]:
            self.pos[0] = int(nx)
            self.pos[1] = int(ny)
            await asyncio.sleep(0.2)



    
    async def _serve_ride(self, ride_id: str):
        """
        Perform a full ride:
        - move from current position to pickup
        - then from pickup to dropoff
        """
        ride = self.rides.get(ride_id)
        if not ride:
            return

        pickup = ride["pickup"]
        dropoff = ride["dropoff"]

        # Mark this ride as active
        self.current_ride_id = ride_id

        # Leg 1: go to pickup
        self.status = "to_pickup"
        await self._move_to(pickup)

        # (optional) simulate pickup dwell time
        await asyncio.sleep(0.5)

        # Leg 2: go to dropoff
        self.status = "to_dropoff"
        await self._move_to(dropoff)

        # Done
        self.status = "idle"
        self.current_ride_id = None

        # Send RIDE_DONE to indicate completion
        done_msg = {
            "type": "RIDE_DONE",
            "ride_id": ride_id,
            "taxi_id": self.id,
            "timestamp": time.time(),
        }
        self._broadcast(done_msg)
        print(f"[{self.id}] completed ride {ride_id}")




        # ---------- pathfinding (BFS) ----------

    def _in_bounds(self, x: int, y: int) -> bool:
        return 0 <= x < GRID_W and 0 <= y < GRID_H

    def _is_blocked(self, x: int, y: int) -> bool:
        return (x, y) in BUILDING_CELLS

    def _find_path(self, start, goal):
        """
        Find a shortest path from start -> goal on the grid using BFS,
        avoiding BUILDING_CELLS. Returns a list of (x, y) positions
        including both start and goal, or None if no path exists.
        """
        sx, sy = int(start[0]), int(start[1])
        gx, gy = int(goal[0]), int(goal[1])

        # If start or goal is outside grid or inside a building, fail
        if not self._in_bounds(sx, sy) or not self._in_bounds(gx, gy):
            return None
        if self._is_blocked(sx, sy) or self._is_blocked(gx, gy):
            return None

        from collections import deque

        start_cell = (sx, sy)
        goal_cell = (gx, gy)

        queue = deque([start_cell])
        parent = {start_cell: None}  # cell -> previous cell in path

        # 4-directional moves
        directions = [(1, 0), (-1, 0), (0, 1), (0, -1)]

        found = False
        while queue:
            x, y = queue.popleft()
            if (x, y) == goal_cell:
                found = True
                break

            for dx, dy in directions:
                nx, ny = x + dx, y + dy
                if not self._in_bounds(nx, ny):
                    continue
                if self._is_blocked(nx, ny):
                    continue

                next_cell = (nx, ny)
                if next_cell not in parent:  # not visited yet
                    parent[next_cell] = (x, y)
                    queue.append(next_cell)

        if not found:
            return None

        # Reconstruct path from goal back to start
        path = []
        cur = goal_cell
        while cur is not None:
            path.append(cur)
            cur = parent[cur]
        path.reverse()  # from start to goal

        return path





    # ---------- helpers ----------

    @staticmethod
    def _manhattan(a, b):
        return abs(a[0] - b[0]) + abs(a[1] - b[1])

    @staticmethod
    def _is_better(new, old):
        # (cost, timestamp, taxi_id) lexicographic order
        return (new[1], new[2], new[0]) < (old[1], old[2], old[0])


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python taxi_node.py TAXI_ID")
        sys.exit(1)

    taxi_id = sys.argv[1]
    node = TaxiNode(taxi_id)
    asyncio.run(node.start())
