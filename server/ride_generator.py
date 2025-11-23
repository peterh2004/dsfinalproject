# server/ride_generator.py
import asyncio
import json
import random
import time

from common.udp_bus import UdpNodeBus
from common.config import ALL_TAXI_PORTS, GEN_PORT, GRID_W, GRID_H, BUILDINGS

# Precompute building and free cells
BUILDING_CELLS = set(BUILDINGS)
FREE_CELLS = [
    (x, y)
    for x in range(GRID_W)
    for y in range(GRID_H)
    if (x, y) not in BUILDING_CELLS
]

if not FREE_CELLS:
    raise RuntimeError("No free cells available: all tiles are buildings!")




# How long we wait for an ACCEPT after a NEW_RIDE broadcast
ACCEPT_TIMEOUT = 3.0  # seconds

# How many times we re-broadcast a ride if no one accepts
MAX_RETRIES = 2       # 0 = never retry, 1 = one extra broadcast, etc.

# How long we wait without STATE from a taxi before considering it dead
TAXI_DEAD_TIMEOUT = 5.0  # seconds


class RideGenerator:
    """
    Ride generator + ride lifecycle tracker + basic failure handling.

    - Periodically emits NEW_RIDE messages to all taxi ports.
    - Listens on GEN_PORT for ACCEPT, RIDE_DONE, and STATE broadcasts.
    - Maintains an in-memory table of rides and their lifecycle state.
    - Proactively re-broadcasts rides that remain pending (no ACCEPT).
    - Detects taxi failures via STATE heartbeat timeouts and reissues
      rides in progress from the appropriate pickup location.
    """

    def __init__(self, rate_sec: float = 5.0):
        self.rate_sec = rate_sec

        # This UdpNodeBus both listens (on GEN_PORT) and broadcasts (to taxis)
        self.bus = UdpNodeBus(
            listen_port=GEN_PORT,
            peer_ports=ALL_TAXI_PORTS,
            on_message=self._on_datagram,
        )

        # ride_id -> dict with lifecycle info
        self.rides = {}

        # taxi_id -> last known state:
        # {
        #   "last_seen": float timestamp,
        #   "status": str,
        #   "pos": [x, y],
        #   "current_ride_id": str | None,
        #   "dead": bool
        # }
        self.taxi_states = {}

    async def start(self):
        await self.bus.start()
        print(
            f"[GEN] ride generator listening on {GEN_PORT} "
            f"and broadcasting NEW_RIDE to {ALL_TAXI_PORTS}"
        )

        # Background tasks:
        asyncio.create_task(self._ride_emit_task())
        asyncio.create_task(self._ride_lifecycle_logger_task())
        asyncio.create_task(self._ride_reissue_task())
        asyncio.create_task(self._taxi_failure_task())

        # Keep running forever
        await asyncio.Future()

    # ------------------------------------------------------------------
    # Incoming messages: ACCEPT / RIDE_DONE / STATE
    # ------------------------------------------------------------------
    def _on_datagram(self, data: bytes, addr):
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            return

        mtype = msg.get("type")
        if mtype == "ACCEPT":
            self._handle_accept(msg)
        elif mtype == "RIDE_DONE":
            self._handle_ride_done(msg)
        elif mtype == "STATE":
            self._handle_state(msg)
        # We ignore BID / NEW_RIDE here

    def _handle_accept(self, msg: dict):
        ride_id = msg.get("ride_id")
        taxi_id = msg.get("taxi_id")

        if ride_id not in self.rides:
            # Could be a ride from before this generator started
            print(f"[GEN] ACCEPT for unknown ride {ride_id} from {taxi_id}")
            return

        ride = self.rides[ride_id]
        # Don't clobber a completed or failed ride
        if ride["status"] in ("completed", "failed_no_taxi", "failed_taxi_crash"):
            return

        ride["status"] = "assigned"
        ride["assigned_to"] = taxi_id
        ride["accepted_at"] = time.time()
        print(f"[GEN] ride {ride_id} assigned to {taxi_id}")

    def _handle_ride_done(self, msg: dict):
        ride_id = msg.get("ride_id")
        taxi_id = msg.get("taxi_id")

        if ride_id not in self.rides:
            print(f"[GEN] RIDE_DONE for unknown ride {ride_id} from {taxi_id}")
            return

        ride = self.rides[ride_id]
        ride["status"] = "completed"
        ride["completed_at"] = time.time()
        print(f"[GEN] ride {ride_id} completed by {taxi_id}")

    def _handle_state(self, msg: dict):
        taxi_id = msg.get("taxi_id")
        if not taxi_id:
            return

        pos = msg.get("pos")
        status = msg.get("status", "unknown")
        current_ride_id = msg.get("ride_id")  # may be None if idle

        state = self.taxi_states.get(taxi_id)
        now = time.time()

        if state is None:
            state = {
                "last_seen": now,
                "status": status,
                "pos": pos,
                "current_ride_id": current_ride_id,
                "dead": False,
            }
            self.taxi_states[taxi_id] = state
        else:
            state["last_seen"] = now
            state["status"] = status
            state["pos"] = pos
            state["current_ride_id"] = current_ride_id
            # If we see new STATE, taxi is not dead anymore (in case of restart)
            state["dead"] = False

    # ------------------------------------------------------------------
    # Outgoing: periodic NEW_RIDE generation
    # ------------------------------------------------------------------
    async def _ride_emit_task(self):
        ride_counter = 0
        while True:
            # random pickup / dropoff on FREE (non-building) tiles
            pickup_cell = random.choice(FREE_CELLS)
            dropoff_cell = random.choice(FREE_CELLS)
            while dropoff_cell == pickup_cell:
                dropoff_cell = random.choice(FREE_CELLS)

            # (optional) avoid pickup == dropoff; uncomment if you want
            # while dropoff_cell == pickup_cell:
            #     dropoff_cell = random.choice(FREE_CELLS)

            pickup = [pickup_cell[0], pickup_cell[1]]
            dropoff = [dropoff_cell[0], dropoff_cell[1]]

            ride_id = f"R{ride_counter}"
            now = time.time()

            # Track lifecycle for this ride
            self.rides[ride_id] = {
                "ride_id": ride_id,
                "pickup": pickup,
                "dropoff": dropoff,
                "status": "pending",      # pending -> assigned -> completed / failed_*
                "created_at": now,
                "last_broadcast_at": now, # for ACCEPT timeout calculations
                "assigned_to": None,
                "accepted_at": None,
                "completed_at": None,
                "retries": 0,             # how many extra broadcasts we've done
                "failure_reason": None,   # optional info for failures
            }

            msg = {
                "type": "NEW_RIDE",
                "ride_id": ride_id,
                "pickup": pickup,
                "dropoff": dropoff,
                "timestamp": now,
                "retry": 0,
            }
            self.bus.broadcast(json.dumps(msg).encode("utf-8"))
            print(f"[GEN] emitted {ride_id} {pickup}->{dropoff}")
            ride_counter += 1

            await asyncio.sleep(self.rate_sec)

    # ------------------------------------------------------------------
    # Reliability: re-issue rides that remain pending (no ACCEPT)
    # ------------------------------------------------------------------
    async def _ride_reissue_task(self):
        while True:
            now = time.time()
            for ride_id, ride in list(self.rides.items()):
                if ride["status"] != "pending":
                    continue

                # How long since we last told taxis about this ride?
                elapsed = now - ride["last_broadcast_at"]

                if elapsed < ACCEPT_TIMEOUT:
                    continue  # still waiting for bids/accepts

                if ride["retries"] < MAX_RETRIES:
                    # Re-broadcast this ride as a NEW_RIDE
                    ride["retries"] += 1
                    ride["last_broadcast_at"] = now

                    msg = {
                        "type": "NEW_RIDE",
                        "ride_id": ride_id,
                        "pickup": ride["pickup"],
                        "dropoff": ride["dropoff"],
                        "timestamp": now,
                        "retry": ride["retries"],
                    }
                    self.bus.broadcast(json.dumps(msg).encode("utf-8"))
                    print(
                        f"[GEN] reissued {ride_id} "
                        f"(retry {ride['retries']}/{MAX_RETRIES}) "
                        f"{ride['pickup']}->{ride['dropoff']}"
                    )
                else:
                    # Give up on this ride; no taxi accepted it after retries
                    ride["status"] = "failed_no_taxi"
                    ride["failure_reason"] = "no_taxi_accepted"
                    print(
                        f"[GEN] ride {ride_id} FAILED: "
                        f"no taxi accepted after {MAX_RETRIES} retries"
                    )

            await asyncio.sleep(1.0)

    # ------------------------------------------------------------------
    # Fault tolerance: detect dead taxis and reissue their rides
    # ------------------------------------------------------------------
    async def _taxi_failure_task(self):
        while True:
            now = time.time()
            for taxi_id, state in list(self.taxi_states.items()):
                last_seen = state["last_seen"]
                if state["dead"]:
                    # Already handled this failure
                    continue

                if now - last_seen > TAXI_DEAD_TIMEOUT:
                    state["dead"] = True
                    print(f"[GEN] TAXI {taxi_id} considered DEAD (no STATE for {TAXI_DEAD_TIMEOUT}s)")
                    self._handle_taxi_death(taxi_id, state)

            await asyncio.sleep(1.0)

    def _handle_taxi_death(self, taxi_id: str, state: dict):
        """
        Handle the death of a taxi:
        - If it had an active ride, decide where to reissue from:
          * to_pickup  -> original pickup (passenger still waiting)
          * to_dropoff -> breakdown location (passenger in taxi)
        - Re-broadcast the ride as a NEW_RIDE if we still have retries left.
        """
        ride_id = state.get("current_ride_id")
        last_status = state.get("status")
        last_pos = state.get("pos")

        if not ride_id:
            print(f"[GEN] TAXI {taxi_id} died with no active ride.")
            return

        if ride_id not in self.rides:
            print(f"[GEN] TAXI {taxi_id} died; unknown ride {ride_id}.")
            return

        ride = self.rides[ride_id]

        # If ride already in a terminal state, nothing to do
        if ride["status"] in ("completed", "failed_no_taxi", "failed_taxi_crash"):
            print(
                f"[GEN] TAXI {taxi_id} died on ride {ride_id}, "
                f"but ride already in terminal state ({ride['status']})."
            )
            return

        # Decide new pickup point:
        # - If taxi was heading to dropoff, passenger is with the taxi -> pickup at breakdown site
        # - Otherwise (to_pickup / unknown), passenger is still at original pickup.
        if last_status == "to_dropoff" and isinstance(last_pos, (list, tuple)) and len(last_pos) == 2:
            new_pickup = [int(last_pos[0]), int(last_pos[1])]
            reason = "reissue_breakdown"
        else:
            new_pickup = ride["pickup"]
            reason = "reissue_no_pickup"

        now = time.time()

        if ride["retries"] < MAX_RETRIES:
            ride["retries"] += 1
            ride["status"] = "pending"
            ride["assigned_to"] = None
            ride["last_broadcast_at"] = now
            ride["failure_reason"] = f"taxi_crash_{taxi_id}"
            # Update pickup to breakdown site if applicable, since passenger moved
            ride["pickup"] = new_pickup

            msg = {
                "type": "NEW_RIDE",
                "ride_id": ride_id,
                "pickup": new_pickup,
                "dropoff": ride["dropoff"],
                "timestamp": now,
                "retry": ride["retries"],
                "reason": reason,
                "prev_taxi": taxi_id,
            }
            self.bus.broadcast(json.dumps(msg).encode("utf-8"))
            print(
                f"[GEN] reissued {ride_id} after TAXI {taxi_id} crash "
                f"(status was {last_status}, reason={reason}, "
                f"retry {ride['retries']}/{MAX_RETRIES}) "
                f"{new_pickup}->{ride['dropoff']}"
            )
        else:
            # No retries left for this ride -> mark permanent failure
            ride["status"] = "failed_taxi_crash"
            ride["failure_reason"] = f"taxi_crash_{taxi_id}_no_retries"
            print(
                f"[GEN] ride {ride_id} FAILED due to TAXI {taxi_id} crash; "
                f"no retries left (MAX_RETRIES={MAX_RETRIES})"
            )

    # ------------------------------------------------------------------
    # Optional: periodic summary for debugging / report
    # ------------------------------------------------------------------
    async def _ride_lifecycle_logger_task(self):
        while True:
            total = len(self.rides)
            if total:
                pending = sum(
                    1 for r in self.rides.values() if r["status"] == "pending"
                )
                assigned = sum(
                    1 for r in self.rides.values() if r["status"] == "assigned"
                )
                completed = sum(
                    1 for r in self.rides.values() if r["status"] == "completed"
                )
                failed_no_taxi = sum(
                    1 for r in self.rides.values() if r["status"] == "failed_no_taxi"
                )
                failed_taxi_crash = sum(
                    1 for r in self.rides.values() if r["status"] == "failed_taxi_crash"
                )
                print(
                    f"[GEN] rides: total={total}, "
                    f"pending={pending}, assigned={assigned}, "
                    f"completed={completed}, "
                    f"failed_no_taxi={failed_no_taxi}, "
                    f"failed_taxi_crash={failed_taxi_crash}"
                )
            await asyncio.sleep(10.0)


if __name__ == "__main__":
    gen = RideGenerator(rate_sec=2.0)
    asyncio.run(gen.start())
