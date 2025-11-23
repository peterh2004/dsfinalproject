# --- Grid configuration ---
GRID_W = 16
GRID_H = 16

# --- Static obstacles / buildings ---
# Each tuple is a (x, y) cell that is blocked.
BUILDINGS = [
    # Vertical apartment block (left side)
    (2, 2), (2, 3), (2, 4), (2, 5),
    (2, 7), (2, 8), (2, 9),

    # Small houses cluster (top-right)
    (11, 1), (12, 1),
    (11, 2), (12, 2),

    # Downtown block (middle)
    (7, 6), (8, 6), (9, 6),
    (7, 7),           (9, 7),
    (7, 8), (8, 8), (9, 8),

    # Suburb row (bottom-left)
    (1, 12), (2, 12), (3, 12),
    (1, 13),          (3, 13),

    # Another cluster (bottom-right)
    (11, 11), (12, 11),
    (11, 12), (12, 12),
    (13, 13),

    # Lone house / obstacle or two for interest
    (5, 3),
    (10, 9),
]

# --- Visualizer configuration ---
VISUALIZER_PORT = 9999

# --- Ride generator / manager port ---
GEN_PORT = 10000

# --- Taxi node ports ---
TAXI_PORTS = {
    "T1": 10001,
    "T2": 10002,
    "T3": 10003,
    "T4": 10004,
    # add more here if you want: "T5": 10005, etc.
}

# Convenience: all taxi ports in one list
ALL_TAXI_PORTS = list(TAXI_PORTS.values())

# All ports that taxis broadcast to:
#   - all taxi ports
#   - the visualizer
#   - the ride generator / manager
#
# Broadcasting to your own port is fine; you just receive your own messages.
ALL_BUS_PORTS = ALL_TAXI_PORTS + [VISUALIZER_PORT, GEN_PORT]

# Debug
if __name__ == "__main__":
    print("TAXI_PORTS:", TAXI_PORTS)
    print("ALL_TAXI_PORTS:", ALL_TAXI_PORTS)
    print("VISUALIZER_PORT:", VISUALIZER_PORT)
    print("GEN_PORT:", GEN_PORT)
    print("ALL_BUS_PORTS:", ALL_BUS_PORTS)
    print("BUILDINGS:", BUILDINGS)
