import asyncio
import json
import time

import pygame

from common.udp_bus import UdpNodeBus
from common.config import VISUALIZER_PORT, BUILDINGS, GRID_W, GRID_H


GRID_SIZE = GRID_W          # match grid size from config
WINDOW_SIZE = 800
CELL_SIZE = WINDOW_SIZE // GRID_SIZE

STATUS_COLORS = {
    "idle":      (150, 150, 150),  # grey
    "to_pickup": (50, 200, 50),    # green
    "to_dropoff": (80, 120, 255),   # blue
}

# How long without STATE before we consider a taxi "dead" (visual only)
TAXI_DEAD_TIMEOUT = 5.0  # seconds


class Visualizer:
    def __init__(self):
        # taxi_id -> {
        #   "pos": [x, y],
        #   "status": str,
        #   "ride_id": ...,
        #   "pickup": [x, y] | None,
        #   "dropoff": [x, y] | None,
        #   "last_seen": float,
        #   "dead": bool,
        # }
        self.taxi_states = {}

        # Visualizer is receive-only: listens on VISUALIZER_PORT
        self.bus = UdpNodeBus(
            listen_port=VISUALIZER_PORT,
            peer_ports=[],
            on_message=self._on_datagram,
        )

        # --- Pygame setup ---
        pygame.init()
        self.screen = pygame.display.set_mode((WINDOW_SIZE, WINDOW_SIZE))
        pygame.display.set_caption("Distributed Taxi Fleet")
        self.clock = pygame.time.Clock()
        self.font = pygame.font.SysFont("Arial", 18)
        self.small_font = pygame.font.SysFont("Arial", 14, bold=True)


         # --- Load building sprite ---
        try:
            raw_img = pygame.image.load("assets/building.png").convert_alpha()
            self.building_img = pygame.transform.smoothscale(
                raw_img, (CELL_SIZE, CELL_SIZE)
            )
        except Exception as e:
            print(f"[VIS] WARNING: could not load building.png, using fallback: {e}")
            self.building_img = None





    async def start(self):
        await self.bus.start()
        print(f"[VIS] visualizer listening on port {VISUALIZER_PORT}")
        await self._main_loop()

    # -------------------------------------------------
    # UDP STATE handler
    # -------------------------------------------------
    def _on_datagram(self, data: bytes, addr):
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            return

        if msg.get("type") != "STATE":
            return

        taxi_id = msg.get("taxi_id")
        pos = msg.get("pos", [0, 0])
        status = msg.get("status", "idle")

        if taxi_id is None:
            return

        now = time.time()
        self.taxi_states[taxi_id] = {
            "pos": pos,
            "status": status,
            "ride_id": msg.get("ride_id"),
            "pickup": msg.get("pickup"),
            "dropoff": msg.get("dropoff"),
            "last_seen": now,
            "dead": False,  # will be set True later if we stop hearing from it
        }

    # -------------------------------------------------
    # Main Pygame Loop
    # -------------------------------------------------
    async def _main_loop(self):
        running = True
        while running:
            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    running = False

            self._update_dead_taxis()
            self._render()
            pygame.display.flip()
            self.clock.tick(30)
            await asyncio.sleep(0)

        pygame.quit()

    def _update_dead_taxis(self):
        now = time.time()
        for taxi_id, state in self.taxi_states.items():
            last_seen = state.get("last_seen", 0)
            if now - last_seen > TAXI_DEAD_TIMEOUT:
                state["dead"] = True

    # -------------------------------------------------
    # Rendering
    # -------------------------------------------------
    def _render(self):
        # Clear screen
        self.screen.fill((5, 5, 5))

        # ------------------------------
        # Draw "road" background per cell
        # ------------------------------
        road1 = (30, 30, 30)   # dark asphalt
        road2 = (27, 27, 27)   # slightly darker for a subtle texture

        for y in range(GRID_SIZE):
            for x in range(GRID_SIZE):
                rect = pygame.Rect(
                    x * CELL_SIZE,
                    y * CELL_SIZE,
                    CELL_SIZE,
                    CELL_SIZE,
                )
                # checkerboard-ish variation so it looks textured
                color = road1 if (x + y) % 2 == 0 else road2
                pygame.draw.rect(self.screen, color, rect)

        # Grid lines on top of the road
        grid_color = (60, 60, 60)
        for i in range(GRID_SIZE + 1):
            pygame.draw.line(
                self.screen, grid_color,
                (i * CELL_SIZE, 0), (i * CELL_SIZE, WINDOW_SIZE)
            )
            pygame.draw.line(
                self.screen, grid_color,
                (0, i * CELL_SIZE), (WINDOW_SIZE, i * CELL_SIZE)
            )

        # Draw buildings, pickups/dropoffs, and taxis
        self._draw_buildings()
        self._draw_pickups_and_dropoffs()
        self._draw_taxis()




    def _draw_buildings(self):
        """
        Draw buildings using a sprite if available, otherwise fall back
        to the old rectangle-with-windows style.
        Building tiles have a grass-green patch under the house.
        """
        if self.building_img is not None:
            grass_color = (34, 139, 34)  # grass green

            for (bx, by) in BUILDINGS:
                if 0 <= bx < GRID_SIZE and 0 <= by < GRID_SIZE:
                    dest_rect = pygame.Rect(
                        bx * CELL_SIZE,
                        by * CELL_SIZE,
                        CELL_SIZE,
                        CELL_SIZE,
                    )

                    # Grass patch under the house
                    pygame.draw.rect(self.screen, grass_color, dest_rect)

                    # House image on top
                    self.screen.blit(self.building_img, dest_rect)
        else:
            # Fallback: stylized rectangles with windows
            base_color = (40, 40, 40)
            outline_color = (90, 90, 90)
            window_color = (200, 220, 255)

            for (bx, by) in BUILDINGS:
                if 0 <= bx < GRID_SIZE and 0 <= by < GRID_SIZE:
                    rect = pygame.Rect(
                        bx * CELL_SIZE,
                        by * CELL_SIZE,
                        CELL_SIZE,
                        CELL_SIZE,
                    )
                    pygame.draw.rect(self.screen, base_color, rect)
                    pygame.draw.rect(self.screen, outline_color, rect, 2)

                    padding = CELL_SIZE // 6
                    window_w = CELL_SIZE // 5
                    window_h = CELL_SIZE // 5
                    for wx in range(2):
                        for wy in range(2):
                            wx_pos = rect.x + padding + wx * (window_w + padding)
                            wy_pos = rect.y + padding + wy * (window_h + padding)
                            window_rect = pygame.Rect(wx_pos, wy_pos, window_w, window_h)
                            pygame.draw.rect(self.screen, window_color, window_rect)





    def _color_for_taxi(self, taxi_id, status, dead=False):
        """
        Decide a color to use for this taxi / its markers.
        If dead, override with a red-ish color.
        Otherwise, base on status with a slight per-taxi variation.
        """
        if dead:
            return (200, 50, 50)

        base = STATUS_COLORS.get(status, (200, 200, 200))

        # Slightly vary by taxi_id so multiple taxis are distinguishable
        # without losing the status meaning too much.
        hue_offset = (hash(taxi_id) % 40) - 20  # [-20, +19]
        r = max(0, min(255, base[0] + hue_offset))
        g = max(0, min(255, base[1]))
        b = max(0, min(255, base[2] - hue_offset // 2))
        return (r, g, b)



    def _draw_pickups_and_dropoffs(self):
        """
        Draw pickup and dropoff markers per taxi:

        - Pickup: small filled circle in taxi color with 'P' inside,
                  taxi_id label near the marker.
        - Dropoff: small square in taxi color with 'D' inside,
                   taxi_id label near the marker as well.
        """
        for taxi_id, state in self.taxi_states.items():
            pickup = state.get("pickup")
            dropoff = state.get("dropoff")
            status = state.get("status", "idle")
            dead = state.get("dead", False)

            if not isinstance(pickup, (list, tuple)) and not isinstance(dropoff, (list, tuple)):
                continue

            color = self._color_for_taxi(taxi_id, status, dead=dead)

            # ------- Pickup marker (circle with 'P') -------
            if isinstance(pickup, (list, tuple)) and len(pickup) == 2:
                px, py = int(pickup[0]), int(pickup[1])
                if 0 <= px < GRID_SIZE and 0 <= py < GRID_SIZE:
                    center = (
                        px * CELL_SIZE + CELL_SIZE // 2,
                        py * CELL_SIZE + CELL_SIZE // 2,
                    )
                    radius = CELL_SIZE // 6
                    # circle + outline
                    pygame.draw.circle(self.screen, color, center, radius)
                    pygame.draw.circle(self.screen, (0, 0, 0), center, radius, 2)

                    # 'P' inside the circle
                    p_label = self.small_font.render("P", True, (0, 0, 0))
                    p_pos = (
                        center[0] - p_label.get_width() // 2,
                        center[1] - p_label.get_height() // 2,
                    )
                    self.screen.blit(p_label, p_pos)

                    # taxi_id above the pickup
                    id_label = self.small_font.render(taxi_id, True, (255, 255, 255))
                    id_pos = (
                        center[0] - id_label.get_width() // 2,
                        center[1] - radius - id_label.get_height(),
                    )
                    self.screen.blit(id_label, id_pos)

            # ------- Dropoff marker (square with 'D' + taxi id) -------
            if isinstance(dropoff, (list, tuple)) and len(dropoff) == 2:
                dx, dy = int(dropoff[0]), int(dropoff[1])
                if 0 <= dx < GRID_SIZE and 0 <= dy < GRID_SIZE:
                    size = CELL_SIZE // 3
                    rect = pygame.Rect(
                        dx * CELL_SIZE + (CELL_SIZE - size) // 2,
                        dy * CELL_SIZE + (CELL_SIZE - size) // 2,
                        size,
                        size,
                    )
                    # square + outline
                    pygame.draw.rect(self.screen, color, rect)
                    pygame.draw.rect(self.screen, (0, 0, 0), rect, 2)

                    # 'D' inside the square
                    d_label = self.small_font.render("D", True, (0, 0, 0))
                    d_pos = (
                        rect.centerx - d_label.get_width() // 2,
                        rect.centery - d_label.get_height() // 2,
                    )
                    self.screen.blit(d_label, d_pos)

                    # taxi_id above the dropoff
                    id_label = self.small_font.render(taxi_id, True, (255, 255, 255))
                    id_pos = (
                        rect.centerx - id_label.get_width() // 2,
                        rect.top - id_label.get_height() - 2,
                    )
                    self.screen.blit(id_label, id_pos)



    def _draw_taxis(self):
        """
        Draw taxis as little car-like icons, with:
        - body (yellowish)
        - state-colored roof stripe / border
        - taxi_id text on top
        - if dead, greyed-out body with red X
        """
        for taxi_id, state in self.taxi_states.items():
            pos = state["pos"]
            status = state["status"]
            dead = state.get("dead", False)

            if not isinstance(pos, (list, tuple)) or len(pos) != 2:
                continue

            x, y = int(pos[0]), int(pos[1])
            if not (0 <= x < GRID_SIZE and 0 <= y < GRID_SIZE):
                continue

            cell_rect = pygame.Rect(
                x * CELL_SIZE,
                y * CELL_SIZE,
                CELL_SIZE,
                CELL_SIZE,
            )

            # Taxi colors
            accent_color = self._color_for_taxi(taxi_id, status, dead=dead)
            if dead:
                body_color = (80, 80, 80)
            else:
                body_color = (240, 210, 0)  # yellow cab

            # Outer border (accent, shows state / dead)
            border_rect = cell_rect.inflate(-4, -4)
            pygame.draw.rect(self.screen, accent_color, border_rect, border_radius=6)

            # Inner body
            body_rect = border_rect.inflate(-6, -6)
            pygame.draw.rect(self.screen, body_color, body_rect, border_radius=6)

            # Roof stripe (accent)
            roof_height = body_rect.height // 3
            roof_rect = pygame.Rect(
                body_rect.x + 4,
                body_rect.y + (body_rect.height - roof_height) // 2,
                body_rect.width - 8,
                roof_height,
            )
            pygame.draw.rect(self.screen, accent_color, roof_rect, border_radius=4)

            # If dead, draw an X across the car
            if dead:
                pygame.draw.line(self.screen, (255, 80, 80),
                                 body_rect.topleft, body_rect.bottomright, 3)
                pygame.draw.line(self.screen, (255, 80, 80),
                                 body_rect.topright, body_rect.bottomleft, 3)

            # Taxi label (T1, T2, etc.) centered above or on the car
            label = self.small_font.render(taxi_id, True, (0, 0, 0) if not dead else (255, 255, 255))
            label_pos = (
                body_rect.centerx - label.get_width() // 2,
                body_rect.centery - label.get_height() // 2,
            )
            self.screen.blit(label, label_pos)


if __name__ == "__main__":
    asyncio.run(Visualizer().start())
