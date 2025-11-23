# common/udp_bus.py
import asyncio
import socket
from typing import Callable, List, Optional, Tuple


class UdpNodeBus:
    def __init__(
        self,
        listen_port: Optional[int],
        peer_ports: List[int],
        on_message: Callable[[bytes, Tuple[str, int]], None],
    ):
        """
        listen_port: UDP port this node listens on (or None for send-only).
        peer_ports: list of UDP ports to send to when broadcasting.
        on_message: callback(data: bytes, addr: (ip, port)) for received datagrams.
        """
        self.listen_port = listen_port
        self.peer_ports = peer_ports
        self.on_message = on_message

        self.sock: Optional[socket.socket] = None
        self.transport: Optional[asyncio.DatagramTransport] = None

    async def start(self):
        loop = asyncio.get_running_loop()

        # Socket for sending
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        # Optional socket for receiving
        if self.listen_port is not None:
            recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            recv_sock.bind(("127.0.0.1", self.listen_port))
            print(f"[UdpNodeBus] listening on 127.0.0.1:{self.listen_port}")

            transport, _ = await loop.create_datagram_endpoint(
                lambda: _UdpProtocol(self.on_message),
                sock=recv_sock,
            )
            self.transport = transport

    def broadcast(self, data: bytes):
        """
        Send data to all peer ports on localhost.
        """
        if self.sock is None:
            raise RuntimeError("UdpNodeBus not started: sock is None")

        for port in self.peer_ports:
            self.sock.sendto(data, ("127.0.0.1", port))

    def send_to(self, data: bytes, port: int):
        """
        Send data to a specific UDP port on localhost.
        """
        if self.sock is None:
            raise RuntimeError("UdpNodeBus not started: sock is None")
        self.sock.sendto(data, ("127.0.0.1", port))


class _UdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, on_message: Callable[[bytes, Tuple[str, int]], None]):
        self.on_message = on_message

    def datagram_received(self, data: bytes, addr: Tuple[str, int]):
        self.on_message(data, addr)
