"""Hot calibration of capture timestamps on existing TCP sessions."""

import argparse
import json
import socketserver
from dataclasses import dataclass
from fractions import Fraction
from threading import Lock

LIMIT = 1 << 50


def coordinate(value):
    if type(value) is not int or not 0 <= value < LIMIT:
        raise ValueError('invalid clock coordinate')
    return value


@dataclass
class Clock:
    rate: Fraction = Fraction(1)
    offset: Fraction = Fraction(0)
    generation: int = 0
    last_tick: int = -1
    last_time: int = -1

    def capture(self, tick):
        tick = coordinate(tick)
        if tick <= self.last_tick:
            raise ValueError('device tick did not advance')
        time = int(self.rate * tick + self.offset)
        if not self.last_time < time < LIMIT:
            raise ValueError('canonical time did not advance or exceeds limit')
        self.last_tick, self.last_time = tick, time
        return {'time': time, 'generation': self.generation}

    def reload(self, expected, anchors):
        if type(expected) is not int or expected != self.generation:
            raise ValueError('stale calibration generation')
        if not isinstance(anchors, list) or len(anchors) != 2 or any(
                not isinstance(row, list) or len(row) != 2 for row in anchors):
            raise ValueError('expected two [device_tick, canonical_time] anchors')
        (a, x), (b, y) = [tuple(map(coordinate, row)) for row in anchors]
        if b <= a or y <= x:
            raise ValueError('anchors must advance')
        rate = Fraction(y - x, b - a)
        if not Fraction(1, 2) <= rate <= 2:
            raise ValueError('clock rate outside supported bounds')
        offset = x - rate * a
        if not self.last_time < int(rate * (self.last_tick + 1) + offset) < LIMIT:
            raise ValueError('new calibration would cross the last confirmed timestamp')
        self.rate, self.offset = rate, offset
        self.generation += 1
        return {'generation': self.generation}


class Registry:
    def __init__(self, devices):
        self.clocks = {name: Clock() for name in devices}
        self.lock = Lock()

    def apply(self, message):
        if not isinstance(message, dict):
            raise ValueError('expected request object')
        device = message.get('device')
        if not isinstance(device, str) or device not in self.clocks:
            raise ValueError('unknown device')
        with self.lock:
            clock = self.clocks[device]
            if message.get('op') == 'capture':
                return clock.capture(message.get('tick'))
            if message.get('op') == 'reload':
                return clock.reload(message.get('expected'), message.get('anchors'))
            raise ValueError('unknown operation')


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(2049):
            if len(line) > 2048 or not line.endswith(b'\n'):
                self.reply({'error': 'invalid request size'})
                break
            try:
                result = self.server.registry.apply(json.loads(line))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, devices):
        self.registry = Registry(devices)
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('devices', nargs='+')
    args = parser.parse_args()
    with Server(args.port, args.devices) as server:
        server.serve_forever()
