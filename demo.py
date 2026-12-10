from contextlib import contextmanager
import json
import socket
from threading import Thread

from clock import Server


@contextmanager
def session():
    with Server(0, ['probe', 'reference']) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            with socket.create_connection(server.server_address, timeout=3) as sock, sock.makefile('rwb') as stream:
                def send(op, device='probe', **payload):
                    stream.write(json.dumps({'op': op, 'device': device, **payload}).encode() + b'\n')
                    stream.flush()
                    return json.loads(stream.readline())
                yield send
        finally:
            server.shutdown()
            thread.join()


def main():
    with session() as send:
        assert send('capture', tick=100) == {'time': 100, 'generation': 0}
        skipped = send('reload', expected=0, anchors=[[100, 80], [120, 101]])
        assert 'last confirmed timestamp' in skipped['error']
        assert send('reload', expected=0, anchors=[[100, 100], [120, 125]]) == {'generation': 1}
        assert send('capture', tick=108) == {'time': 110, 'generation': 1}
        assert send('capture', device='reference', tick=108) == {'time': 108, 'generation': 0}
        print('Original TCP session: confirmed 100, rejected backward update, mapped tick 108 to 110 at generation 1')


if __name__ == '__main__':
    main()
