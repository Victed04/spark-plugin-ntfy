import json
import threading
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import ntfy_server as n


class Fake(BaseHTTPRequestHandler):
    store, blocked = {}, False

    def log_message(self, *a):
        pass

    def do_POST(self):
        if Fake.blocked:
            self.send_response(403); self.end_headers(); return
        msg = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        mid = uuid.uuid4().hex[:8]
        Fake.store.setdefault(msg['topic'], []).append(dict(msg, id=mid))
        self.send_response(200); self.end_headers(); self.wfile.write(json.dumps({'id': mid}).encode())

    def do_GET(self):
        body = '\n'.join(json.dumps(m) for m in Fake.store.get(self.path.split('/')[1], [])).encode()
        self.send_response(200); self.end_headers(); self.wfile.write(body)


@pytest.fixture
def srv():
    s = HTTPServer(('127.0.0.1', 0), Fake)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    Fake.store, Fake.blocked = {}, False
    yield 'http://127.0.0.1:%d' % s.server_port
    s.shutdown()


def test_publish_and_receipt(srv):
    conf = {'url': srv, 'public': srv, 'token': ''}
    mid = n.publish(conf, 't1', 'Title', 'Body', 'https://x/y', 'alarm')
    assert Fake.store['t1'][0]['priority'] == 5 and Fake.store['t1'][0]['click'] == 'https://x/y'
    assert n.has_message(conf, 't1', mid) and not n.has_message(conf, 't1', 'nope')
    n.publish(conf, 't1', 'Q', '', '', 'quiet')
    assert Fake.store['t1'][1]['priority'] == 2


def test_blocked_topic_raises(srv):
    Fake.blocked = True
    with pytest.raises(Exception):
        n.publish({'url': srv, 'public': srv, 'token': ''}, 't', 'x', '', '', 'alarm')


def test_qr():
    assert n.qr_svg('https://x/y').startswith('<svg') or n.qr_svg('https://x/y') == ''
