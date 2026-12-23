"""ntfy transport of the SPARK push block: publish, delivery check by poll, one private topic per person."""
import json
import secrets
import urllib.request

from flask import jsonify

from spark_plugin import Plugin

plugin = Plugin(__name__)
TOPICS = 'topics'
TIMEOUT_S = 8


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def _open(req):
    return urllib.request.build_opener(_NoRedirect).open(req, timeout=TIMEOUT_S)


def _conf():
    s = plugin.settings
    return {'url': str(s.get('ntfy_url') or '').rstrip('/'), 'public': str(s.get('public_url') or s.get('ntfy_url') or '').rstrip('/'),
            'token': str(s.get('token') or '')}


def _headers(token):
    h = {'User-Agent': 'spark-ntfy'}
    if token:
        h['Authorization'] = 'Bearer ' + token
    return h


def _topic(user, create):
    rec = plugin.records(TOPICS).find({'user': user}, limit=1)['docs']
    if rec:
        return rec[0]['topic']
    if not create:
        return ''
    topic = 'spark-' + secrets.token_urlsafe(18).replace('-', 'x').replace('_', 'y')
    plugin.records(TOPICS).put({'user': user, 'topic': topic})
    return topic


def publish(conf, topic, title, body, link, priority):
    msg = {'topic': topic, 'title': title, 'message': body or title,
           'priority': 5 if priority == 'alarm' else 2, 'tags': ['rotating_light'] if priority == 'alarm' else []}
    if link:
        msg['click'] = link
    req = urllib.request.Request(conf['url'], data=json.dumps(msg).encode(), method='POST',
                                 headers=dict(_headers(conf['token']), **{'Content-Type': 'application/json'}))
    with _open(req) as r:
        mid = str(json.loads(r.read().decode() or '{}').get('id') or '')
    if not mid:
        raise RuntimeError('ntfy gave no message id')
    return mid


def has_message(conf, topic, mid):
    req = urllib.request.Request('%s/%s/json?poll=1&since=all' % (conf['url'], topic), headers=_headers(conf['token']))
    with _open(req) as r:
        for line in r.read().decode().splitlines():
            try:
                if json.loads(line).get('id') == mid:
                    return True
            except ValueError:
                continue
    return False


def qr_svg(text):
    try:
        import cv2
        m = cv2.QRCodeEncoder.create().encode(text)
    except Exception:  # noqa: BLE001 — the link is still shown
        return ''
    n = int(m.shape[0])
    cells = ''.join('M%d %dh1v1h-1z' % (x, y) for y in range(n) for x in range(n) if m[y, x] == 0)
    return ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" shape-rendering="crispEdges">'
            '<rect width="%d" height="%d" fill="#fff"/><path d="%s"/></svg>') % (n, n, n, n, cells)


@plugin.notify_channel('ntfy')
def send(message):
    conf = _conf()
    topic = _topic(message.get('user') or '', create=False)
    if not conf['url'] or not topic:
        return 'failed'
    mid = publish(conf, topic, str(message.get('title') or 'SPARK')[:120], str(message.get('body') or '')[:400],
                  str(message.get('link') or ''), 'alarm' if message.get('priority') == 'alarm' else 'quiet')
    return {'status': 'sent', 'id': mid}


@plugin.notify_receipt('ntfy')
def received(user, message_id):
    topic = _topic(user, create=False)
    return bool(topic and message_id and has_message(_conf(), topic, message_id))


@plugin.notify_subscribe('ntfy')
def subscribe(user, register, remove):
    if remove:
        for r in plugin.records(TOPICS).find({'user': user}, limit=5)['docs']:
            plugin.records(TOPICS).delete(r['id'])
        return {'registered': False}
    topic = _topic(user, create=register)
    if not topic:
        return {'registered': False}
    url = '%s/%s' % (_conf()['public'], topic)
    return {'registered': True, 'subscribe_url': url, 'qr_svg': qr_svg(url)}


@plugin.app.get('/health')
def health():
    return jsonify({'ok': True})


if __name__ == '__main__':
    plugin.run()
