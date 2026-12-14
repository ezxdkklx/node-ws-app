const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = process.env.UUID || '5c23fe08-ef9b-4aa6-b46b-4f4300359278';

// 节点列表：部署完成后把两个服务的公开域名填进来
const NODES = [
  { host: 'us-west-production-597134e3.up.railway.app', name: '美国加利福尼亚机房' },
  { host: 'singapore-production-1fea1b07.up.railway.app', name: '新加坡机房' },
];

function subscription() {
  const lines = NODES.filter((n) => !n.host.startsWith('REPLACE_')).map(
    (n) =>
      `vless://${UUID}@${n.host}:443?encryption=none&security=tls&type=ws&host=${n.host}&path=%2Fws#${encodeURIComponent(n.name)}`
  );
  return Buffer.from(lines.join('\n'), 'utf8').toString('base64');
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (url.pathname === '/sub') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(subscription());
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

function uuidToBuffer(uuid) {
  return Buffer.from(uuid.replace(/-/g, ''), 'hex');
}

wss.on('connection', (ws) => {
  let headerParsed = false;
  let remote = null;
  const pending = [];

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerParsed) {
      if (remote && remote.writable) remote.write(buf);
      else pending.push(buf);
      return;
    }
    // VLESS 请求头解析
    try {
      let offset = 0;
      const version = buf[offset++];
      const id = buf.subarray(offset, offset + 16);
      offset += 16;
      if (!id.equals(uuidToBuffer(UUID))) {
        ws.close();
        return;
      }
      const addonsLen = buf[offset++];
      offset += addonsLen;
      const command = buf[offset++];
      if (command !== 1) {
        // 只支持 TCP
        ws.close();
        return;
      }
      const port = buf.readUInt16BE(offset);
      offset += 2;
      const addrType = buf[offset++];
      let host;
      if (addrType === 1) {
        host = Array.from(buf.subarray(offset, offset + 4)).join('.');
        offset += 4;
      } else if (addrType === 2) {
        const len = buf[offset++];
        host = buf.subarray(offset, offset + len).toString('utf8');
        offset += len;
      } else if (addrType === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) {
          parts.push(buf.readUInt16BE(offset + i * 2).toString(16));
        }
        host = parts.join(':');
        offset += 16;
      } else {
        ws.close();
        return;
      }
      const payload = buf.subarray(offset);
      headerParsed = true;

      remote = net.connect(port, host, () => {
        // VLESS 响应头：版本 + 附加信息长度 0
        ws.send(Buffer.from([version, 0]));
        if (payload.length) remote.write(payload);
        for (const chunk of pending) remote.write(chunk);
        pending.length = 0;
      });
      remote.on('data', (chunk) => {
        if (ws.readyState === ws.OPEN) ws.send(chunk);
      });
      remote.on('error', () => ws.close());
      remote.on('close', () => ws.close());
    } catch (e) {
      ws.close();
    }
  });

  ws.on('close', () => {
    if (remote) remote.destroy();
  });
  ws.on('error', () => {
    if (remote) remote.destroy();
  });
});

server.listen(PORT, () => {
  console.log(`listening on ${PORT}`);
});
