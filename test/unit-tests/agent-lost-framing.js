require('should');
const net = require('net');
const crypto = require('crypto');
const Srf = require('../..');

/*
 * SIP-78, prod gobo 12 Dec 2026: the app's buffer began at the last digit of a
 * real frame's length prefix, "5#adadb…". _onMsg threw "invalid msg type:
 * 'undefined', msg: 'adadb'" on every read after that, the connection stayed up,
 * and no request from drachtio was handled again.
 *
 * A mock drachtio that authenticates the app, acks its routes, and sends it
 * REGISTERs as network requests.
 */
const PORT = 27019;

class MockDrachtio {
  constructor() {
    this.sockets = [];
    this.connections = 0;
    this.closes = 0;
  }

  listen() {
    this.server = net.createServer((socket) => {
      this.connections++;
      this.sockets.push(socket);
      socket.on('error', () => {});
      socket.on('close', () => this.closes++);
      let buf = Buffer.alloc(0);
      socket.on('data', (d) => {
        buf = Buffer.concat([buf, d]);
        for (;;) {
          const i = buf.indexOf('#');
          if (i <= 0) return;
          const len = parseInt(buf.toString('utf8', 0, i));
          if (buf.length < i + 1 + len) return;
          const msg = buf.toString('utf8', i + 1, i + 1 + len);
          buf = buf.subarray(i + 1 + len);
          const [id, verb] = msg.split('|');
          if ('authenticate' === verb) this.frame(socket, `${crypto.randomUUID()}|response|${id}|OK|tcp/127.0.0.1:5060|v1.0.4|`);
          else if ('route' === verb) this.frame(socket, `${crypto.randomUUID()}|response|${id}|OK`);
          else if ('sip' === verb && this.sentrequest) this.frame(socket, this.sentrequest(id));
        }
      });
      if (this._onclient) this._onclient(socket);
    });
    return new Promise((resolve) => this.server.listen(PORT, resolve));
  }

  get current() { return this.sockets[this.sockets.length - 1]; }

  nextClient() { return new Promise((resolve) => this._onclient = resolve); }

  frame(socket, payload) {
    const b = Buffer.from(payload);
    socket.write(Buffer.concat([Buffer.from(`${b.length}#`), b]));
  }

  /* A network REGISTER as drachtio frames it, without its length prefix. */
  static register(callId, msgId = crypto.randomUUID()) {
    const sip = 'REGISTER sip:repro.local SIP/2.0\r\n' +
      `Via: SIP/2.0/UDP 10.0.0.9:5060;rport=5060;branch=z9hG4bK${callId}\r\n` +
      'Max-Forwards: 70\r\n' +
      'From: <sip:u1@repro.local>;tag=1\r\n' +
      'To: <sip:u1@repro.local>\r\n' +
      `Call-ID: ${callId}\r\n` +
      'CSeq: 1 REGISTER\r\n' +
      'Contact: <sip:u1@10.0.0.9:5060>\r\n' +
      'Expires: 90\r\n' +
      'Content-Length: 0\r\n\r\n';
    return `${msgId}|sip|network|${Buffer.byteLength(sip)}|udp|10.0.0.9|5060|10:00:00.000000|${crypto.randomUUID()}||127.0.0.1|5060|\r\n${sip}`;
  }

  close() {
    this.sockets.forEach((s) => s.destroy());
    return new Promise((resolve) => this.server.close(resolve));
  }
}

const until = async(fn, ms) => {
  const end = Date.now() + ms;
  while (!fn() && Date.now() < end) await new Promise((r) => setTimeout(r, 10));
  return fn();
};

describe('agent: lost place in the stream from drachtio (SIP-78)', function() {
  this.timeout(10000);

  let mock, srf, mochahandlers;
  const thrown = [];

  beforeEach(async() => {
    thrown.length = 0;
    mochahandlers = process.listeners('uncaughtException');
    process.removeAllListeners('uncaughtException');
    /* bootstrap-prod: log and carry on */
    process.on('uncaughtException', (err) => thrown.push(err.message));
    mock = new MockDrachtio();
    await mock.listen();
  });

  afterEach(async() => {
    if (srf) srf.disconnect();
    srf = null;
    await mock.close();
    process.removeAllListeners('uncaughtException');
    mochahandlers.forEach((h) => process.on('uncaughtException', h));
  });

  it('"5#adadb…" (the gobo prod shape) drops the connection and requests flow after reconnect', async() => {
    const handled = [];
    srf = new Srf();
    srf.register((req, res) => {
      handled.push(req.get('Call-ID'));
      res.send(200);
    });

    let connects = 0;
    srf.on('connect', () => connects++);
    /* as babble-sip listens, for its alerts */
    const errors = [];
    srf.on('error', (err) => errors.push(err.message));
    const first = mock.nextClient();
    srf.connect({ host: '127.0.0.1', port: PORT, secret: 'cymru' });
    const sock1 = await first;
    (await until(() => connects === 1, 2000)).should.be.true();

    mock.frame(sock1, MockDrachtio.register('before'));
    (await until(() => handled.includes('before'), 2000)).should.be.true();

    /* the tail of a real frame whose length prefix lost all but its last digit */
    const second = mock.nextClient();
    const real = MockDrachtio.register('lost', `adadb${crypto.randomUUID().slice(5)}`);
    sock1.write(`5#${real}`);
    /* more requests behind it on the same connection, as drachtio kept sending */
    mock.frame(sock1, MockDrachtio.register('behind-1'));
    mock.frame(sock1, MockDrachtio.register('behind-2'));

    const reconnected = await until(() => mock.connections >= 2, 3000);
    reconnected.should.be.true(
      `no reconnect: closes=${mock.closes}, uncaught=${thrown.length}, first: ${thrown[0]}`);
    const sock2 = await second;
    (await until(() => connects === 2, 2000)).should.be.true();

    mock.frame(sock2, MockDrachtio.register('after'));
    (await until(() => handled.includes('after'), 2000)).should.be.true();

    /* the bad frame surfaces once, not on every read */
    thrown.should.eql(["invalid msg type: 'undefined', msg: 'adadb'"]);
    handled.should.not.containEql('lost');

    /* and the app's 'error' listener hears that the connection was dropped */
    errors.length.should.equal(1);
    errors[0].should.match(/^invalid message, missing length specifier: '[0-9a-f-]+\|sip\|network\|/);
  });
});

describe('agent: a request drachtio sent that we cannot parse (SIP-78)', function() {
  this.timeout(10000);

  let mock, srf;

  beforeEach(async() => {
    mock = new MockDrachtio();
    await mock.listen();
  });

  afterEach(async() => {
    if (srf) srf.disconnect();
    srf = null;
    await mock.close();
  });

  it('fails the request and logs only the start of it, and its size', async() => {
    /* drachtio's copy of the request as it sent it: 64 KB that don't parse */
    const garbage = 'OPTIONS\r\n' + 'x'.repeat(64 * 1024);
    mock.sentrequest = (id) => `${crypto.randomUUID()}|response|${id}|OK|application|${garbage.length}|` +
      `udp|127.0.0.1|5060|10:00:00.000000|${crypto.randomUUID()}|\r\n${garbage}`;

    srf = new Srf();
    let connected = false;
    srf.on('connect', () => connected = true);
    srf.connect({ host: '127.0.0.1', port: PORT, secret: 'cymru' });
    (await until(() => connected, 2000)).should.be.true();

    const logged = [];
    const consoleerror = console.error;
    console.error = (...args) => logged.push(args.map(String).join(' '));
    let failed;
    try {
      failed = await new Promise((resolve) => {
        srf.request('sip:u1@127.0.0.1', { method: 'OPTIONS' }, (err) => resolve(err));
      });
    } finally {
      console.error = consoleerror;
    }

    failed.message.should.equal('failed to parse sip message');
    logged.length.should.equal(1);
    logged[0].should.containEql("unable to parse the request drachtio sent: 'OPTIONS\r\nxxx");
    logged[0].should.endWith(`' (${garbage.length} bytes)`);
    logged[0].length.should.be.below(500);
  });
});
