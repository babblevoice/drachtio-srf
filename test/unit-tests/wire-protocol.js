
require('should');
const wp = require('../../lib/wire-protocol');
const net = require('net');

class mockdrachtio{
  constructor() {
    this.server = null;
  }

  static create() {
    return new mockdrachtio();
  }

  async listen(ondata) {
    this.server = net.createServer((socket) => {
      if(this.socket) throw new Error("socket already set");

      this.socket = socket;
      this.socket.on('error', (err) => {
        console.log("socket error", err);
      });
      if(this._clientwait) this._clientwait();
      socket.on('data', (data) => {
        if(!ondata) return;
        ondata(data);
      });
    });

    await new Promise( resolve => {
      this.server.listen(27017, () => {
        resolve(this.server);
      } )
    })
  }

  async waitforclient() {
    await new Promise(resolve=>this._clientwait = resolve);
  }

  async close(s) {
    if(this.socket){
      await new Promise(resolve=>{
        this.socket.end(()=>{
          resolve();
        })
      });
    }
    if(this.server) {
      await new Promise(resolve=>{
        this.server.close(()=>{
          resolve();
        })
      })
    }
  }

  /**
   * 
   * @param {Buffer} data 
   */
  write(data) {
    const fullbuffer = Buffer.concat([Buffer.from(""+data.length), Buffer.from('#'), data]);
    this.socket.write(fullbuffer);
  }

  /**
   * 
   * @param {Array<Buffer>} data 
   */
  writemultiple(data) {
    let fullbuffer = Buffer.concat([]);
    data.forEach( d => {
      fullbuffer = Buffer.concat([fullbuffer,Buffer.from(""+d.length), Buffer.from('#'), d]);
    });
    this.socket.write(fullbuffer);
  }
}

describe('wire-protocol', function () {

  let ourmockdrachtio;
  let ourwp;
  let wpsocket;

  afterEach( async function() {
    if(wpsocket) ourwp.disconnect(wpsocket);
    wpsocket=null;
    wpobj=null;

    if( ourmockdrachtio ) await ourmockdrachtio.close();
    ourmockdrachtio=null;
  });

  it('simple single message', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);
      enough()
    });

    ourmockdrachtio.writemultiple([Buffer.from('hello')])
    await completemessages;

    recevedmsgs[0].should.equal("hello");
  });
  it('simple single message with utf8', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);
      enough()
    });

    ourmockdrachtio.writemultiple([Buffer.from('👨‍👩‍👧‍👦hello👨‍👩‍👧‍👦')])
    await completemessages;

    recevedmsgs[0].should.equal("👨‍👩‍👧‍👦hello👨‍👩‍👧‍👦");
  });
  it('multiple repeating message with utf8', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);

      if(recevedmsgs.length>=1000)
        enough()
    });

    let buf=[]
    for(let i=0;i<1000;i++){
      buf.push(Buffer.from('👨‍👩‍👧‍👦hello👨‍👩‍👧‍👦'));
    }

    ourmockdrachtio.writemultiple(buf);
    await completemessages;

    recevedmsgs[0].should.equal("👨‍👩‍👧‍👦hello👨‍👩‍👧‍👦");
  });
  it('multiple repeating message with large message single buffer', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    const nummessages = 200;
    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);

      if(recevedmsgs.length>=nummessages)
        enough()
    });

    let buf=[]
    for(let i=0;i<nummessages;i++){
      buf.push(Buffer.alloc(10000, 'a'));
    }

    ourmockdrachtio.writemultiple(buf);
    await completemessages;

    recevedmsgs[0].should.equal(buf[0].toString('utf-8'));
  }).timeout(70000);
  it('multiple repeating message with large message multiple writes', async function () {
    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    const nummessages = 1000;
    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);

      if(recevedmsgs.length>=nummessages)
        enough()
    });

    for(let i=0;i<nummessages;i++){
      ourmockdrachtio.write(Buffer.alloc(10000, 'a'));
    }

    await completemessages;

    recevedmsgs[0].should.equal(Buffer.alloc(10000, 'a').toString('utf-8'));
  }).timeout(70000);
  it('loads of # to ensure we find the right one', async function () {
    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    const nummessages = 100;
    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);

      if(recevedmsgs.length>=nummessages)
        enough()
    });

    for(let i=0;i<nummessages;i++){
      ourmockdrachtio.write(Buffer.alloc(10000, '#'));
    }

    await completemessages;

    for(let i=0;i<nummessages;i++){
      recevedmsgs[i].should.equal(Buffer.alloc(10000, '#').toString('utf-8'));
    }
  });
  it('invalid message contents', async function () {
    const validpart = Buffer.from('Hello, this is valid UTF-8 text. ', 'utf8');
    const invalidpart = Buffer.from([0xC3, 0x28, 0xA0, 0xFF]);

    
    const mixedbuffer = Buffer.concat([validpart, invalidpart]);

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    const nummessages = 100;
    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);

      if(recevedmsgs.length>=nummessages+1)
        enough()
    });

    for(let i=0;i<nummessages;i++){
      ourmockdrachtio.write(mixedbuffer);
    }

    ourmockdrachtio.write(Buffer.alloc(10000, '#'));

    await completemessages;

    /* after sending pottentiall corrupt utf string we should have reassembled it all and pull out the final message accuratly. */
    recevedmsgs[recevedmsgs.length-1].should.equal(Buffer.alloc(10000, '#').toString('utf-8'));
  });

  it('a listener that throws does not stop the messages after it', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port });
    await ourmockdrachtio.waitforclient();

    /* the listener's error still reaches the process: catch it here, not in mocha */
    const mochahandlers = process.listeners('uncaughtException');
    process.removeAllListeners('uncaughtException');
    const thrown = [];
    process.on('uncaughtException', (err) => thrown.push(err.message));

    let completemessages=new Promise(resolve=>enough=resolve)
    const recevedmsgs=[]

    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);
      if('first' === msg) throw new Error('listener failed');
      if('third' === msg) enough()
    });

    try {
      ourmockdrachtio.writemultiple([Buffer.from('first'), Buffer.from('second'), Buffer.from('third')])
      await completemessages;
      /* more data must not hand 'first' on again */
      ourmockdrachtio.writemultiple([Buffer.from('fourth')])
      while(recevedmsgs.length < 4) await new Promise(resolve=>setTimeout(resolve, 5));
      await new Promise(resolve=>setImmediate(resolve));
    } finally {
      process.removeAllListeners('uncaughtException');
      mochahandlers.forEach((h) => process.on('uncaughtException', h));
    }

    recevedmsgs.should.eql(['first', 'second', 'third', 'fourth']);
    thrown.should.eql(['listener failed']);
  });

  it('data that does not start with a length drops the connection', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    /* one attempt only, so it doesn't reconnect to the mock */
    ourwp.connect({ host, port, reconnect: { maxAttempts: 1 } });
    await ourmockdrachtio.waitforclient();

    const recevedmsgs=[]
    ourwp.on('msg', (sock, msg) => {
      wpsocket=sock
      recevedmsgs.push(msg);
    });
    /* the app hears of it, as of a socket error */
    const errors=[]
    ourwp.on('error', (err) => errors.push(err.message));
    const closed = new Promise(resolve=>ourwp.on('close', resolve));

    /* a whole message, then the middle of one, as when two writes interleave */
    ourmockdrachtio.writemultiple([Buffer.from('hello')])
    ourmockdrachtio.socket.write('0.1;branch=z9hG4bK1;rport=5060\r\n\r\n12#more to come')

    await closed;
    wpsocket = null;

    recevedmsgs.should.eql(['hello']);
    errors.length.should.equal(1);
    errors[0].should.startWith("invalid message, missing length specifier: '0.1;branch=z9hG4bK1;");
  });

  it('a length that is only partly digits drops the connection', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port, reconnect: { maxAttempts: 1 } });
    await ourmockdrachtio.waitforclient();

    const recevedmsgs=[]
    ourwp.on('msg', (sock, msg) => recevedmsgs.push(msg));
    ourwp.on('error', () => {});
    const closed = new Promise(resolve=>ourwp.on('close', resolve));

    /* parseInt would read this as 35489 */
    ourmockdrachtio.socket.write('35489;received=172.18.0.4\r\n#rest')

    await closed;

    recevedmsgs.should.eql([]);
  });

  for (const length of ['9007199254740991', `${16 * 1024 * 1024 + 1}`]) {
    it(`a length too large to be real (${length}) drops the connection`, async function () {

      ourmockdrachtio = mockdrachtio.create();
      await ourmockdrachtio.listen((data)=>{});
      const host = "127.0.0.1"
      const port = 27017;
      ourwp = new wp({reconnect:false});

      ourwp.connect({ host, port, reconnect: { maxAttempts: 1 } });
      await ourmockdrachtio.waitforclient();

      const recevedmsgs=[]
      ourwp.on('msg', (sock, msg) => recevedmsgs.push(msg));
      const errors=[]
      ourwp.on('error', (err) => errors.push(err.message));
      const closed = new Promise(resolve=>ourwp.on('close', resolve));

      /* without a limit, this waits for the rest of the message, keeping all
         that comes after it */
      ourmockdrachtio.socket.write(`${length}#` + 'x'.repeat(1000))

      await closed;

      recevedmsgs.should.eql([]);
      errors.length.should.equal(1);
      errors[0].should.startWith(`invalid message, missing length specifier: '${length}#xxx`);
    });
  }

  it('logs only the start of the data it drops, and how much there was', async function () {

    ourmockdrachtio = mockdrachtio.create();
    await ourmockdrachtio.listen((data)=>{});
    const host = "127.0.0.1"
    const port = 27017;
    ourwp = new wp({reconnect:false});

    ourwp.connect({ host, port, reconnect: { maxAttempts: 1 } });
    await ourmockdrachtio.waitforclient();

    ourwp.on('error', () => {});
    const closed = new Promise(resolve=>ourwp.on('close', resolve));
    const logged = [];
    const consoleerror = console.error;
    console.error = (...args) => logged.push(args.join(' '));

    try {
      /* the middle of a message, then 64 KB more of it */
      ourmockdrachtio.socket.write('Via: SIP/2.0/UDP 10.0.1.5:5060\r\n' + 'x'.repeat(64 * 1024) + '\r\n12#more to come')
      await closed;
    } finally {
      console.error = consoleerror;
    }

    logged.length.should.equal(1);
    logged[0].should.startWith("invalid message, missing length specifier: 'Via: SIP/2.0/UDP 10.0.1.5:5060\r\nxxx");
    logged[0].should.match(/' \(\d+ bytes\); dropping the connection to drachtio$/);
    logged[0].length.should.be.below(300);
  });
});