const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, SENHA = process.env.SENHA || '';
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'public', 'index.html')).pipe(res);
});
const STUN = [{ urls: 'stun:stun.l.google.com:19302' }];
async function servidoresIce() {
  const { METERED_APP: app, METERED_KEY: key } = process.env;
  if (!app || !key) return STUN;
  try {
    const r = await fetch(`https://${app.trim()}.metered.live/api/v1/turn/credentials?apiKey=${encodeURIComponent(key.trim())}`, { signal: AbortSignal.timeout(5000) });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return await r.json();
  } catch (e) { console.error('TURN indisponível:', e.message); return STUN; }
}
const wss = new WebSocketServer({ server, maxPayload: 100000 });
const pessoas = new Map(); // ws -> {id, nome, sala}
let proximo = 1;
const enviar = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const sala = (nome) => [...pessoas].filter(([, p]) => p.sala === nome);
function presenca() {
  const lista = [...pessoas.values()].map(p => ({ nome: p.nome, sala: p.sala }));
  for (const ws of pessoas.keys()) enviar(ws, { tipo: 'presenca', lista });
}
function sair(ws) {
  const p = pessoas.get(ws);
  if (!p?.sala) return;
  const antiga = p.sala; p.sala = null;
  for (const [o] of sala(antiga)) enviar(o, { tipo: 'saiu', id: p.id });
}
wss.on('connection', ws => {
  ws.on('message', async dados => {
    let m; try { m = JSON.parse(dados); } catch { return; }
    if (!m) return;
    let p = pessoas.get(ws);
    if (m.tipo === 'ola') {
      if (SENHA && m.senha !== SENHA) return ws.close(4001, 'senha');
      const ice = await servidoresIce();
      if (ws.readyState !== 1) return;
      pessoas.set(ws, { id: String(proximo++), nome: String(m.nome).slice(0, 30), sala: null });
      enviar(ws, { tipo: 'ola', id: pessoas.get(ws).id, ice }); return presenca();
    }
    if (!p) return;
    if (m.tipo === 'entrar') {
      sair(ws);
      const outros = sala(String(m.sala));
      p.sala = String(m.sala).slice(0, 30);
      enviar(ws, { tipo: 'pares', pares: outros.map(([, o]) => ({ id: o.id, nome: o.nome })) });
      for (const [o] of outros) enviar(o, { tipo: 'entrou', id: p.id, nome: p.nome });
      presenca();
    } else if (m.tipo === 'sair') { sair(ws); presenca(); }
    else if (m.tipo === 'sinal') {
      for (const [o, d] of pessoas)
        if (d.id === m.para && d.sala && d.sala === p.sala) enviar(o, { tipo: 'sinal', de: p.id, sinal: m.sinal });
    } else if (m.tipo === 'chat') {
      for (const o of pessoas.keys()) enviar(o, { tipo: 'chat', canal: String(m.canal).slice(0, 30), nome: p.nome, texto: String(m.texto).slice(0, 1000) });
    }
  });
  ws.on('close', () => { sair(ws); pessoas.delete(ws); presenca(); });
});
server.listen(PORT, () => console.log('Roda em http://localhost:' + PORT));
