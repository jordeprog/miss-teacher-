// server.js
// Backend completo com Node.js/Express + Redis (ioredis) + SSE em 1s
// Endpoints REST: /schools, /teachers, /organizers, /settings, /votes, /bulk-sync
// Stream SSE: /stream — envia snapshot completo a cada 1 segundo
//
// Instruções:
//   npm init -y
//   npm install express cors ioredis nanoid
//   node server.js
//
// Config Redis: use a URL fornecida pelo usuário
// redis://red-d4aifhq4d50c73cl6fg0:6379

const express = require('express');
const cors = require('cors');
const { nanoid } = require('nanoid');
const Redis = require('ioredis');

// Configurações básicas
const PORT = process.env.PORT || 3000;
const REDIS_URL = process.env.REDIS_URL || 'redis://red-d4aifhq4d50c73cl6fg0:6379';
const CHANNEL_UPDATES = 'missprofessor:updates';

// Redis clients (um para comandos, outro para pub/sub)
const redis = new Redis(REDIS_URL);
const sub = new Redis(REDIS_URL);
const pub = new Redis(REDIS_URL);

// Estrutura inicial no Redis
// chaves:
//   mp:schools -> JSON array
//   mp:teachers -> JSON array
//   mp:organizers -> JSON array
//   mp:settings -> JSON { votingOpen: boolean }
//   mp:votes -> JSON array [{userKey, teacherId, edition, ts}]
//   mp:votedUsers -> Set (Redis Set) com userKey
// Utilidade: manter sempre snapshot consistente para SSE

async function ensureDefaults(){
  const keys = await redis.keys('mp:*');
  const has = (k) => keys.includes(k);
  if(!has('mp:schools')) await redis.set('mp:schools', JSON.stringify([]));
  if(!has('mp:teachers')) await redis.set('mp:teachers', JSON.stringify([]));
  if(!has('mp:organizers')) await redis.set('mp:organizers', JSON.stringify([]));
  if(!has('mp:settings')) await redis.set('mp:settings', JSON.stringify({ votingOpen: false }));
  if(!has('mp:votes')) await redis.set('mp:votes', JSON.stringify([]));
  // Set para votedUsers
  const countVoted = await redis.scard('mp:votedUsers');
  if(countVoted === 0){
    // cria Set vazio (Redis já trata ao adicionar)
  }
}
function parseJSON(str){ try{ return JSON.parse(str); }catch(e){ return null; } }
async function getSnapshot(){
  const [schoolsRaw, teachersRaw, organizersRaw, settingsRaw] = await Promise.all([
    redis.get('mp:schools'), redis.get('mp:teachers'), redis.get('mp:organizers'), redis.get('mp:settings')
  ]);
  const votesRaw = await redis.get('mp:votes');
  const votedUsers = await redis.smembers('mp:votedUsers');
  return {
    schools: parseJSON(schoolsRaw) || [],
    teachers: parseJSON(teachersRaw) || [],
    organizers: parseJSON(organizersRaw) || [],
    votingOpen: (parseJSON(settingsRaw) || {}).votingOpen || false,
    votes: parseJSON(votesRaw) || [],
    votedUsers: votedUsers || [],
    meta: { edition: '2025' }
  };
}
async function publishSnapshot(){
  const snap = await getSnapshot();
  await pub.publish(CHANNEL_UPDATES, JSON.stringify({ type: 'snapshot', payload: snap }));
}

// App Express
const app = express();
app.use(cors());
app.use(express.json());

// SSE clients
const sseClients = new Set();

// SSE stream — envia snapshot a cada 1 segundo
app.get('/stream', async (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  res.write(`data: ${JSON.stringify({ type: 'event', message: 'connected' })}\n\n`);
  sseClients.add(res);

  // Envia snapshot inicial imediato
  const snap = await getSnapshot();
  res.write(`data: ${JSON.stringify({ type: 'snapshot', payload: snap })}\n\n`);

  req.on('close', () => {
    sseClients.delete(res);
  });
});

// Timer de 1s para enviar snapshot a todos os SSE clients
setInterval(async () => {
  const snap = await getSnapshot();
  const payload = `data: ${JSON.stringify({ type: 'snapshot', payload: snap })}\n\n`;
  for(const client of sseClients){
    try{ client.write(payload); }catch(e){}
  }
}, 1000);

// Redis pub/sub para eventos (opcional)
sub.subscribe(CHANNEL_UPDATES, (err) => {
  if(err) console.error('Erro ao subscrever canal Redis:', err);
});
sub.on('message', (channel, message) => {
  if(channel !== CHANNEL_UPDATES) return;
  // Repassa como "event" para SSE clients
  const payload = `data: ${JSON.stringify({ type: 'event', message })}\n\n`;
  for(const client of sseClients){
    try{ client.write(payload); }catch(e){}
  }
});

// Helpers para atualizar e persistir
async function setSchools(arr){ await redis.set('mp:schools', JSON.stringify(arr)); }
async function setTeachers(arr){ await redis.set('mp:teachers', JSON.stringify(arr)); }
async function setOrganizers(arr){ await redis.set('mp:organizers', JSON.stringify(arr)); }
async function setSettings(obj){ await redis.set('mp:settings', JSON.stringify(obj)); }
async function setVotes(arr){ await redis.set('mp:votes', JSON.stringify(arr)); }

app.get('/schools', async (req, res) => {
  const raw = await redis.get('mp:schools');
  res.json(parseJSON(raw) || []);
});
app.post('/schools', async (req, res) => {
  const { name, city } = req.body;
  if(!name || !city) return res.status(400).json({ error: 'missing_fields' });
  const raw = await redis.get('mp:schools');
  const schools = parseJSON(raw) || [];
  const id = 'S_' + nanoid(8);
  schools.push({ id, name, city });
  await setSchools(schools);
  await publishSnapshot();
  res.status(201).json({ id });
});
app.delete('/schools/:id', async (req, res) => {
  const id = req.params.id;
  const rawS = await redis.get('mp:schools');
  let schools = parseJSON(rawS) || [];
  const rawT = await redis.get('mp:teachers');
  let teachers = parseJSON(rawT) || [];
  teachers = teachers.filter(t => t.schoolId !== id);
  schools = schools.filter(s => s.id !== id);
  await setSchools(schools);
  await setTeachers(teachers);
  await publishSnapshot();
  res.status(204).end();
});

app.get('/teachers', async (req, res) => {
  const raw = await redis.get('mp:teachers');
  res.json(parseJSON(raw) || []);
});
app.post('/teachers', async (req, res) => {
  const { name, schoolId } = req.body;
  if(!name || !schoolId) return res.status(400).json({ error: 'missing_fields' });
  const raw = await redis.get('mp:teachers');
  const teachers = parseJSON(raw) || [];
  const id = 'T_' + nanoid(8);
  teachers.push({ id, name, schoolId, votes: 0 });
  await setTeachers(teachers);
  await publishSnapshot();
  res.status(201).json({ id });
});
app.delete('/teachers/:id', async (req, res) => {
  const id = req.params.id;
  const raw = await redis.get('mp:teachers');
  let teachers = parseJSON(raw) || [];
  teachers = teachers.filter(t => t.id !== id);
  await setTeachers(teachers);
  await publishSnapshot();
  res.status(204).end();
});

app.get('/organizers', async (req, res) => {
  const raw = await redis.get('mp:organizers');
  res.json(parseJSON(raw) || []);
});
app.post('/organizers', async (req, res) => {
  const { name, email } = req.body;
  if(!name || !email) return res.status(400).json({ error: 'missing_fields' });
  const raw = await redis.get('mp:organizers');
  const organizers = parseJSON(raw) || [];
  const id = 'O_' + nanoid(8);
  organizers.push({ id, name, email });
  await setOrganizers(organizers);
  await publishSnapshot();
  res.status(201).json({ id });
});
app.delete('/organizers/:id', async (req, res) => {
  const id = req.params.id;
  const raw = await redis.get('mp:organizers');
  let organizers = parseJSON(raw) || [];
  organizers = organizers.filter(o => o.id !== id);
  await setOrganizers(organizers);
  await publishSnapshot();
  res.status(204).end();
});

app.get('/settings', async (req, res) => {
  const raw = await redis.get('mp:settings');
  res.json(parseJSON(raw) || { votingOpen: false });
});
app.post('/settings/voting', async (req, res) => {
  const { votingOpen } = req.body;
  const settings = { votingOpen: !!votingOpen };
  await setSettings(settings);
  await publishSnapshot();
  res.json(settings);
});

app.get('/votes', async (req, res) => {
  const raw = await redis.get('mp:votes');
  res.json(parseJSON(raw) || []);
});
app.post('/votes', async (req, res) => {
  const { userKey, teacherId, edition } = req.body;
  if(!userKey || !teacherId || !edition) return res.status(400).json({ error: 'missing_fields' });

  // Voto único por edição
  const already = await redis.sismember('mp:votedUsers', `${userKey}`);
  if(already){
    return res.status(409).json({ error: 'already_voted' });
  }

  const rawTeachers = await redis.get('mp:teachers');
  const teachers = parseJSON(rawTeachers) || [];
  const t = teachers.find(x => x.id === teacherId);
  if(!t) return res.status(404).json({ error: 'teacher_not_found' });

  t.votes = (t.votes || 0) + 1;
  await setTeachers(teachers);

  const rawVotes = await redis.get('mp:votes');
  const votes = parseJSON(rawVotes) || [];
  votes.push({ id: 'V_' + nanoid(10), userKey, teacherId, edition, ts: new Date().toISOString() });
  await setVotes(votes);

  await redis.sadd('mp:votedUsers', `${userKey}`);

  await publishSnapshot();
  res.status(201).json({ ok: true });
});

// Bulk sync: substitui snapshots (cuidado — uso administrativo)
app.post('/bulk-sync', async (req, res) => {
  const p = req.body || {};
  await setSchools(Array.isArray(p.schools) ? p.schools : []);
  await setTeachers(Array.isArray(p.teachers) ? p.teachers : []);
  await setOrganizers(Array.isArray(p.organizers) ? p.organizers : []);
  await setSettings({ votingOpen: !!p.votingOpen });
  // votedUsers: Set
  await redis.del('mp:votedUsers');
  const arrUsers = Array.isArray(p.votedUsers) ? p.votedUsers : [];
  if(arrUsers.length){
    await redis.sadd('mp:votedUsers', ...arrUsers);
  }
  // votes — opcional: aqui manteremos como está, ou zere
  await setVotes([]); // simplificação: não carregamos histórico no bulk-sync
  await publishSnapshot();
  res.json({ ok: true });
});

// Inicializa dados de demonstração se vazio
async function seedDemo(){
  const sRaw = await redis.get('mp:schools');
  const tRaw = await redis.get('mp:teachers');
  const oRaw = await redis.get('mp:organizers');
  const schools = parseJSON(sRaw) || [];
  const teachers = parseJSON(tRaw) || [];
  const organizers = parseJSON(oRaw) || [];
  if(schools.length || teachers.length || organizers.length) return;

  const s1 = { id: 'S1001', name: 'Escola Horizonte', city: 'Campo Grande' };
  const s2 = { id: 'S1002', name: 'Colégio Esperança', city: 'Dourados' };
  const s3 = { id: 'S1003', name: 'Instituto Aurora', city: 'Três Lagoas' };

  const t1 = { id: 'T2001', name: 'Ana Souza', schoolId: 'S1001', votes: 4 };
  const t2 = { id: 'T2002', name: 'Carlos Lima', schoolId: 'S1001', votes: 2 };
  const t3 = { id: 'T2003', name: 'Mariana Alves', schoolId: 'S1002', votes: 3 };
  const t4 = { id: 'T2004', name: 'Roberto Matos', schoolId: 'S1003', votes: 0 };

  const o1 = { id: 'O3001', name: 'Jordão', email: 'jordao@missprofessor.org' };

  await setSchools([s1, s2, s3]);
  await setTeachers([t1, t2, t3, t4]);
  await setOrganizers([o1]);
  await setSettings({ votingOpen: false });
  await setVotes([]);
}

// Inicialização
(async ()=>{
  await ensureDefaults();
  await seedDemo();
  // heartbeat redis publish (opcional)
  setInterval(async ()=>{
    await pub.publish(CHANNEL_UPDATES, `tick:${Date.now()}`);
  }, 1000);

  app.listen(PORT, ()=>{
    console.log(`Servidor Miss Professor rodando em http://localhost:${PORT}`);
    console.log(`Redis conectado em ${REDIS_URL}`);
    console.log(`SSE disponível em /stream (snapshot a cada 1 segundo)`);
  });
})();
