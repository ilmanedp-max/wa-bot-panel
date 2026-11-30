import 'dotenv/config';
import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import makeWASocket, {
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  Browsers
} from '@whiskeysockets/baileys';
import { Boom } from '@hapi/boom';
import pino from 'pino';
import QRCode from 'qrcode';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import crypto from 'crypto';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin123';
const AUTH_FOLDER = path.join(__dirname, 'auth_session');
const DATA_FOLDER = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_FOLDER, 'database.json');

// Pastikan folder tersedia
if (!fs.existsSync(DATA_FOLDER)) fs.mkdirSync(DATA_FOLDER, { recursive: true });

// Inisialisasi Database JSON Default
const defaultDB = {
  settings: {
    botName: 'Asisten Kerja Bot',
    timezone: 'Asia/Makassar', // Asia/Jakarta (WIB), Asia/Makassar (WITA), Asia/Jayapura (WIT)
    adminPhone: '6281234567890',
    enableWaCommands: true
  },
  tasks: [
    {
      id: 'tsk-1',
      title: 'Cek Laporan Harian & Backup Server',
      description: 'Pastikan seluruh jaringan dan database harian sudah ter-backup dengan aman.',
      priority: 'Tinggi',
      status: 'Pending',
      deadline: '',
      targetPhone: '',
      remindAtDeadline: true,
      reminded: false,
      createdAt: new Date().toISOString()
    }
  ],
  reminders: [
    {
      id: 'rem-1',
      title: 'Absen & Briefing Pagi',
      message: '⏰ *PENGINGAT HARIAN*\nHalo! Jangan lupa melakukan absensi pagi dan cek daftar pekerjaan hari ini.',
      target: '',
      scheduleType: 'daily', // once | daily | weekly | interval
      date: '',
      time: '08:00',
      daysOfWeek: [1, 2, 3, 4, 5],
      intervalHours: 2,
      active: true,
      lastTriggered: ''
    }
  ],
  autoReplies: [
    {
      id: 'ar-1',
      keyword: 'halo',
      matchType: 'contains', // exact | contains
      response: 'Halo! 👋 Saya Bot Asisten Kerja & Pengingat.\nKetik *!tugas* untuk melihat daftar pekerjaan atau *!menu* untuk bantuan.',
      active: true
    },
    {
      id: 'ar-2',
      keyword: '!menu',
      matchType: 'exact',
      response: '📋 *MENU PERINTAH BOT*\n\n1. *!tugas* — Lihat daftar pekerjaan aktif\n2. *!selesai [nomor]* — Tandai tugas selesai (contoh: !selesai 1)\n3. *!tambah [judul tugas]* — Tambah pekerjaan baru\n4. *!ping* — Cek status aktif bot',
      active: true
    }
  ]
};

function loadDB() {
  try {
    if (!fs.existsSync(DB_FILE)) {
      fs.writeFileSync(DB_FILE, JSON.stringify(defaultDB, null, 2));
      return JSON.parse(JSON.stringify(defaultDB));
    }
    const raw = fs.readFileSync(DB_FILE, 'utf-8');
    return JSON.parse(raw);
  } catch (err) {
    console.error('Gagal membaca database, menggunakan default:', err);
    return JSON.parse(JSON.stringify(defaultDB));
  }
}

let db = loadDB();

function saveDB() {
  fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
}

// Helper format JID WhatsApp (mendukung 08xx, 628xx, atau ID Grup @g.us)
function formatJid(input) {
  if (!input) return '';
  const clean = input.trim();
  if (clean.endsWith('@g.us') || clean.endsWith('@s.whatsapp.net')) return clean;
  let digits = clean.replace(/\D/g, '');
  if (digits.startsWith('0')) digits = '62' + digits.slice(1);
  return digits ? `${digits}@s.whatsapp.net` : '';
}

// Helper Waktu berdasarkan Timezone Pengaturan
function getNowInTimezone(tz) {
  const now = new Date();
  const formatter = new Intl.DateTimeFormat('en-CA', {
    timeZone: tz || 'Asia/Makassar',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false
  });
  const parts = formatter.formatToParts(now);
  const map = {};
  for (const p of parts) map[p.type] = p.value;

  const hour = map.hour === '24' ? '00' : map.hour;
  const dateStr = `${map.year}-${map.month}-${map.day}`;
  const timeStr = `${hour}:${map.minute}`;
  const minuteKey = `${dateStr} ${timeStr}`;

  // Hitung hari dalam minggu (0 = Minggu, 1 = Senin, ..., 6 = Sabtu)
  const localDateObj = new Date(`${dateStr}T${timeStr}:00`);
  const dayOfWeek = localDateObj.getDay();

  return {
    dateStr,
    timeStr,
    minuteKey,
    dayOfWeek,
    hourNum: parseInt(hour, 10),
    minuteNum: parseInt(map.minute, 10)
  };
}

// Setup Express & Socket.IO
const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer);

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Token sesi sederhana untuk keamanan dashboard
const activeTokens = new Set();
let activityLogs = [];

function addLog(type, text) {
  const tz = db.settings.timezone || 'Asia/Makassar';
  const time = new Date().toLocaleTimeString('id-ID', { timeZone: tz });
  const entry = { id: Date.now() + Math.random(), time, type, text };
  activityLogs.unshift(entry);
  if (activityLogs.length > 50) activityLogs.pop();
  io.emit('bot:log', entry);
}

// State WhatsApp
let sock = null;
let waStatus = 'disconnected'; // disconnected | connecting | qr | connected
let qrDataUrl = null;
let botInfo = null;
let pendingPairingPhone = null;
let pairingResolver = null;
let isStarting = false;

function broadcastState() {
  io.emit('bot:status', { waStatus, qrDataUrl, botInfo });
}

async function startWhatsApp() {
  if (isStarting) return;
  isStarting = true;

  try {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_FOLDER);
    const { version } = await fetchLatestBaileysVersion();

    sock = makeWASocket({
      version,
      auth: state,
      logger: pino({ level: 'silent' }),
      browser: Browsers.ubuntu('Chrome'),
      syncFullHistory: false,
      markOnlineOnConnect: false
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        waStatus = 'qr';
        qrDataUrl = await QRCode.toDataURL(qr);
        broadcastState();
        addLog('info', 'QR Code baru siap dipindai di dashboard.');

        // Jika user meminta Pairing Code
        if (pendingPairingPhone && !sock.authState.creds.registered) {
          const phoneToPair = pendingPairingPhone;
          pendingPairingPhone = null;
          try {
            const code = await sock.requestPairingCode(phoneToPair);
            const formattedCode = code?.match(/.{1,4}/g)?.join('-') || code;
            addLog('info', `Pairing Code dibuat untuk ${phoneToPair}: ${formattedCode}`);
            if (pairingResolver) {
              pairingResolver({ success: true, code: formattedCode });
              pairingResolver = null;
            }
          } catch (err) {
            addLog('error', `Gagal membuat Pairing Code: ${err.message}`);
            if (pairingResolver) {
              pairingResolver({ success: false, message: err.message });
              pairingResolver = null;
            }
          }
        }
      }

      if (connection === 'connecting') {
        waStatus = 'connecting';
        broadcastState();
      }

      if (connection === 'open') {
        waStatus = 'connected';
        qrDataUrl = null;
        botInfo = {
          id: sock.user?.id?.split(':')[0] || '',
          name: sock.user?.name || db.settings.botName
        };
        broadcastState();
        addLog('success', `WhatsApp terhubung (${botInfo.id})`);
      }

      if (connection === 'close') {
        const statusCode = new Boom(lastDisconnect?.error)?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;

        waStatus = 'disconnected';
        qrDataUrl = null;
        botInfo = null;
        broadcastState();

        if (shouldReconnect) {
          addLog('warn', 'Koneksi terputus, menyambung ulang dalam 3 detik...');
          isStarting = false;
          setTimeout(startWhatsApp, 3000);
          return;
        } else {
          addLog('error', 'Sesi WhatsApp logout. Membersihkan sesi lama...');
          if (fs.existsSync(AUTH_FOLDER)) {
            fs.rmSync(AUTH_FOLDER, { recursive: true, force: true });
          }
          isStarting = false;
          setTimeout(startWhatsApp, 1500);
          return;
        }
      }
    });

    // Handler Pesan Masuk (Auto-Reply & Perintah Tugas via WA)
    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      if (type !== 'notify') return;
      for (const msg of messages) {
        if (!msg.message || msg.key.fromMe) continue;

        const remoteJid = msg.key.remoteJid;
        if (remoteJid === 'status@broadcast') continue;

        const text =
          msg.message.conversation ||
          msg.message.extendedTextMessage?.text ||
          msg.message.imageMessage?.caption ||
          msg.message.videoMessage?.caption ||
          '';

        const trimmed = text.trim();
        if (!trimmed) continue;
        const lower = trimmed.toLowerCase();

        // 1. Cek Perintah Manajemen Tugas via Chat WA
        if (db.settings.enableWaCommands) {
          if (lower === '!ping') {
            await sock.sendMessage(remoteJid, {
              text: `✅ *${db.settings.botName}* aktif!\nZona Waktu: ${db.settings.timezone}`
            });
            continue;
          }

          if (lower === '!tugas') {
            const activeTasks = db.tasks.filter((t) => t.status !== 'Selesai');
            if (activeTasks.length === 0) {
              await sock.sendMessage(remoteJid, { text: '🎉 Tidak ada pekerjaan aktif saat ini!' });
            } else {
              const list = activeTasks
                .map(
                  (t, i) =>
                    `${i + 1}. *[${t.priority}]* ${t.title}\n   Status: ${t.status}${
                      t.deadline ? ` | Deadline: ${t.deadline.replace('T', ' ')}` : ''
                    }`
                )
                .join('\n\n');
              await sock.sendMessage(remoteJid, {
                text: `📌 *DAFTAR PEKERJAAN AKTIF*\n\n${list}\n\n_Ketik *!selesai [nomor]* untuk menyelesaikan._`
              });
            }
            addLog('info', `Perintah !tugas dibalas ke ${remoteJid.split('@')[0]}`);
            continue;
          }

          if (lower.startsWith('!selesai ')) {
            const num = parseInt(lower.replace('!selesai ', '').trim(), 10);
            const activeTasks = db.tasks.filter((t) => t.status !== 'Selesai');
            if (!isNaN(num) && num >= 1 && num <= activeTasks.length) {
              const targetTask = activeTasks[num - 1];
              targetTask.status = 'Selesai';
              saveDB();
              io.emit('db:updated', db);
              await sock.sendMessage(remoteJid, {
                text: `✅ Pekerjaan *"${targetTask.title}"* telah ditandai *SELESAI*!`
              });
              addLog('success', `Tugas "${targetTask.title}" diselesaikan via chat WA`);
            } else {
              await sock.sendMessage(remoteJid, {
                text: '⚠️ Nomor tugas tidak valid. Ketik *!tugas* untuk melihat nomor yang benar.'
              });
            }
            continue;
          }

          if (lower.startsWith('!tambah ')) {
            const title = trimmed.slice(8).trim();
            if (title) {
              const newTask = {
                id: 'tsk-' + Date.now(),
                title,
                description: 'Ditambahkan langsung melalui chat WhatsApp',
                priority: 'Sedang',
                status: 'Pending',
                deadline: '',
                targetPhone: remoteJid,
                remindAtDeadline: false,
                reminded: false,
                createdAt: new Date().toISOString()
              };
              db.tasks.unshift(newTask);
              saveDB();
              io.emit('db:updated', db);
              await sock.sendMessage(remoteJid, {
                text: `📝 Pekerjaan baru ditambahkan:\n*"${title}"*`
              });
              addLog('success', `Tugas baru "${title}" ditambahkan via chat WA`);
            }
            continue;
          }
        }

        // 2. Cek Aturan Auto-Reply Manual
        for (const rule of db.autoReplies) {
          if (!rule.active || !rule.keyword) continue;
          const kw = rule.keyword.toLowerCase().trim();
          const matched =
            rule.matchType === 'exact' ? lower === kw : lower.includes(kw);

          if (matched) {
            await sock.sendMessage(remoteJid, { text: rule.response });
            addLog('info', `Auto-reply "${rule.keyword}" terkirim ke ${remoteJid.split('@')[0]}`);
            break;
          }
        }
      }
    });
  } catch (err) {
    console.error('Error startWhatsApp:', err);
    addLog('error', `Error WA: ${err.message}`);
  } finally {
    isStarting = false;
  }
}

// ==========================================
// MASTER SCHEDULER (PENGINGAT & DEADLINE)
// ==========================================
setInterval(async () => {
  if (waStatus !== 'connected' || !sock) return;

  const tz = db.settings.timezone || 'Asia/Makassar';
  const now = getNowInTimezone(tz);
  let dbChanged = false;

  // 1. Cek Jadwal Pengingat Custom
  for (const rem of db.reminders) {
    if (!rem.active) continue;
    if (rem.lastTriggered === now.minuteKey) continue;

    let shouldTrigger = false;

    if (rem.scheduleType === 'once') {
      if (rem.date === now.dateStr && rem.time === now.timeStr) {
        shouldTrigger = true;
      }
    } else if (rem.scheduleType === 'daily') {
      if (rem.time === now.timeStr) {
        shouldTrigger = true;
      }
    } else if (rem.scheduleType === 'weekly') {
      const days = Array.isArray(rem.daysOfWeek) ? rem.daysOfWeek : [];
      if (days.includes(now.dayOfWeek) && rem.time === now.timeStr) {
        shouldTrigger = true;
      }
    } else if (rem.scheduleType === 'interval') {
      const interval = Math.max(1, parseInt(rem.intervalHours || 1, 10));
      if (now.minuteNum === 0 && now.hourNum % interval === 0) {
        shouldTrigger = true;
      }
    }

    if (shouldTrigger) {
      rem.lastTriggered = now.minuteKey;
      if (rem.scheduleType === 'once') rem.active = false;
      dbChanged = true;

      const jid = formatJid(rem.target || db.settings.adminPhone);
      if (jid) {
        try {
          await sock.sendMessage(jid, { text: rem.message });
          addLog('success', `Pengingat "${rem.title}" terkirim ke ${jid.split('@')[0]}`);
        } catch (err) {
          addLog('error', `Gagal kirim pengingat "${rem.title}": ${err.message}`);
        }
      }
    }
  }

  // 2. Cek Pengingat Deadline Pekerjaan
  for (const task of db.tasks) {
    if (
      task.status !== 'Selesai' &&
      task.remindAtDeadline &&
      !task.reminded &&
      task.deadline
    ) {
      // Format deadline dari input datetime-local: "YYYY-MM-DDTHH:mm"
      const formattedDeadline = task.deadline.replace('T', ' ');
      if (now.minuteKey >= formattedDeadline) {
        task.reminded = true;
        dbChanged = true;

        const jid = formatJid(task.targetPhone || db.settings.adminPhone);
        if (jid) {
          const textMsg =
            `🚨 *PENGINGAT DEADLINE PEKERJAAN*\n\n` +
            `📌 *Tugas:* ${task.title}\n` +
            `⚡ *Prioritas:* ${task.priority}\n` +
            `🕒 *Deadline:* ${formattedDeadline}\n` +
            (task.description ? `📝 *Catatan:* ${task.description}\n` : '') +
            `\nSegera selesaikan atau update status di Dashboard Web.`;

          try {
            await sock.sendMessage(jid, { text: textMsg });
            addLog('success', `Notifikasi deadline "${task.title}" terkirim!`);
          } catch (err) {
            addLog('error', `Gagal kirim deadline "${task.title}": ${err.message}`);
          }
        }
      }
    }
  }

  if (dbChanged) {
    saveDB();
    io.emit('db:updated', db);
  }
}, 15000); // Dicek setiap 15 detik

// ==========================================
// MIDDLEWARE & API ROUTES
// ==========================================
function requireAuth(req, res, next) {
  const token = req.headers['x-auth-token'];
  if (!token || !activeTokens.has(token)) {
    return res.status(401).json({ success: false, message: 'Sesi tidak valid, silakan login ulang.' });
  }
  next();
}

app.get('/ping', (req, res) => {
  res.status(200).send('OK');
});
app.post('/api/login', (req, res) => {
  const { password } = req.body;
  if (password === ADMIN_PASSWORD) {
    const token = crypto.randomBytes(24).toString('hex');
    activeTokens.add(token);
    return res.json({ success: true, token });
  }
  return res.status(401).json({ success: false, message: 'Password salah!' });
});

app.get('/api/state', requireAuth, (req, res) => {
  res.json({
    success: true,
    waStatus,
    qrDataUrl,
    botInfo,
    db,
    logs: activityLogs
  });
});

// Pairing Code Request
app.post('/api/wa/pairing', requireAuth, async (req, res) => {
  const { phone } = req.body;
  let cleanPhone = (phone || '').replace(/\D/g, '');
  if (cleanPhone.startsWith('0')) cleanPhone = '62' + cleanPhone.slice(1);

  if (!cleanPhone || cleanPhone.length < 10) {
    return res.status(400).json({ success: false, message: 'Nomor WhatsApp tidak valid.' });
  }

  try {
    if (fs.existsSync(AUTH_FOLDER)) {
      fs.rmSync(AUTH_FOLDER, { recursive: true, force: true });
    }
    pendingPairingPhone = cleanPhone;

    const resultPromise = new Promise((resolve) => {
      pairingResolver = resolve;
      setTimeout(() => {
        if (pairingResolver) {
          pairingResolver({ success: false, message: 'Timeout meminta pairing code, coba lagi.' });
          pairingResolver = null;
        }
      }, 20000);
    });

    if (sock) {
      try { sock.end(); } catch {}
    }
    isStarting = false;
    startWhatsApp();

    const result = await resultPromise;
    return res.json(result);
  } catch (err) {
    return res.status(500).json({ success: false, message: err.message });
  }
});

// Logout / Reset Sesi WA
app.post('/api/wa/logout', requireAuth, async (req, res) => {
  try {
    if (sock) {
      try { await sock.logout(); } catch {}
      try { sock.end(); } catch {}
    }
    if (fs.existsSync(AUTH_FOLDER)) {
      fs.rmSync(AUTH_FOLDER, { recursive: true, force: true });
    }
    waStatus = 'disconnected';
    qrDataUrl = null;
    botInfo = null;
    broadcastState();
    isStarting = false;
    setTimeout(startWhatsApp, 1000);
    addLog('warn', 'Sesi WhatsApp di-reset manual.');
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// Kirim Pesan Manual / Test
app.post('/api/wa/send-test', requireAuth, async (req, res) => {
  if (waStatus !== 'connected' || !sock) {
    return res.status(400).json({ success: false, message: 'WhatsApp belum terhubung!' });
  }
  const { target, message } = req.body;
  const jid = formatJid(target);
  if (!jid || !message) {
    return res.status(400).json({ success: false, message: 'Nomor tujuan dan pesan wajib diisi.' });
  }
  try {
    await sock.sendMessage(jid, { text: message });
    addLog('success', `Pesan manual terkirim ke ${jid.split('@')[0]}`);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// Ambil Daftar Grup WA
app.get('/api/wa/groups', requireAuth, async (req, res) => {
  if (waStatus !== 'connected' || !sock) {
    return res.status(400).json({ success: false, message: 'WhatsApp belum terhubung!' });
  }
  try {
    const groupsObj = await sock.groupFetchAllParticipating();
    const groups = Object.values(groupsObj).map((g) => ({
      id: g.id,
      subject: g.subject,
      size: g.participants?.length || 0
    }));
    res.json({ success: true, groups });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// CRUD TASKS (PEKERJAAN)
app.post('/api/tasks', requireAuth, (req, res) => {
  const newTask = {
    id: 'tsk-' + Date.now(),
    title: req.body.title || 'Tanpa Judul',
    description: req.body.description || '',
    priority: req.body.priority || 'Sedang',
    status: req.body.status || 'Pending',
    deadline: req.body.deadline || '',
    targetPhone: req.body.targetPhone || '',
    remindAtDeadline: Boolean(req.body.remindAtDeadline),
    reminded: false,
    createdAt: new Date().toISOString()
  };
  db.tasks.unshift(newTask);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, task: newTask });
});

app.put('/api/tasks/:id', requireAuth, (req, res) => {
  const idx = db.tasks.findIndex((t) => t.id === req.params.id);
  if (idx === -1) return res.status(404).json({ success: false, message: 'Tugas tidak ditemukan' });

  const oldDeadline = db.tasks[idx].deadline;
  const newDeadline = req.body.deadline !== undefined ? req.body.deadline : oldDeadline;

  db.tasks[idx] = {
    ...db.tasks[idx],
    ...req.body,
    // Reset status reminded jika deadline diubah ke waktu baru
    reminded: newDeadline !== oldDeadline ? false : (req.body.reminded ?? db.tasks[idx].reminded)
  };
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, task: db.tasks[idx] });
});

app.delete('/api/tasks/:id', requireAuth, (req, res) => {
  db.tasks = db.tasks.filter((t) => t.id !== req.params.id);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true });
});

// CRUD REMINDERS (PENGINGAT)
app.post('/api/reminders', requireAuth, (req, res) => {
  const newRem = {
    id: 'rem-' + Date.now(),
    title: req.body.title || 'Pengingat Baru',
    message: req.body.message || '',
    target: req.body.target || '',
    scheduleType: req.body.scheduleType || 'daily',
    date: req.body.date || '',
    time: req.body.time || '08:00',
    daysOfWeek: Array.isArray(req.body.daysOfWeek) ? req.body.daysOfWeek : [1, 2, 3, 4, 5],
    intervalHours: parseInt(req.body.intervalHours || 2, 10),
    active: req.body.active !== undefined ? Boolean(req.body.active) : true,
    lastTriggered: ''
  };
  db.reminders.unshift(newRem);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, reminder: newRem });
});

app.put('/api/reminders/:id', requireAuth, (req, res) => {
  const idx = db.reminders.findIndex((r) => r.id === req.params.id);
  if (idx === -1) return res.status(404).json({ success: false, message: 'Pengingat tidak ditemukan' });

  db.reminders[idx] = {
    ...db.reminders[idx],
    ...req.body,
    lastTriggered: '' // Reset agar jadwal baru bisa langsung berjalan sesuai jam editan
  };
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, reminder: db.reminders[idx] });
});

app.post('/api/reminders/:id/trigger', requireAuth, async (req, res) => {
  if (waStatus !== 'connected' || !sock) {
    return res.status(400).json({ success: false, message: 'WhatsApp belum terhubung!' });
  }
  const rem = db.reminders.find((r) => r.id === req.params.id);
  if (!rem) return res.status(404).json({ success: false, message: 'Pengingat tidak ditemukan' });

  const jid = formatJid(rem.target || db.settings.adminPhone);
  if (!jid) return res.status(400).json({ success: false, message: 'Nomor tujuan belum diatur!' });

  try {
    await sock.sendMessage(jid, { text: rem.message });
    addLog('success', `Test kirim pengingat "${rem.title}" ke ${jid.split('@')[0]}`);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.delete('/api/reminders/:id', requireAuth, (req, res) => {
  db.reminders = db.reminders.filter((r) => r.id !== req.params.id);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true });
});

// CRUD AUTO-REPLIES
app.post('/api/autoreplies', requireAuth, (req, res) => {
  const newRule = {
    id: 'ar-' + Date.now(),
    keyword: req.body.keyword || '',
    matchType: req.body.matchType || 'contains',
    response: req.body.response || '',
    active: req.body.active !== undefined ? Boolean(req.body.active) : true
  };
  db.autoReplies.unshift(newRule);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, rule: newRule });
});

app.put('/api/autoreplies/:id', requireAuth, (req, res) => {
  const idx = db.autoReplies.findIndex((a) => a.id === req.params.id);
  if (idx === -1) return res.status(404).json({ success: false, message: 'Aturan tidak ditemukan' });
  db.autoReplies[idx] = { ...db.autoReplies[idx], ...req.body };
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true, rule: db.autoReplies[idx] });
});

app.delete('/api/autoreplies/:id', requireAuth, (req, res) => {
  db.autoReplies = db.autoReplies.filter((a) => a.id !== req.params.id);
  saveDB();
  io.emit('db:updated', db);
  res.json({ success: true });
});

// UPDATE SETTINGS
app.put('/api/settings', requireAuth, (req, res) => {
  db.settings = { ...db.settings, ...req.body };
  saveDB();
  io.emit('db:updated', db);
  addLog('info', 'Pengaturan sistem diperbarui.');
  res.json({ success: true, settings: db.settings });
});

httpServer.listen(PORT, () => {
  console.log(`=================================================`);
  console.log(`🚀 Server Web Bot WA berjalan di port ${PORT}`);
  console.log(`🌐 Buka di browser: http://localhost:${PORT}`);
  console.log(`=================================================`);
  startWhatsApp();
});