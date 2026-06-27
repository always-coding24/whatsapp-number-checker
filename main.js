// server.js
/**
 * WhatsApp Number Checker with Telegram Bot
 * 
 * Install dependencies:
 * npm install @whiskeysockets/baileys express fs-extra pino node-cache node-telegram-bot-api axios
 * 
 * Run:
 * node server.js
 * 
 * Features:
 * - Auto-reconnect on restart
 * - Pair WhatsApp sessions via /pair command
 * - Check numbers via Telegram bot (text or file upload)
 * - Concurrent checking for maximum speed
 * - Caching for existed numbers
 */

const fs = require('fs');
const fsExtra = require('fs-extra');
const path = require('path');
const pino = require('pino');
const NodeCache = require('node-cache');
const TelegramBot = require('node-telegram-bot-api');
const axios = require('axios');

const {
  default: makeWASocket,
  useMultiFileAuthState,
  delay,
  Browsers,
  makeCacheableSignalKeyStore,
  DisconnectReason,
  fetchLatestBaileysVersion
} = require('@whiskeysockets/baileys');

// ============ CONFIGURATION ============
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const SESSIONS_ROOT = path.join(__dirname, 'sessions');
const CACHE_FILE = path.join(__dirname, 'existed_numbers_cache.json');

// Checking settings - Maximum speed, no delays
const CHECK_CONCURRENCY = 70; // Max concurrent checks
const CHECK_TIMEOUT = 30000; // 30s timeout per check

// Telegram rate limit handling
const TELEGRAM_UPDATE_INTERVAL = 3000; // Update progress every 3 seconds minimum
const TELEGRAM_RETRY_DELAY = 5000; // Wait 5s on rate limit

// Pairing constants
const PAIR_ATTEMPTS = 4;
const PAIR_WAIT_MS = 1200;
const PAIR_INIT_WAIT_MS = 5000;
const MAX_515_RESTARTS = 5;
const RESTART_BACKOFF_MS = 3000;

// ============ SETUP ============
fsExtra.ensureDirSync(SESSIONS_ROOT);
const msgRetryCounterCache = new NodeCache();

// ============ CACHE SYSTEM ============
class ExistedNumberCache {
  constructor() {
    this.cache = new Set();
    this.load();
  }

  load() {
    try {
      if (fs.existsSync(CACHE_FILE)) {
        const data = JSON.parse(fs.readFileSync(CACHE_FILE, 'utf8'));
        this.cache = new Set(data);
        console.log(`📦 Loaded ${this.cache.size} existed numbers from cache`);
      }
    } catch (e) {
      console.error('Failed to load cache:', e);
    }
  }

  save() {
    try {
      fs.writeFileSync(CACHE_FILE, JSON.stringify([...this.cache]));
    } catch (e) {
      console.error('Failed to save cache:', e);
    }
  }

  has(number) {
    return this.cache.has(number);
  }

  add(number) {
    this.cache.add(number);
    this.save();
  }

  size() {
    return this.cache.size;
  }
}

const cache = new ExistedNumberCache();

// ============ TELEGRAM HELPER WITH RETRY ============
async function editMessageWithRetry(bot, text, options, retries = 3) {
  for (let i = 0; i < retries; i++) {
    try {
      await bot.editMessageText(text, options);
      return true;
    } catch (error) {
      if (error.response && error.response.statusCode === 429) {
        const retryAfter = error.response.body?.parameters?.retry_after || 5;
        console.log(`⏳ Telegram rate limit, waiting ${retryAfter}s...`);
        await new Promise(resolve => setTimeout(resolve, retryAfter * 1000));
        continue;
      }
      // Ignore message not modified errors
      if (error.message && error.message.includes('message is not modified')) {
        return false;
      }
      console.error('Telegram edit error:', error.message);
      return false;
    }
  }
  return false;
}

// ============ HELPERS ============
function sanitizeNumber(raw) {
  return (raw || '').toString().replace(/\D/g, '');
}

function sessionDirFor(number) {
  return path.join(SESSIONS_ROOT, number);
}

function formatPairingCode(code) {
  if (!code || typeof code !== 'string') return code;
  const compact = code.replace(/\s+/g, '');
  const groups = compact.match(/.{1,4}/g);
  return groups ? groups.join('-') : compact;
}

function extractNumbers(text) {
  const phoneSliceRe = /\+?[0-9][0-9\-\s\(\)]{5,}[0-9]/g;
  const minDigits = 7;
  const maxDigits = 15;
  
  const matches = text.match(phoneSliceRe) || [];
  const cleaned = [];
  
  for (const m of matches) {
    const digits = m.replace(/\D/g, '');
    if (digits.length >= minDigits && digits.length <= maxDigits) {
      cleaned.push(digits);
    }
  }
  
  // Extract additional pure digit sequences
  const extra = text.match(/\d{7,15}/g) || [];
  for (const e of extra) {
    if (!cleaned.includes(e)) {
      cleaned.push(e);
    }
  }
  
  // Remove duplicates while maintaining order
  return [...new Set(cleaned)];
}

// ============ WHATSAPP CLIENT ============
const activeSessions = new Map();

class WhatsAppClient {
  constructor(phone) {
    this.phone = phone;
    this.sessionDir = sessionDirFor(phone);
    this.sock = null;
    this.state = null;
    this.saveCreds = null;
    this.logger = pino({ level: 'silent' });
    this.sessionReady = false;
    this._515RestartCount = 0;
    this._starting = false;
    this.shouldReconnect = true;
    this.lastQr = null;
  }

  async start() {
    if (this._starting) {
      console.log(`[${this.phone}] start() already running`);
      return this;
    }
    this._starting = true;

    try {
      if (this.sock) {
        try { this.sock.ev.removeAllListeners(); } catch (e) {}
        try { this.sock.end(); } catch (e) {}
        this.sock = null;
      }

      fsExtra.ensureDirSync(this.sessionDir);
      const { state, saveCreds } = await useMultiFileAuthState(this.sessionDir);
      this.state = state;
      this.saveCreds = saveCreds;

      let version;
      try {
        version = (await fetchLatestBaileysVersion())?.version;
        console.log(`[${this.phone}] WA version: ${version}`);
      } catch (e) {
        console.warn(`[${this.phone}] Version fetch failed:`, e?.message);
      }

      const sock = makeWASocket({
        auth: {
          creds: state.creds,
          keys: makeCacheableSignalKeyStore(state.keys, this.logger)
        },
        printQRInTerminal: false,
        logger: this.logger,
        browser: Browsers.macOS('Safari'),
        markOnlineOnConnect: false,
        msgRetryCounterCache,
        version,
        getMessage: async () => ({ conversation: '' })
      });

      this.sock = sock;

      sock.ev.on('creds.update', async () => {
        try { await saveCreds(); } catch (e) {}
      });

      sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;
        
        if (qr) {
            this.lastQr = qr;
        }
        
        if (connection === 'open') {
          const hasMe = Boolean(this.state?.creds?.me?.id);
          let hasMoreFiles = false;
          try {
            const files = fs.readdirSync(this.sessionDir);
            hasMoreFiles = files.some(f => f !== 'creds.json');
          } catch (e) {}

          if (hasMe && hasMoreFiles) {
            this.sessionReady = true;
            console.log(`✅ [${this.phone}] Session ready and connected`);
          } else {
            setTimeout(() => {
              try {
                const files = fs.readdirSync(this.sessionDir);
                const ok = files.some(f => f !== 'creds.json') && Boolean(this.state?.creds?.me?.id);
                if (ok) {
                  this.sessionReady = true;
                  console.log(`✅ [${this.phone}] Session ready (delayed)`);
                }
              } catch (e) {}
            }, 2500);
          }

          activeSessions.set(this.phone, this);
          this._515RestartCount = 0;
        } else if (connection === 'close') {
          const reason = lastDisconnect?.error?.output?.statusCode;
          console.log(`[${this.phone}] Connection closed: ${reason}`);

          // Handle 515 stream error
          if (reason === 515) {
            this._515RestartCount++;
            try { this.sock.end(); } catch (e) {}
            activeSessions.delete(this.phone);
            this.sessionReady = false;

            if (this._515RestartCount <= MAX_515_RESTARTS && this.shouldReconnect) {
              const backoff = RESTART_BACKOFF_MS * this._515RestartCount;
              console.log(`[${this.phone}] Restarting in ${backoff}ms (${this._515RestartCount}/${MAX_515_RESTARTS})`);
              setTimeout(() => this.start(), backoff);
            } else {
              console.error(`[${this.phone}] Max restarts reached or reconnect disabled`);
            }
            return;
          }

          // Handle logout
          if (reason === DisconnectReason.loggedOut) {
            console.log(`[${this.phone}] Logged out by WhatsApp`);
            this.sessionReady = false;
            this.shouldReconnect = false;
            try { this.sock.end(); } catch (e) {}
            activeSessions.delete(this.phone);
            return;
          }

          // Auto-reconnect for other disconnections
          if (this.shouldReconnect && reason !== DisconnectReason.loggedOut) {
            console.log(`[${this.phone}] Reconnecting in 5 seconds...`);
            this.sessionReady = false;
            activeSessions.delete(this.phone);
            setTimeout(() => this.start(), 5000);
          } else {
            this.sessionReady = false;
            activeSessions.delete(this.phone);
          }
        }
      });

      console.log(`[${this.phone}] Waiting ${PAIR_INIT_WAIT_MS}ms before pairing...`);
      await delay(PAIR_INIT_WAIT_MS);

      activeSessions.set(this.phone, this);
      return this;
    } finally {
      this._starting = false;
    }
  }

  async stop() {
    this.shouldReconnect = false;
    try { if (this.sock) this.sock.ev.removeAllListeners(); } catch (e) {}
    try { if (this.sock) this.sock.end(); } catch (e) {}
    this.sessionReady = false;
    activeSessions.delete(this.phone);
  }

  async checkNumber(number) {
    if (!this.sessionReady || !this.sock) {
      throw new Error('Session not ready');
    }

    try {
      const result = await Promise.race([
        this.sock.onWhatsApp(number),
        new Promise((_, reject) => 
          setTimeout(() => reject(new Error('Timeout')), CHECK_TIMEOUT)
        )
      ]);

      const info = Array.isArray(result) ? result[0] : result;
      const exists = !!(info && info.exists === true);

      return {
        ok: true,
        number,
        exists,
        jid: info?.jid || null
      };
    } catch (error) {
      throw error;
    }
  }
}

// ============ AUTO-LOAD SESSIONS ON STARTUP ============
async function loadExistingSessions() {
  try {
    const folders = fs.readdirSync(SESSIONS_ROOT).filter(f => {
      const fullPath = path.join(SESSIONS_ROOT, f);
      return fs.statSync(fullPath).isDirectory();
    });

    console.log(`📂 Found ${folders.length} session folder(s)`);

    for (const folder of folders) {
      const credsPath = path.join(sessionDirFor(folder), 'creds.json');
      if (fs.existsSync(credsPath)) {
        try {
          const creds = JSON.parse(fs.readFileSync(credsPath, 'utf8'));
          if (creds.registered) {
            console.log(`♻️ Reconnecting session: ${folder}`);
            const client = new WhatsAppClient(folder);
            await client.start();
          }
        } catch (e) {
          console.error(`Failed to load session ${folder}:`, e.message);
        }
      }
    }
  } catch (e) {
    console.error('Error loading existing sessions:', e);
  }
}

// ============ PAIRING HANDLER ============
async function pairNumber(rawNumber) {
  const number = sanitizeNumber(rawNumber);
  if (!number) {
    throw new Error('Invalid phone number');
  }

  let client;
  if (activeSessions.has(number)) {
    client = activeSessions.get(number);
    if (client.state?.creds?.registered) {
      return { status: 'registered', message: `Already registered: ${number}` };
    }
  } else {
    client = new WhatsAppClient(number);
  }

  await client.start();

  if (client.state?.creds?.registered) {
    return { status: 'registered', message: `Session already registered: ${number}` };
  }

  // Request pairing code with retries
  let pairingCode = null;
  for (let i = 0; i < PAIR_ATTEMPTS; i++) {
    try {
      pairingCode = await client.sock.requestPairingCode(number);
      if (pairingCode) break;
    } catch (err) {
      console.warn(`[PAIR][${number}] Attempt ${i+1} failed:`, err?.message);
      await delay(PAIR_WAIT_MS + i * 400);
    }
  }

  if (!pairingCode) {
    await client.stop();
    throw new Error('Could not request pairing code');
  }

  const formatted = formatPairingCode(String(pairingCode));
  return {
    status: 'code_generated',
    code: formatted,
    qr: client.lastQr,
    message: 'Enter this code in WhatsApp → Linked Devices → Link with phone number'
  };
}

// ============ BULK CHECKER ============
async function checkNumbersConcurrent(numbers, progressCallback) {
  const results = [];
  const sessionList = [...activeSessions.values()].filter(c => c.sessionReady);
  
  if (sessionList.length === 0) {
    throw new Error('No active sessions available. Please pair a session first with /pair command.');
  }

  let sessionIndex = 0;
  const checking = new Map();

  for (let i = 0; i < numbers.length; i++) {
    const number = numbers[i];
    
    // Check cache first
    if (cache.has(number)) {
      results.push({
        number,
        exists: true,
        cached: true,
        ok: true
      });
      if (progressCallback) progressCallback(results.length, numbers.length);
      continue;
    }

    // Get next session (round-robin)
    const session = sessionList[sessionIndex % sessionList.length];
    sessionIndex++;

    // Wait if we hit concurrency limit
    while (checking.size >= CHECK_CONCURRENCY) {
      await Promise.race([...checking.values()]);
    }

    const checkPromise = session.checkNumber(number)
      .then(result => {
        if (result.exists) {
          cache.add(number);
        }
        results.push({ ...result, cached: false });
        if (progressCallback) progressCallback(results.length, numbers.length);
        checking.delete(number);
        return result;
      })
      .catch(error => {
        results.push({
          number,
          ok: false,
          error: error.message,
          cached: false
        });
        if (progressCallback) progressCallback(results.length, numbers.length);
        checking.delete(number);
        return { number, ok: false };
      });

    checking.set(number, checkPromise);
  }

  // Wait for remaining
  await Promise.all([...checking.values()]);

  return results;
}

// ============ TELEGRAM BOT ============
const bot = new TelegramBot(TELEGRAM_BOT_TOKEN, { polling: true });

bot.onText(/\/start/, (msg) => {
  if (msg.chat.id.toString() !== process.env.OWNER_ID) return;
  const chatId = msg.chat.id;
  const cachedCount = cache.size();
  const activeCount = [...activeSessions.values()].filter(c => c.sessionReady).length;
  
  bot.sendMessage(chatId, 
    `Hi – send me one or more phone numbers!\n` +
    `I'll check whether they exist on WhatsApp.\n\n` +
    `You can:\n` +
    `• Send numbers directly in a message\n` +
    `• Upload a .txt file with numbers\n` +
    `• Paste CSV or any format\n\n` +
    `Examples:\n` +
    ` - 9779803756013\n` +
    ` - +1 (555) 123-4567, 0777-555-555\n\n` +
    `📦 Cached existed numbers: ${cachedCount}\n` +
    `🟢 Active sessions: ${activeCount}\n\n` +
    `To pair a new session: /pair <number>\n\n` +
    `Made by Israel Dev`
  );
});

bot.onText(/\/pair (.+)/, async (msg, match) => {
  if (msg.chat.id.toString() !== process.env.OWNER_ID) return;
  const chatId = msg.chat.id;
  const number = match[1];

  bot.sendMessage(chatId, `⏳ Pairing ${number}...`);

  try {
    const result = await pairNumber(number);
    
    if (result.status === 'code_generated') {
      bot.sendMessage(chatId, 
        `✨ Pairing code: *${result.code}*\n\n${result.message}`,
        { parse_mode: 'Markdown' }
      );
      if (result.qr) {
        try {
            const qrcodeImg = require('qrcode');
            const qrBuffer = await qrcodeImg.toBuffer(result.qr);
            await bot.sendPhoto(chatId, qrBuffer, { caption: '📱 *Scan this QR code* with your WhatsApp to connect!\n\n_You can use EITHER the QR code OR the pairing code._', parse_mode: 'Markdown' });
        } catch (e) {
            console.error('Failed to send QR image to Telegram:', e);
        }
      }
    } else {
      bot.sendMessage(chatId, result.message);
    }
  } catch (error) {
    bot.sendMessage(chatId, `❌ Error: ${error.message}`);
  }
});

bot.on('message', async (msg) => {
  if (msg.chat.id.toString() !== process.env.OWNER_ID) return;
  // Skip commands
  if (msg.text && msg.text.startsWith('/')) return;

  const chatId = msg.chat.id;
  let text = msg.text || '';

  // Handle document upload
  if (msg.document) {
    try {
      const file = await bot.getFile(msg.document.file_id);
      const fileUrl = `https://api.telegram.org/file/bot${TELEGRAM_BOT_TOKEN}/${file.file_path}`;
      
      console.log(`📥 Downloading file from: ${fileUrl}`);
      
      const response = await axios.get(fileUrl, { responseType: 'arraybuffer' });
      text = Buffer.from(response.data).toString('utf8');
      
      console.log(`📄 Read ${text.length} characters from file`);
    } catch (error) {
      console.error('File download error:', error);
      bot.sendMessage(chatId, `❌ Could not read the uploaded file: ${error.message}`);
      return;
    }
  }

  const numbers = extractNumbers(text);

  if (numbers.length === 0) {
    bot.sendMessage(chatId, 
      "I couldn't find any phone numbers. Try sending plain numbers or a .txt file."
    );
    return;
  }

  const statusMsg = await bot.sendMessage(chatId,
    `Found ${numbers.length} number(s).\n` +
    `Checking... ⏳\n` +
    `Progress: 0/${numbers.length}`
  );

  let lastUpdate = Date.now();
  let lastCount = 0;
  
  const updateProgress = async (completed, total) => {
    const now = Date.now();
    const timeSinceLastUpdate = now - lastUpdate;
    
    // Update only every 3 seconds OR when completed to avoid rate limits
    if (timeSinceLastUpdate >= TELEGRAM_UPDATE_INTERVAL || completed === total) {
      lastUpdate = now;
      lastCount = completed;
      
      const progressText = 
        `Found ${total} number(s).\n` +
        `Checking... ⏳\n` +
        `Progress: ${completed}/${total}`;
      
      await editMessageWithRetry(bot, progressText, {
        chat_id: chatId,
        message_id: statusMsg.message_id
      });
    }
  };

  try {
    const results = await checkNumbersConcurrent(numbers, updateProgress);

    const existedNumbers = [];
    const notExistedNumbers = [];
    const errorNumbers = [];
    let cachedCount = 0;

    for (const r of results) {
      if (r.cached) cachedCount++;

      if (r.ok && r.exists) {
        existedNumbers.push(r.number);
      } else if (r.ok && !r.exists) {
        notExistedNumbers.push(r.number);
      } else {
        errorNumbers.push(r.number);
      }
    }

    const cacheInfo = cachedCount > 0 ? `📦 From cache: ${cachedCount}\n` : '';
    const summary = 
      `✨ Done! Results:\n` +
      `Total: ${numbers.length}\n` +
      `✅ Exist: ${existedNumbers.length}\n` +
      `❌ Don't exist: ${notExistedNumbers.length}\n` +
      `⚠️ Errors: ${errorNumbers.length}\n` +
      `${cacheInfo}\n` +
      `Made by Israel Dev`;

    await editMessageWithRetry(bot, summary, {
      chat_id: chatId,
      message_id: statusMsg.message_id
    });

    // Send files
    if (existedNumbers.length > 0) {
      const content = existedNumbers.join('\n');
      const buffer = Buffer.from(content, 'utf8');
      await bot.sendDocument(chatId, buffer, {}, {
        filename: 'exists.txt',
        contentType: 'text/plain',
        caption: `✅ ${existedNumbers.length} numbers exist on WhatsApp`
      });
    }

    if (notExistedNumbers.length > 0) {
      const content = notExistedNumbers.join('\n');
      const buffer = Buffer.from(content, 'utf8');
      await bot.sendDocument(chatId, buffer, {}, {
        filename: 'unexisted_numbers.txt',
        contentType: 'text/plain',
        caption: `❌ ${notExistedNumbers.length} numbers don't exist on WhatsApp`
      });
    }

    if (errorNumbers.length > 0) {
      const content = errorNumbers.join('\n');
      const buffer = Buffer.from(content, 'utf8');
      await bot.sendDocument(chatId, buffer, {}, {
        filename: 'errors.txt',
        contentType: 'text/plain',
        caption: `⚠️ ${errorNumbers.length} numbers had errors during checking`
      });
    }

  } catch (error) {
    console.error('Check error:', error);
    bot.sendMessage(chatId, `❌ Error: ${error.message}`);
  }
});

// ============ START BOT ============
(async () => {
  console.log(`📁 Sessions: ${SESSIONS_ROOT}`);
  console.log(`📦 Cache: ${cache.size()} numbers`);
  console.log(`🤖 Telegram bot active`);
  console.log(`⚡ Max concurrency: ${CHECK_CONCURRENCY}`);
  console.log(`\n♻️ Loading existing sessions...`);
  
  await loadExistingSessions();
  
  const activeCount = [...activeSessions.values()].filter(c => c.sessionReady).length;
  console.log(`\n✅ ${activeCount} session(s) active and ready`);
  console.log(`\nTo pair a number, send: /pair 2347012345678`);
  console.log(`Made by Israel Dev\n`);
})();