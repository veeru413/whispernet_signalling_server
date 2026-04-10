const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const admin = require('firebase-admin');
const cors = require('cors');
const Turn = require('node-turn');
require('dotenv').config();

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

// ── START LOCAL TURN SERVER ──
const turnServer = new Turn({
  listeningPort: 3478,
  authMechanism: 'long-term',
  credentials: {
    'liveuser': 'livepass123'   // username: password
  },
  debugLevel: 'OFF',
  relayIps: ['0.0.0.0'],       // relay on all interfaces
  minPort: 49152,
  maxPort: 65535,
});
turnServer.start();
console.log('TURN server running on port 3478');

// ── FIREBASE ADMIN ──
const serviceAccount = require('./serviceAccountKey.json');
admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
const db = admin.firestore();

const onlineUsers = new Map();

// ── ENDPOINT: return ICE config to Flutter app ──
app.get('/ice-config', (req, res) => {
  res.json({
    iceServers: [
      { urls: 'stun:stun.l.google.com:19302' },
      {
        urls: `turn:${process.env.SERVER_IP || 'localhost'}:3478`,
        username: 'liveuser',
        credential: 'livepass123',
      }
    ]
  });
});

io.on('connection', (socket) => {
  console.log('New connection:', socket.id);

  socket.on('user_online', async ({ email, encryptedIP, publicKey }) => {
    onlineUsers.set(email, socket.id);
    socket.userEmail = email;
    await db.collection('users').doc(email).set({
      encryptedIP,
      publicKey,
      isOnline: true,
      lastSeen: admin.firestore.FieldValue.serverTimestamp(),
      socketId: socket.id
    }, { merge: true });
    io.emit('status_update', { email, isOnline: true });
    console.log(`${email} is now online`);
  });

  socket.on('get_user', async ({ targetEmail }, callback) => {
    const doc = await db.collection('users').doc(targetEmail).get();
    if (doc.exists) callback({ success: true, data: doc.data() });
    else callback({ success: false, error: 'User not found' });
  });

  socket.on('call_offer', ({ targetEmail, offer, fromEmail }) => {
    const targetSocket = onlineUsers.get(targetEmail);
    if (targetSocket) io.to(targetSocket).emit('incoming_call', { offer, fromEmail });
    else socket.emit('user_offline', { email: targetEmail });
  });

  socket.on('call_answer', ({ targetEmail, answer }) => {
    const targetSocket = onlineUsers.get(targetEmail);
    if (targetSocket) io.to(targetSocket).emit('call_answered', { answer });
  });

  // ── FIXED: buffer ICE candidates until peer is ready ──
  socket.on('ice_candidate', ({ targetEmail, candidate }) => {
    const targetSocket = onlineUsers.get(targetEmail);
    if (targetSocket) {
      io.to(targetSocket).emit('ice_candidate', { candidate });
    } else {
      // Buffer up to 50 candidates if peer socket not found yet
      if (!socket.iceCandidateBuffer) socket.iceCandidateBuffer = {};
      if (!socket.iceCandidateBuffer[targetEmail]) socket.iceCandidateBuffer[targetEmail] = [];
      if (socket.iceCandidateBuffer[targetEmail].length < 50) {
        socket.iceCandidateBuffer[targetEmail].push(candidate);
      }
    }
  });

  socket.on('ready_for_candidates', ({ fromEmail }) => {
    // Flush buffered candidates when peer signals ready
    onlineUsers.forEach((socketId, email) => {
      const peerSocket = io.sockets.sockets.get(socketId);
      if (peerSocket?.iceCandidateBuffer?.[fromEmail]) {
        peerSocket.iceCandidateBuffer[fromEmail].forEach(candidate => {
          socket.emit('ice_candidate', { candidate });
        });
        delete peerSocket.iceCandidateBuffer[fromEmail];
      }
    });
  });

  socket.on('message_ack', ({ targetEmail, messageId }) => {
    const targetSocket = onlineUsers.get(targetEmail);
    if (targetSocket) io.to(targetSocket).emit('message_delivered', { messageId });
  });

  socket.on('disconnect', async () => {
    const email = socket.userEmail;
    if (email) {
      onlineUsers.delete(email);
      await db.collection('users').doc(email).update({
        isOnline: false,
        lastSeen: admin.firestore.FieldValue.serverTimestamp()
      }).catch(() => {});
      io.emit('status_update', { email, isOnline: false });
      console.log(`${email} went offline`);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Signaling server running on port ${PORT}`));