// WebRTC Signaling Server for P2P Streaming
// P2PDataSource ile uyumlu - Render.com için

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);

// WebSocket Server (P2PDataSource OkHttp WebSocket kullanıyor)
const wss = new WebSocket.Server({ 
  server,
  perMessageDeflate: false
});

// Store peers by streamId: streamId -> [peerIds]
const peers = new Map();

// Store WebSocket connections: peerId -> WebSocket
const sockets = new Map();

wss.on('connection', (ws, req) => {
  console.log('New WebSocket connection');
  
  let peerId = null;
  let streamId = null;
  
  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message.toString());
      const type = data.type;
      
      switch (type) {
        case 'register':
          peerId = data.peerId || `peer_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
          streamId = data.streamId;
          
          if (!streamId) {
            ws.send(JSON.stringify({ type: 'error', message: 'streamId is required' }));
            return;
          }
          
          console.log(`Peer ${peerId} registered for stream: ${streamId}`);
          
          // Store peer in stream
          if (!peers.has(streamId)) {
            peers.set(streamId, []);
          }
          
          const streamPeers = peers.get(streamId);
          if (!streamPeers.includes(peerId)) {
            streamPeers.push(peerId);
          }
          
          // Store WebSocket connection
          sockets.set(peerId, ws);
          
          // Send list of available peers (excluding self) - P2PDataSource formatı
          const availablePeers = streamPeers.filter(id => id !== peerId);
          ws.send(JSON.stringify({
            type: 'peers',
            data: {
              peerIds: availablePeers
            }
          }));
          
          console.log(`Stream ${streamId} now has ${streamPeers.length} peers`);
          break;
          
        case 'offer':
          // Forward SDP offer to target peer - P2PDataSource formatı
          const targetPeerId = data.to;
          const targetSocket = sockets.get(targetPeerId);
          
          if (targetSocket && targetSocket.readyState === WebSocket.OPEN) {
            console.log(`Forwarding offer from ${peerId || 'unknown'} to ${targetPeerId}`);
            targetSocket.send(JSON.stringify({
              type: 'offer',
              from: peerId || 'unknown',
              to: targetPeerId,
              data: data.data
            }));
          } else {
            console.warn(`Target peer ${targetPeerId} not found or not connected`);
            ws.send(JSON.stringify({ type: 'error', message: `Peer ${targetPeerId} not found` }));
          }
          break;
          
        case 'answer':
          // Forward SDP answer to target peer - P2PDataSource formatı
          const targetPeerIdForAnswer = data.to;
          const targetSocketForAnswer = sockets.get(targetPeerIdForAnswer);
          
          if (targetSocketForAnswer && targetSocketForAnswer.readyState === WebSocket.OPEN) {
            console.log(`Forwarding answer from ${peerId || 'unknown'} to ${targetPeerIdForAnswer}`);
            targetSocketForAnswer.send(JSON.stringify({
              type: 'answer',
              from: peerId || 'unknown',
              to: targetPeerIdForAnswer,
              data: data.data
            }));
          } else {
            console.warn(`Target peer ${targetPeerIdForAnswer} not found or not connected`);
            ws.send(JSON.stringify({ type: 'error', message: `Peer ${targetPeerIdForAnswer} not found` }));
          }
          break;
          
        case 'ice-candidate':
          // Forward ICE candidate to target peer - P2PDataSource formatı
          const targetPeerIdForCandidate = data.to;
          const targetSocketForCandidate = sockets.get(targetPeerIdForCandidate);
          
          if (targetSocketForCandidate && targetSocketForCandidate.readyState === WebSocket.OPEN) {
            console.log(`Forwarding ICE candidate from ${peerId || 'unknown'} to ${targetPeerIdForCandidate}`);
            targetSocketForCandidate.send(JSON.stringify({
              type: 'ice-candidate',
              from: peerId || 'unknown',
              to: targetPeerIdForCandidate,
              data: data.data
            }));
          } else {
            console.warn(`Target peer ${targetPeerIdForCandidate} not found or not connected`);
          }
          break;
      }
    } catch (error) {
      console.error('Error handling message:', error);
      ws.send(JSON.stringify({ type: 'error', message: error.message }));
    }
  });
  
  ws.on('close', () => {
    console.log(`Peer ${peerId || 'unknown'} disconnected`);
    
    if (streamId && peers.has(streamId)) {
      const streamPeers = peers.get(streamId);
      const index = streamPeers.indexOf(peerId);
      if (index > -1) {
        streamPeers.splice(index, 1);
      }
      
      // Remove stream if no peers left
      if (streamPeers.length === 0) {
        peers.delete(streamId);
      }
      
      console.log(`Stream ${streamId} now has ${streamPeers.length} peers`);
    }
    
    // Remove WebSocket connection
    if (peerId) {
      sockets.delete(peerId);
    }
  });
  
  ws.on('error', (error) => {
    console.error('WebSocket error:', error);
  });
});

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    activeStreams: peers.size,
    totalPeers: Array.from(peers.values()).reduce((sum, arr) => sum + arr.length, 0)
  });
});

// Get stats endpoint
app.get('/stats', (req, res) => {
  const stats = {
    activeStreams: peers.size,
    streams: {}
  };
  
  peers.forEach((peerIds, streamId) => {
    stats.streams[streamId] = {
      peerCount: peerIds.length,
      peers: peerIds
    };
  });
  
  res.json(stats);
});

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
  console.log(`🚀 WebRTC Signaling Server running on port ${PORT}`);
  console.log(`📡 WebSocket endpoint: ws://localhost:${PORT}`);
  console.log(`📊 Health check: http://localhost:${PORT}/health`);
  console.log(`📈 Stats: http://localhost:${PORT}/stats`);
});

