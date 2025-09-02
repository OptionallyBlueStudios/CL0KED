const WebSocket = require('ws');
const http = require('http');

const server = http.createServer();
const wss = new WebSocket.Server({ server });

// Store rooms and users
const rooms = new Map(); // roomId -> Set of websockets
const users = new Map(); // websocket -> { name, roomId }

// Helper function to generate room code
function generateRoomCode() {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  let result = '';
  for (let i = 0; i < 6; i++) {
    result += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return result;
}

// Helper function to broadcast to room
function broadcastToRoom(roomId, message, excludeWs = null) {
  const roomClients = rooms.get(roomId);
  if (roomClients) {
    roomClients.forEach((client) => {
      if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
        client.send(JSON.stringify(message));
      }
    });
  }
}

// Helper function to get room members count
function getRoomMemberCount(roomId) {
  const roomClients = rooms.get(roomId);
  return roomClients ? roomClients.size : 0;
}

// Helper function to check if name is taken in a room
function isNameTakenInRoom(roomId, name) {
  const roomClients = rooms.get(roomId);
  if (!roomClients) return false;
  
  for (const client of roomClients) {
    const user = users.get(client);
    if (user && user.name.toLowerCase() === name.toLowerCase()) {
      return true;
    }
  }
  return false;
}

wss.on('connection', (ws) => {
  console.log('Client connected');

  ws.on('message', (data) => {
    try {
      const message = JSON.parse(data.toString());
      
      switch (message.type) {
        case 'join':
          const { name, roomId } = message;
          
          // Check if name is already taken in the room
          if (isNameTakenInRoom(roomId, name)) {
            ws.send(JSON.stringify({
              type: 'name_taken'
            }));
            return;
          }
          
          // Store user info
          users.set(ws, { name, roomId });
          
          // Add to room
          if (!rooms.has(roomId)) {
            rooms.set(roomId, new Set());
          }
          rooms.get(roomId).add(ws);
          
          // Send join confirmation
          ws.send(JSON.stringify({
            type: 'joined',
            roomId: roomId,
            memberCount: getRoomMemberCount(roomId)
          }));
          
          // Notify others in room
          broadcastToRoom(roomId, {
            type: 'user_joined',
            name: name,
            memberCount: getRoomMemberCount(roomId)
          }, ws);
          
          console.log(`${name} joined room ${roomId}`);
          break;
          
        case 'create_room':
          const roomCode = generateRoomCode();
          ws.send(JSON.stringify({
            type: 'room_created',
            roomCode: roomCode
          }));
          console.log(`Room created: ${roomCode}`);
          break;
          
        case 'chat_message':
          const user = users.get(ws);
          if (user) {
            broadcastToRoom(user.roomId, {
              type: 'chat_message',
              name: user.name,
              message: message.message,
              timestamp: new Date().toISOString()
            }, ws);
          }
          break;
      }
    } catch (error) {
      console.error('Error parsing message:', error);
    }
  });

  ws.on('close', () => {
    const user = users.get(ws);
    if (user) {
      const { name, roomId } = user;
      
      // Remove from room
      const roomClients = rooms.get(roomId);
      if (roomClients) {
        roomClients.delete(ws);
        
        // Notify others in room
        broadcastToRoom(roomId, {
          type: 'user_left',
          name: name,
          memberCount: getRoomMemberCount(roomId)
        });
        
        // Clean up empty room
        if (roomClients.size === 0) {
          rooms.delete(roomId);
        }
      }
      
      // Remove user
      users.delete(ws);
      console.log(`${name} left room ${roomId}`);
    }
    console.log('Client disconnected');
  });
});

server.listen(3000, '0.0.0.0', () => {
  console.log('WebSocket server started on ws://localhost:3000');
});