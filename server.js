/**
 * ============================================
 * SIGNALING SERVER - WebRTC P2P Connection
 * ============================================
 * 
 * This server provides WebSocket signaling for WebRTC connections.
 * It does NOT store any files or messages - only helps peers find each other.
 * 
 * Features:
 * - Session ID generation
 * - WebRTC offer/answer relay
 * - ICE candidate relay
 * - Automatic session cleanup
 * - In-memory only (no database)
 */

const WebSocket = require('ws');
const http = require('http');
const { generateUniqueSessionId, validateSessionId } = require('./utils/idGenerator');

// ============================================
// CONFIGURATION
// ============================================

const PORT = process.env.PORT || 3000;
const SESSION_TIMEOUT = 30 * 60 * 1000; // 30 minutes
const HEARTBEAT_INTERVAL = 30000; // 30 seconds
const CLEANUP_INTERVAL = 60000; // 1 minute

// ============================================
// STATE MANAGEMENT (In-Memory Only)
// ============================================

/**
 * Sessions Map Structure:
 * {
 *   sessionId: {
 *     ws: WebSocket,
 *     peerId: string | null,
 *     createdAt: timestamp,
 *     lastActivity: timestamp,
 *     isAlive: boolean
 *   }
 * }
 */
const sessions = new Map();

// Statistics for monitoring
const stats = {
    totalConnections: 0,
    activeConnections: 0,
    totalSessions: 0,
    activeSessions: 0,
    messagesRelayed: 0
};

// ============================================
// HTTP SERVER
// ============================================

const server = http.createServer((req, res) => {
    // Health check endpoint
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            status: 'healthy',
            uptime: process.uptime(),
            stats: {
                ...stats,
                activeSessions: sessions.size
            }
        }));
        return;
    }
    
    // Default response
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(`
        <!DOCTYPE html>
        <html>
        <head>
            <title>SecureShare Signaling Server</title>
            <style>
                body {
                    font-family: system-ui, -apple-system, sans-serif;
                    max-width: 800px;
                    margin: 50px auto;
                    padding: 20px;
                    background: #f5f5f5;
                }
                .container {
                    background: white;
                    padding: 40px;
                    border-radius: 12px;
                    box-shadow: 0 2px 10px rgba(0,0,0,0.1);
                }
                h1 { color: #667eea; margin-top: 0; }
                .status { 
                    display: inline-block;
                    padding: 8px 16px;
                    background: #4ade80;
                    color: white;
                    border-radius: 6px;
                    font-weight: 600;
                    margin-bottom: 20px;
                }
                .stats {
                    background: #f9fafb;
                    padding: 20px;
                    border-radius: 8px;
                    margin-top: 20px;
                }
                .stat-item {
                    display: flex;
                    justify-content: space-between;
                    padding: 8px 0;
                    border-bottom: 1px solid #e5e7eb;
                }
                .stat-item:last-child { border-bottom: none; }
                .stat-label { font-weight: 500; color: #6b7280; }
                .stat-value { font-weight: 700; color: #111827; }
                code {
                    background: #f3f4f6;
                    padding: 2px 6px;
                    border-radius: 4px;
                    font-family: 'Courier New', monospace;
                }
            </style>
        </head>
        <body>
            <div class="container">
                <h1>🔒 SecureShare Signaling Server</h1>
                <div class="status">✓ Server Running</div>
                
                <p>This is a WebSocket signaling server for SecureShare P2P platform.</p>
                
                <div class="stats">
                    <h3 style="margin-top: 0;">Server Statistics</h3>
                    <div class="stat-item">
                        <span class="stat-label">Active Sessions</span>
                        <span class="stat-value">${sessions.size}</span>
                    </div>
                    <div class="stat-item">
                        <span class="stat-label">Total Connections</span>
                        <span class="stat-value">${stats.totalConnections}</span>
                    </div>
                    <div class="stat-item">
                        <span class="stat-label">Messages Relayed</span>
                        <span class="stat-value">${stats.messagesRelayed}</span>
                    </div>
                    <div class="stat-item">
                        <span class="stat-label">Uptime</span>
                        <span class="stat-value">${Math.floor(process.uptime())} seconds</span>
                    </div>
                </div>
                
                <h3>WebSocket Endpoint</h3>
                <p><code>ws://${req.headers.host || 'localhost:' + PORT}</code></p>
                
                <h3>Features</h3>
                <ul>
                    <li>✓ Zero-cost signaling</li>
                    <li>✓ No data storage</li>
                    <li>✓ Automatic session cleanup</li>
                    <li>✓ In-memory only</li>
                    <li>✓ WebRTC offer/answer relay</li>
                </ul>
                
                <p style="margin-top: 30px; color: #6b7280; font-size: 14px;">
                    <strong>Note:</strong> This server only relays signaling messages. 
                    All file transfers happen directly peer-to-peer with end-to-end encryption.
                </p>
            </div>
        </body>
        </html>
    `);
});

// ============================================
// WEBSOCKET SERVER
// ============================================

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
    stats.totalConnections++;
    stats.activeConnections++;
    
    console.log(`[${new Date().toISOString()}] New connection from ${req.socket.remoteAddress}`);
    
    // Generate unique session ID
    const sessionId = generateUniqueSessionId(sessions);
    
    // Create session
    const session = {
        ws: ws,
        peerId: null,
        createdAt: Date.now(),
        lastActivity: Date.now(),
        isAlive: true
    };
    
    sessions.set(sessionId, session);
    stats.totalSessions++;
    stats.activeSessions = sessions.size;
    
    // Send session ID to client
    sendMessage(ws, {
        type: 'session-created',
        sessionId: sessionId
    });
    
    console.log(`[${new Date().toISOString()}] Session created: ${sessionId}`);
    
    // Handle incoming messages
    ws.on('message', (data) => {
        handleMessage(sessionId, data);
    });
    
    // Handle connection close
    ws.on('close', () => {
        handleDisconnect(sessionId);
    });
    
    // Handle errors
    ws.on('error', (error) => {
        console.error(`[${new Date().toISOString()}] WebSocket error for ${sessionId}:`, error.message);
    });
    
    // Heartbeat - pong response
    ws.on('pong', () => {
        if (sessions.has(sessionId)) {
            sessions.get(sessionId).isAlive = true;
            sessions.get(sessionId).lastActivity = Date.now();
        }
    });
});

// ============================================
// MESSAGE HANDLING
// ============================================

/**
 * Handle incoming messages from clients
 */
function handleMessage(sessionId, data) {
    try {
        const message = JSON.parse(data);
        const session = sessions.get(sessionId);
        
        if (!session) {
            console.error(`Session not found: ${sessionId}`);
            return;
        }
        
        // Update last activity
        session.lastActivity = Date.now();
        
        console.log(`[${new Date().toISOString()}] Message from ${sessionId}: ${message.type}`);
        
        switch (message.type) {
            case 'offer':
                handleOffer(sessionId, message);
                break;
                
            case 'answer':
                handleAnswer(sessionId, message);
                break;
                
            case 'ice-candidate':
                handleIceCandidate(sessionId, message);
                break;
                
            default:
                console.warn(`Unknown message type: ${message.type}`);
        }
        
        stats.messagesRelayed++;
        
    } catch (error) {
        console.error(`[${new Date().toISOString()}] Error handling message:`, error.message);
        sendMessage(sessions.get(sessionId)?.ws, {
            type: 'error',
            message: 'Invalid message format'
        });
    }
}

/**
 * Handle WebRTC offer
 */
function handleOffer(fromId, message) {
    const { to, offer } = message;
    
    if (!validateSessionId(to)) {
        sendMessage(sessions.get(fromId)?.ws, {
            type: 'error',
            message: 'Invalid peer ID format'
        });
        return;
    }
    
    const targetSession = sessions.get(to);
    
    if (!targetSession) {
        sendMessage(sessions.get(fromId)?.ws, {
            type: 'peer-not-found',
            peerId: to
        });
        console.log(`[${new Date().toISOString()}] Peer not found: ${to}`);
        return;
    }
    
    // Store peer relationship
    sessions.get(fromId).peerId = to;
    
    // Forward offer to target peer
    sendMessage(targetSession.ws, {
        type: 'peer-offer',
        from: fromId,
        offer: offer
    });
    
    console.log(`[${new Date().toISOString()}] Offer relayed: ${fromId} → ${to}`);
}

/**
 * Handle WebRTC answer
 */
function handleAnswer(fromId, message) {
    const { to, answer } = message;
    
    const targetSession = sessions.get(to);
    
    if (!targetSession) {
        sendMessage(sessions.get(fromId)?.ws, {
            type: 'peer-not-found',
            peerId: to
        });
        return;
    }
    
    // Store peer relationship
    sessions.get(fromId).peerId = to;
    
    // Forward answer to initiator
    sendMessage(targetSession.ws, {
        type: 'peer-answer',
        from: fromId,
        answer: answer
    });
    
    console.log(`[${new Date().toISOString()}] Answer relayed: ${fromId} → ${to}`);
}

/**
 * Handle ICE candidate
 */
function handleIceCandidate(fromId, message) {
    const { to, candidate } = message;
    
    const targetSession = sessions.get(to);
    
    if (!targetSession) {
        // Silently ignore - peer might have disconnected
        return;
    }
    
    // Forward ICE candidate to peer
    sendMessage(targetSession.ws, {
        type: 'ice-candidate',
        from: fromId,
        candidate: candidate
    });
    
    console.log(`[${new Date().toISOString()}] ICE candidate relayed: ${fromId} → ${to}`);
}

/**
 * Handle client disconnect
 */
function handleDisconnect(sessionId) {
    const session = sessions.get(sessionId);
    
    if (session) {
        // Notify peer if connected
        if (session.peerId) {
            const peerSession = sessions.get(session.peerId);
            if (peerSession) {
                sendMessage(peerSession.ws, {
                    type: 'peer-disconnected',
                    peerId: sessionId
                });
            }
        }
        
        sessions.delete(sessionId);
        stats.activeConnections--;
        stats.activeSessions = sessions.size;
        
        console.log(`[${new Date().toISOString()}] Session disconnected: ${sessionId}`);
    }
}

// ============================================
// UTILITY FUNCTIONS
// ============================================

/**
 * Send message to WebSocket client
 */
function sendMessage(ws, message) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        try {
            ws.send(JSON.stringify(message));
        } catch (error) {
            console.error(`[${new Date().toISOString()}] Error sending message:`, error.message);
        }
    }
}

// ============================================
// CLEANUP & MAINTENANCE
// ============================================

/**
 * Heartbeat - Check for dead connections
 */
function heartbeat() {
    sessions.forEach((session, sessionId) => {
        if (session.isAlive === false) {
            console.log(`[${new Date().toISOString()}] Terminating inactive session: ${sessionId}`);
            session.ws.terminate();
            sessions.delete(sessionId);
            stats.activeConnections--;
            stats.activeSessions = sessions.size;
            return;
        }
        
        session.isAlive = false;
        session.ws.ping();
    });
}

/**
 * Cleanup expired sessions
 */
function cleanupSessions() {
    const now = Date.now();
    let cleaned = 0;
    
    sessions.forEach((session, sessionId) => {
        const age = now - session.createdAt;
        const inactivity = now - session.lastActivity;
        
        // Remove sessions older than SESSION_TIMEOUT or inactive for too long
        if (age > SESSION_TIMEOUT || inactivity > SESSION_TIMEOUT) {
            console.log(`[${new Date().toISOString()}] Cleaning up expired session: ${sessionId}`);
            
            if (session.ws.readyState === WebSocket.OPEN) {
                sendMessage(session.ws, {
                    type: 'session-expired',
                    message: 'Session expired due to inactivity'
                });
                session.ws.close();
            }
            
            sessions.delete(sessionId);
            stats.activeConnections--;
            cleaned++;
        }
    });
    
    if (cleaned > 0) {
        stats.activeSessions = sessions.size;
        console.log(`[${new Date().toISOString()}] Cleaned up ${cleaned} expired sessions`);
    }
}

// ============================================
// SCHEDULED TASKS
// ============================================

// Heartbeat every 30 seconds
setInterval(heartbeat, HEARTBEAT_INTERVAL);

// Cleanup every minute
setInterval(cleanupSessions, CLEANUP_INTERVAL);

// ============================================
// SERVER STARTUP
// ============================================

server.listen(PORT, () => {
    console.log('');
    console.log('╔════════════════════════════════════════════════╗');
    console.log('║   SecureShare Signaling Server                 ║');
    console.log('╚════════════════════════════════════════════════╝');
    console.log('');
    console.log(`🚀 Server running on port ${PORT}`);
    console.log(`📡 WebSocket endpoint: ws://localhost:${PORT}`);
    console.log(`🏥 Health check: http://localhost:${PORT}/health`);
    console.log('');
    console.log('📊 Configuration:');
    console.log(`   - Session timeout: ${SESSION_TIMEOUT / 1000 / 60} minutes`);
    console.log(`   - Heartbeat interval: ${HEARTBEAT_INTERVAL / 1000} seconds`);
    console.log(`   - Cleanup interval: ${CLEANUP_INTERVAL / 1000} seconds`);
    console.log('');
    console.log('✓ Server ready to accept connections');
    console.log('');
});

// ============================================
// GRACEFUL SHUTDOWN
// ============================================

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

function shutdown() {
    console.log('\n🛑 Shutting down server...');
    
    // Close all WebSocket connections
    sessions.forEach((session, sessionId) => {
        sendMessage(session.ws, {
            type: 'server-shutdown',
            message: 'Server is shutting down'
        });
        session.ws.close();
    });
    
    // Close WebSocket server
    wss.close(() => {
        console.log('✓ WebSocket server closed');
        
        // Close HTTP server
        server.close(() => {
            console.log('✓ HTTP server closed');
            console.log('👋 Goodbye!');
            process.exit(0);
        });
    });
    
    // Force exit after 10 seconds
    setTimeout(() => {
        console.error('❌ Forced shutdown');
        process.exit(1);
    }, 10000);
}

// ============================================
// ERROR HANDLING
// ============================================

process.on('uncaughtException', (error) => {
    console.error('[UNCAUGHT EXCEPTION]', error);
});

process.on('unhandledRejection', (reason, promise) => {
    console.error('[UNHANDLED REJECTION]', reason);
});