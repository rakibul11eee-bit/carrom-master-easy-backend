
require("dotenv").config();

const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const {
    initializeApp,
    applicationDefault,
    cert
} = require("firebase-admin/app");

const { getAuth } = require("firebase-admin/auth");
const { randomUUID } = require("crypto");

const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json());

// ========================================
// Firebase Admin Initialization
// ========================================

let firebaseReady = false;

try {
    if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {

        const serviceAccount = JSON.parse(
            process.env.FIREBASE_SERVICE_ACCOUNT_JSON
        );

        initializeApp({
            credential: cert(serviceAccount)
        });

        firebaseReady = true;

    } else if (process.env.GOOGLE_APPLICATION_CREDENTIALS) {

        initializeApp({
            credential: applicationDefault()
        });

        firebaseReady = true;
    }

    if (firebaseReady) {
        console.log("Firebase Admin initialized successfully.");
    } else {
        console.log("Firebase credentials not configured yet.");
    }

} catch (error) {
    console.error(
        "Firebase initialization failed:",
        error.message
    );
}

// ========================================
// Socket.IO Server
// ========================================

const io = new Server(server, {
    cors: {
        origin: process.env.CORS_ORIGIN || "*",
        methods: ["GET", "POST"]
    }
});

// ========================================
// Health Check
// ========================================

app.get("/", (req, res) => {

    res.json({
        status: "ok",
        service: "carrom-master-easy-backend",
        firebase: firebaseReady
            ? "connected"
            : "not configured"
    });

});

// ========================================
// Firebase Authentication Middleware
// ========================================

io.use(async (socket, next) => {

    try {

        if (!firebaseReady) {
            return next(
                new Error("Firebase Admin is not configured.")
            );
        }

        const token = socket.handshake.auth?.token;

        if (!token) {
            return next(
                new Error("Authentication token required.")
            );
        }

        const decodedToken =
            await getAuth().verifyIdToken(token);

        socket.user = {
            uid: decodedToken.uid,
            name: decodedToken.name || "Player",
            email: decodedToken.email || ""
        };

        next();

    } catch (error) {

        console.error(
            "Authentication error:",
            error.message
        );

        next(
            new Error("Firebase authentication failed.")
        );
    }

});

// ========================================
// Matchmaking Queue
// ========================================

const matchmakingQueue = [];
const activeRooms = new Map();

// ========================================
// Socket Connections
// ========================================

io.on("connection", (socket) => {

    console.log(
        "Player connected:",
        socket.user.uid
    );

    socket.emit("connected", {
        message: "Connected to Carrom Master Easy server",
        player: socket.user
    });

    // ------------------------------------
    // Find Match
    // ------------------------------------

    socket.on("find_match", () => {

        const alreadyWaiting =
            matchmakingQueue.some(
                (player) =>
                    player.uid === socket.user.uid
            );

        if (alreadyWaiting) return;

        const opponentIndex =
            matchmakingQueue.findIndex(
                (player) =>
                    player.uid !== socket.user.uid
            );

        // No opponent available
        if (opponentIndex === -1) {

            matchmakingQueue.push({
                uid: socket.user.uid,
                name: socket.user.name,
                socketId: socket.id
            });

            socket.emit("waiting_for_opponent", {
                message: "Waiting for another player..."
            });

            return;
        }

        // Opponent found
        const opponent =
            matchmakingQueue.splice(
                opponentIndex,
                1
            )[0];

        const roomId = randomUUID();

        const currentPlayer = {
            uid: socket.user.uid,
            name: socket.user.name,
            socketId: socket.id
        };

        const opponentSocket =
            io.sockets.sockets.get(
                opponent.socketId
            );

        if (
            !opponentSocket ||
            !opponentSocket.connected
        ) {

            matchmakingQueue.push(currentPlayer);

            socket.emit("waiting_for_opponent", {
                message: "Waiting for another player..."
            });

            return;
        }

        // Join game room
        socket.join(roomId);
        opponentSocket.join(roomId);

        const matchData = {
            roomId: roomId,

            players: [
                {
                    uid: opponent.uid,
                    name: opponent.name
                },
                {
                    uid: currentPlayer.uid,
                    name: currentPlayer.name
                }
            ]
        };

        // Player at index 0 starts as Player 1 (White).
        activeRooms.set(roomId, {
            roomId,
            player1Uid: opponent.uid,
            player2Uid: currentPlayer.uid,
            activeUid: opponent.uid,
            sequence: 0,
            pendingShot: null
        });
        socket.data.roomId = roomId;
        opponentSocket.data.roomId = roomId;


        io.to(roomId).emit(
            "match_found",
            matchData
        );

        console.log(
            "Match created:",
            roomId
        );

    });

    // ------------------------------------
    // Online carrom: accept only the active player's shot.
    socket.on("shot_started", (payload = {}) => {
        const roomId = String(payload.roomId || "");
        const room = activeRooms.get(roomId);
        const shot = payload.shot || {};
        const sequence = Number(payload.sequence);

        if (!room || !socket.rooms.has(roomId)) return;
        if (socket.user.uid !== room.activeUid) {
            socket.emit("game_error", { message: "It is not your turn." });
            return;
        }
        if (sequence !== room.sequence || room.pendingShot !== null) {
            socket.emit("game_error", { message: "Invalid or duplicate shot." });
            return;
        }

        const x = Number(shot.x);
        const angle = Number(shot.angle);
        const power = Number(shot.power);
        if (!Number.isFinite(x) || x < 175 || x > 565 ||
            !Number.isFinite(angle) || !Number.isFinite(power) ||
            power < 8 || power > 44) {
            socket.emit("game_error", { message: "Invalid shot parameters." });
            return;
        }

        room.pendingShot = { uid: socket.user.uid, sequence };
        socket.to(roomId).emit("shot_started", {
            roomId, sequence, shooterUid: socket.user.uid,
            shot: { x, angle, power }
        });
    });

    // Relay live physics frames from the player whose turn is active.
    // Frames are throttled by the Android client; only the shot owner may publish them.
    socket.on("shot_frame", (payload = {}) => {
        const roomId = String(payload.roomId || "");
        const room = activeRooms.get(roomId);
        const sequence = Number(payload.sequence);
        const frame = payload.frame;

        if (!room || !socket.rooms.has(roomId)) return;
        if (!room.pendingShot ||
            room.pendingShot.uid !== socket.user.uid ||
            room.pendingShot.sequence !== sequence ||
            sequence !== room.sequence) return;

        if (!frame || typeof frame !== "object" ||
            !Array.isArray(frame.pieces) || frame.pieces.length > 21) return;

        // Keep frames small and reject malformed coordinates/velocities.
        const valid = frame.pieces.every((piece) =>
            piece && typeof piece.id === "string" &&
            Number.isFinite(Number(piece.x)) &&
            Number.isFinite(Number(piece.y)) &&
            Number.isFinite(Number(piece.vx)) &&
            Number.isFinite(Number(piece.vy))
        );
        if (!valid) return;

        socket.to(roomId).emit("shot_frame", {
            roomId,
            sequence,
            frame
        });
    });

    socket.on("shot_result", (payload = {}) => {
        const roomId = String(payload.roomId || "");
        const room = activeRooms.get(roomId);
        const sequence = Number(payload.sequence);
        const snapshot = payload.snapshot;
        const nextTurn = String(payload.nextTurn || "");
        const nextTurnUid = nextTurn === "PLAYER_1"
            ? room?.player1Uid
            : nextTurn === "PLAYER_2"
                ? room?.player2Uid
                : "";

        if (!room || !socket.rooms.has(roomId)) return;
        if (!room.pendingShot ||
            room.pendingShot.uid !== socket.user.uid ||
            room.pendingShot.sequence !== sequence ||
            sequence !== room.sequence) return;

        if (!snapshot || typeof snapshot !== "object" ||
            !Array.isArray(snapshot.pieces) || snapshot.pieces.length > 20 ||
            ![room.player1Uid, room.player2Uid].includes(nextTurnUid) ||
            snapshot.currentTurn !== nextTurn) {
            socket.emit("game_error", { message: "Invalid game result." });
            return;
        }

        room.activeUid = nextTurnUid;
        room.sequence += 1;
        room.pendingShot = null;
        io.to(roomId).emit("shot_result", { roomId, sequence, snapshot });
    });

    socket.on("leave_game", () => {
        const roomId = socket.data.roomId;
        if (!roomId) return;
        socket.to(roomId).emit("opponent_disconnected", {
            message: "Your opponent left the match."
        });
        socket.leave(roomId);
        activeRooms.delete(roomId);
        socket.data.roomId = null;
    });

    // Cancel Matchmaking
    // ------------------------------------

    socket.on("cancel_match", () => {
        const index = matchmakingQueue.findIndex(
            (player) => player.socketId === socket.id
        );
        if (index !== -1) matchmakingQueue.splice(index, 1);

        const roomId = socket.data.roomId;
        if (roomId) {
            socket.to(roomId).emit("opponent_disconnected", {
                message: "Your opponent left the match."
            });
            socket.leave(roomId);
            activeRooms.delete(roomId);
            socket.data.roomId = null;
        }
        socket.emit("match_cancelled");
    });

    // Disconnect
    // ------------------------------------

    socket.on("disconnect", () => {

        const index =
            matchmakingQueue.findIndex(
                (player) =>
                    player.socketId === socket.id
            );

        if (index !== -1) {
            matchmakingQueue.splice(index, 1);
        }

        const roomId = socket.data.roomId;
        if (roomId) {
            socket.to(roomId).emit("opponent_disconnected", {
                message: "Your opponent disconnected."
            });
            activeRooms.delete(roomId);
        }

        console.log(
            "Player disconnected:",
            socket.user.uid
        );

    });

});

// ========================================
// Start Server
// ========================================

const PORT = process.env.PORT || 3000;

server.listen(PORT, "0.0.0.0", () => {

    console.log(
        `Carrom Master Easy server running on port ${PORT}`
    );

});
