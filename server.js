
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
    // Cancel Matchmaking
    // ------------------------------------

    socket.on("cancel_match", () => {

        const index =
            matchmakingQueue.findIndex(
                (player) =>
                    player.socketId === socket.id
            );

        if (index !== -1) {
            matchmakingQueue.splice(index, 1);
        }

        socket.emit("match_cancelled");

    });

    // ------------------------------------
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
