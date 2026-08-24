const cluster = require("cluster");
const os = require("os");
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const multer = require("multer");
const path = require("path");
const fs = require("fs");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const EventEmitter = require("events");

// ==========================================================
// CONFIGURATION
// ==========================================================

const PORT = 3000;
const JWT_SECRET = "file-sharing-platform-secret";

const CPU_COUNT =
    Math.min(
        2,
        os.cpus().length
    );

// ==========================================================
// CLUSTER - LOAD BALANCING
// ==========================================================

if (cluster.isPrimary) {

    console.log(
        `Primary server ${process.pid} started`
    );

    console.log(
        `Starting ${CPU_COUNT} worker servers...`
    );

    for (let i = 0; i < CPU_COUNT; i++) {

        cluster.fork();

    }

    cluster.on(
        "exit",
        (worker) => {

            console.log(
                `Worker ${worker.process.pid} stopped`
            );

            console.log(
                "Starting replacement worker..."
            );

            cluster.fork();

        }
    );

    console.log(
        `Load balancing enabled on http://localhost:${PORT}`
    );

    return;
}

// ==========================================================
// WORKER SERVER
// ==========================================================

const app = express();

const server =
    http.createServer(app);

const io =
    new Server(server);

const eventBus =
    new EventEmitter();

const workerId =
    cluster.worker.id;

const workerPid =
    process.pid;

const serverStartTime =
    Date.now();


// ==========================================================
// PERFORMANCE VARIABLES
// ==========================================================

let totalUploads = 0;
let totalDownloads = 0;
let totalShares = 0;
let totalModifications = 0;

let activeConnections = 0;

let totalUploadBytes = 0;
let totalDownloadBytes = 0;

let lastUploadTime = 0;
let lastDownloadTime = 0;


// ==========================================================
// DIRECTORIES
// ==========================================================

const uploadsFolder =
    path.join(
        __dirname,
        "uploads"
    );

const chunksFolder =
    path.join(
        __dirname,
        "chunks"
    );

const publicFolder =
    path.join(
        __dirname,
        "public"
    );


if (!fs.existsSync(uploadsFolder)) {

    fs.mkdirSync(
        uploadsFolder,
        {
            recursive: true
        }
    );

}


if (!fs.existsSync(chunksFolder)) {

    fs.mkdirSync(
        chunksFolder,
        {
            recursive: true
        }
    );

}


// ==========================================================
// JSON FILES
// ==========================================================

const usersFile =
    path.join(
        __dirname,
        "users.json"
    );

const filesFile =
    path.join(
        __dirname,
        "files.json"
    );


if (!fs.existsSync(usersFile)) {

    fs.writeFileSync(
        usersFile,
        "[]"
    );

}


if (!fs.existsSync(filesFile)) {

    fs.writeFileSync(
        filesFile,
        "[]"
    );

}


// ==========================================================
// EXPRESS
// ==========================================================

app.use(
    express.json()
);


// ==========================================================
// EVENT-DRIVEN ARCHITECTURE
// ==========================================================

eventBus.on(
    "userRegistered",
    (username) => {

        console.log(
            `[EVENT] User registered: ${username}`
        );

        io.emit(
            "systemEvent",
            {
                type: "USER_REGISTERED",
                message:
                    `User ${username} registered`
            }
        );

    }
);


eventBus.on(
    "fileUploaded",
    (data) => {

        console.log(
            `[EVENT] File uploaded: ${data.filename}`
        );

        io.emit(
            "systemEvent",
            {
                type: "FILE_UPLOADED",
                message:
                    `File uploaded: ${data.originalName}`
            }
        );

    }
);


eventBus.on(
    "fileShared",
    (data) => {

        console.log(
            `[EVENT] File shared: ${data.filename}`
        );

        io.emit(
            "systemEvent",
            {
                type: "FILE_SHARED",
                message:
                    `File shared with ${data.username}`
            }
        );

    }
);


eventBus.on(
    "fileModified",
    (data) => {

        console.log(
            `[EVENT] File modified: ${data.filename}`
        );

        io.emit(
            "systemEvent",
            {
                type: "FILE_MODIFIED",
                message:
                    `File modified by ${data.username}`
            }
        );

    }
);


eventBus.on(
    "fileDownloaded",
    (data) => {

        console.log(
            `[EVENT] File downloaded: ${data.filename}`
        );

    }
);


eventBus.on(
    "serverStatus",
    (data) => {

        console.log(
            `[EVENT] Server status: ${data.status}`
        );

    }
);


// ==========================================================
// USERS FUNCTIONS
// ==========================================================

function getUsers() {

    try {

        const data =
            fs.readFileSync(
                usersFile,
                "utf8"
            );

        if (!data.trim()) {

            return [];

        }

        return JSON.parse(data);

    } catch (error) {

        return [];

    }

}


function saveUsers(users) {

    fs.writeFileSync(
        usersFile,
        JSON.stringify(
            users,
            null,
            2
        )
    );

}


// ==========================================================
// FILE FUNCTIONS
// ==========================================================

function getFiles() {

    try {

        const data =
            fs.readFileSync(
                filesFile,
                "utf8"
            );

        if (!data.trim()) {

            return [];

        }

        return JSON.parse(data);

    } catch (error) {

        return [];

    }

}


function saveFiles(files) {

    fs.writeFileSync(
        filesFile,
        JSON.stringify(
            files,
            null,
            2
        )
    );

}


// ==========================================================
// AUTHENTICATION
// ==========================================================

function authenticateToken(
    req,
    res,
    next
) {

    const authHeader =
        req.headers.authorization;

    if (!authHeader) {

        return res.status(401).json({
            message:
                "Login required"
        });

    }

    const token =
        authHeader.split(" ")[1];

    if (!token) {

        return res.status(401).json({
            message:
                "Invalid token"
        });

    }

    try {

        const user =
            jwt.verify(
                token,
                JWT_SECRET
            );

        req.user =
            user;

        next();

    } catch (error) {

        return res.status(403).json({
            message:
                "Invalid or expired token"
        });

    }

}


// ==========================================================
// SOCKET.IO
// ==========================================================

io.on(
    "connection",
    (socket) => {

        activeConnections++;

        console.log(
            `Client connected to worker ${workerId}`
        );

        socket.emit(
            "systemEvent",
            {
                type: "SERVER_CONNECTED",
                message:
                    `Connected to worker ${workerId}`
            }
        );


        socket.on(
            "disconnect",
            () => {

                activeConnections--;

                console.log(
                    `Client disconnected from worker ${workerId}`
                );

            }
        );

    }
);


// ==========================================================
// REGISTER
// ==========================================================

app.post(
    "/register",
    async (req, res) => {

        try {

            const username =
                String(
                    req.body.username || ""
                ).trim();

            const password =
                String(
                    req.body.password || ""
                );

            if (
                !username ||
                !password
            ) {

                return res.status(400).json({
                    message:
                        "Username and password are required"
                });

            }

            const users =
                getUsers();

            const existing =
                users.find(
                    user =>
                        user.username.toLowerCase() ===
                        username.toLowerCase()
                );

            if (existing) {

                return res.status(409).json({
                    message:
                        "Username already exists"
                });

            }

            const hashedPassword =
                await bcrypt.hash(
                    password,
                    10
                );

            users.push({

                id:
                    Date.now().toString(),

                username:
                    username,

                password:
                    hashedPassword

            });

            saveUsers(users);

            eventBus.emit(
                "userRegistered",
                username
            );

            res.status(201).json({

                message:
                    "Registration successful"

            });

        } catch (error) {

            console.error(error);

            res.status(500).json({

                message:
                    "Registration failed"

            });

        }

    }
);


// ==========================================================
// LOGIN
// ==========================================================

app.post(
    "/login",
    async (req, res) => {

        try {

            const username =
                String(
                    req.body.username || ""
                ).trim();

            const password =
                String(
                    req.body.password || ""
                );

            const users =
                getUsers();

            const user =
                users.find(
                    u =>
                        u.username.toLowerCase() ===
                        username.toLowerCase()
                );

            if (!user) {

                return res.status(401).json({
                    message:
                        "Invalid username or password"
                });

            }

            const match =
                await bcrypt.compare(
                    password,
                    user.password
                );

            if (!match) {

                return res.status(401).json({
                    message:
                        "Invalid username or password"
                });

            }

            const token =
                jwt.sign(
                    {
                        id:
                            user.id,

                        username:
                            user.username
                    },
                    JWT_SECRET,
                    {
                        expiresIn:
                            "2h"
                    }
                );

            res.json({

                message:
                    "Login successful",

                token:
                    token,

                username:
                    user.username

            });

        } catch (error) {

            console.error(error);

            res.status(500).json({
                message:
                    "Login failed"
            });

        }

    }
);


// ==========================================================
// HOME
// ==========================================================

app.get(
    "/",
    (req, res) => {

        res.sendFile(
            path.join(
                publicFolder,
                "index.html"
            )
        );

    }
);


// ==========================================================
// MULTER
// ==========================================================

const storage =
    multer.diskStorage({

        destination:
            (req, file, cb) => {

                cb(
                    null,
                    uploadsFolder
                );

            },

        filename:
            (req, file, cb) => {

                cb(
                    null,
                    Date.now() +
                    "-" +
                    file.originalname
                );

            }

    });


const upload =
    multer({
        storage
    });


// ==========================================================
// NORMAL UPLOAD
// ==========================================================

app.post(
    "/upload",
    authenticateToken,
    upload.single("file"),
    (req, res) => {

        if (!req.file) {

            return res.status(400).json({
                message:
                    "No file uploaded"
            });

        }

        const files =
            getFiles();

        files.push({

            filename:
                req.file.filename,

            originalName:
                req.file.originalname,

            owner:
                req.user.username,

            size:
                req.file.size,

            uploadedAt:
                new Date().toISOString(),

            permissions: {}

        });

        saveFiles(files);

        totalUploads++;

        totalUploadBytes +=
            req.file.size;

        eventBus.emit(
            "fileUploaded",
            {
                filename:
                    req.file.filename,

                originalName:
                    req.file.originalname
            }
        );

        res.json({

            message:
                "File uploaded successfully",

            filename:
                req.file.filename

        });

    }
);


// ==========================================================
// UPLOAD STATUS
// ==========================================================

app.get(
    "/upload-status",
    authenticateToken,
    (req, res) => {

        const originalName =
            req.query.fileName;

        if (!originalName) {

            return res.status(400).json({
                message:
                    "File name required"
            });

        }

        const safeName =
            path.basename(
                originalName
            );

        const folder =
            path.join(
                chunksFolder,
                safeName
            );

        if (!fs.existsSync(folder)) {

            return res.json({
                uploadedChunks: []
            });

        }

        const uploadedChunks =
            fs.readdirSync(folder)
                .filter(
                    name =>
                        name.startsWith(
                            "chunk-"
                        )
                )
                .map(
                    name =>
                        Number(
                            name.replace(
                                "chunk-",
                                ""
                            )
                        )
                )
                .sort(
                    (a, b) =>
                        a - b
                );

        res.json({
            uploadedChunks
        });

    }
);


// ==========================================================
// LARGE FILE CHUNK UPLOAD
// ==========================================================

app.post(
    "/upload-chunk",

    express.raw({
        type:
            "application/octet-stream",

        limit:
            "10mb"
    }),

    (req, res) => {

        const authHeader =
            req.headers.authorization;

        if (!authHeader) {

            return res.status(401).json({
                message:
                    "Login required"
            });

        }

        const token =
            authHeader.split(" ")[1];

        let currentUser;

        try {

            currentUser =
                jwt.verify(
                    token,
                    JWT_SECRET
                );

        } catch (error) {

            return res.status(403).json({
                message:
                    "Invalid token"
            });

        }

        const originalName =
            req.headers[
                "x-file-name"
            ];

        const chunkNumber =
            Number(
                req.headers[
                    "x-chunk-number"
                ]
            );

        const totalChunks =
            Number(
                req.headers[
                    "x-total-chunks"
                ]
            );

        if (
            !originalName ||
            Number.isNaN(chunkNumber) ||
            Number.isNaN(totalChunks)
        ) {

            return res.status(400).json({
                message:
                    "Invalid chunk information"
            });

        }

        const safeName =
            path.basename(
                originalName
            );

        const folder =
            path.join(
                chunksFolder,
                safeName
            );

        if (!fs.existsSync(folder)) {

            fs.mkdirSync(
                folder,
                {
                    recursive:
                        true
                }
            );

        }

        const chunkPath =
            path.join(
                folder,
                `chunk-${chunkNumber}`
            );

        if (
            !fs.existsSync(chunkPath)
        ) {

            fs.writeFileSync(
                chunkPath,
                req.body
            );

            console.log(
                `Worker ${workerId}: Received chunk ${
                    chunkNumber + 1
                }/${totalChunks}`
            );

        } else {

            console.log(
                `Chunk ${
                    chunkNumber + 1
                } already exists`
            );

        }

        const chunks =
            fs.readdirSync(folder)
                .filter(
                    name =>
                        name.startsWith(
                            "chunk-"
                        )
                );

        if (
            chunks.length !== totalChunks
        ) {

            return res.json({

                message:
                    "Chunk uploaded",

                chunk:
                    chunkNumber + 1,

                totalChunks

            });

        }

        const finalFilename =
            `${Date.now()}-${safeName}`;

        const finalPath =
            path.join(
                uploadsFolder,
                finalFilename
            );

        const writeStream =
            fs.createWriteStream(
                finalPath
            );

        let totalSize = 0;

        for (
            let i = 0;
            i < totalChunks;
            i++
        ) {

            const currentChunk =
                path.join(
                    folder,
                    `chunk-${i}`
                );

            const data =
                fs.readFileSync(
                    currentChunk
                );

            totalSize +=
                data.length;

            writeStream.write(
                data
            );

        }

        writeStream.end();

        writeStream.on(
            "finish",
            () => {

                const files =
                    getFiles();

                files.push({

                    filename:
                        finalFilename,

                    originalName:
                        safeName,

                    owner:
                        currentUser.username,

                    size:
                        totalSize,

                    uploadedAt:
                        new Date().toISOString(),

                    permissions: {}

                });

                saveFiles(files);

                fs.rmSync(
                    folder,
                    {
                        recursive:
                            true,

                        force:
                            true
                    }
                );

                totalUploads++;

                totalUploadBytes +=
                    totalSize;

                eventBus.emit(
                    "fileUploaded",
                    {
                        filename:
                            finalFilename,

                        originalName:
                            safeName
                    }
                );

                console.log(
                    `Large file completed: ${finalFilename}`
                );

                res.json({

                    message:
                        "Large file uploaded successfully",

                    filename:
                        finalFilename,

                    size:
                        totalSize

                });

            }
        );

    }
);


// ==========================================================
// MY FILES
// ==========================================================

app.get(
    "/my-files",
    authenticateToken,
    (req, res) => {

        const username =
            req.user.username;

        const files =
            getFiles();

        const accessible =
            files.filter(
                file => {

                    if (
                        file.owner ===
                        username
                    ) {

                        return true;

                    }

                    return Boolean(
                        file.permissions &&
                        file.permissions[
                            username
                        ]
                    );

                }
            );

        res.json(
            accessible
        );

    }
);


// ==========================================================
// SHARE FILE
// ==========================================================

app.post(
    "/share-file",
    authenticateToken,
    (req, res) => {

        const filename =
            String(
                req.body.filename || ""
            ).trim();

        const username =
            String(
                req.body.username || ""
            ).trim();

        const role =
            req.body.role;

        if (
            !filename ||
            !username ||
            !role
        ) {

            return res.status(400).json({
                message:
                    "All fields are required"
            });

        }

        if (
            role !== "viewer" &&
            role !== "editor"
        ) {

            return res.status(400).json({
                message:
                    "Invalid permission"
            });

        }

        const files =
            getFiles();

        const file =
            files.find(
                f =>
                    f.filename ===
                    filename
            );

        if (!file) {

            return res.status(404).json({
                message:
                    "File not found"
            });

        }

        if (
            file.owner !==
            req.user.username
        ) {

            return res.status(403).json({
                message:
                    "Only owner can share file"
            });

        }

        const users =
            getUsers();

        const target =
            users.find(
                u =>
                    u.username.toLowerCase() ===
                    username.toLowerCase()
            );

        if (!target) {

            return res.status(404).json({
                message:
                    "User does not exist"
            });

        }

        if (!file.permissions) {

            file.permissions = {};

        }

        file.permissions[
            target.username
        ] = role;

        saveFiles(files);

        totalShares++;

        eventBus.emit(
            "fileShared",
            {
                filename:
                    filename,

                username:
                    target.username
            }
        );

        res.json({

            message:
                `File shared with ${target.username} as ${role}`

        });

    }
);


// ==========================================================
// DOWNLOAD
// ==========================================================

app.get(
    "/download/:filename",
    authenticateToken,
    (req, res) => {

        const filename =
            path.basename(
                req.params.filename
            );

        const files =
            getFiles();

        const file =
            files.find(
                f =>
                    f.filename ===
                    filename
            );

        if (!file) {

            return res.status(404).json({
                message:
                    "File not found"
            });

        }

        const username =
            req.user.username;

        const role =
            file.permissions &&
            file.permissions[
                username
            ];

        const allowed =
            file.owner === username ||
            role === "viewer" ||
            role === "editor";

        if (!allowed) {

            return res.status(403).json({
                message:
                    "Access denied"
            });

        }

        const filePath =
            path.join(
                uploadsFolder,
                file.filename
            );

        if (!fs.existsSync(filePath)) {

            return res.status(404).json({
                message:
                    "Physical file not found"
            });

        }

        totalDownloads++;

        totalDownloadBytes +=
            file.size || 0;

        eventBus.emit(
            "fileDownloaded",
            {
                filename:
                    filename
            }
        );

        res.download(
            filePath,
            file.originalName
        );

    }
);


// ==========================================================
// MODIFY FILE
// ==========================================================

app.put(
    "/modify-file/:filename",
    authenticateToken,
    upload.single("file"),
    (req, res) => {

        const filename =
            path.basename(
                req.params.filename
            );

        const files =
            getFiles();

        const file =
            files.find(
                f =>
                    f.filename ===
                    filename
            );

        if (!file) {

            if (req.file) {

                fs.unlinkSync(
                    req.file.path
                );

            }

            return res.status(404).json({
                message:
                    "File not found"
            });

        }

        const username =
            req.user.username;

        const role =
            file.permissions &&
            file.permissions[
                username
            ];

        const allowed =
            file.owner === username ||
            role === "editor";

        if (!allowed) {

            if (req.file) {

                fs.unlinkSync(
                    req.file.path
                );

            }

            return res.status(403).json({
                message:
                    "Only owner or editor can modify"
            });

        }

        if (!req.file) {

            return res.status(400).json({
                message:
                    "Select replacement file"
            });

        }

        const oldPath =
            path.join(
                uploadsFolder,
                file.filename
            );

        if (
            fs.existsSync(oldPath)
        ) {

            fs.unlinkSync(
                oldPath
            );

        }

        fs.renameSync(
            req.file.path,
            oldPath
        );

        file.size =
            req.file.size;

        file.uploadedAt =
            new Date().toISOString();

        saveFiles(files);

        totalModifications++;

        eventBus.emit(
            "fileModified",
            {
                filename:
                    filename,

                username:
                    username
            }
        );

        res.json({

            message:
                "File modified successfully",

            modifiedBy:
                username

        });

    }
);


// ==========================================================
// STATUS / AVAILABILITY / PERFORMANCE
// ==========================================================

app.get(
    "/status",
    authenticateToken,
    (req, res) => {

        const files =
            getFiles();

        let totalStorage = 0;

        files.forEach(
            file => {

                totalStorage +=
                    Number(
                        file.size || 0
                    );

            }
        );

        const uptime =
            Math.floor(
                (
                    Date.now() -
                    serverStartTime
                ) / 1000
            );

        let uploadSpeed = 0;

        if (
            lastUploadTime > 0
        ) {

            uploadSpeed =
                (
                    totalUploadBytes /
                    1024 /
                    1024 /
                    lastUploadTime
                ).toFixed(2);

        }

        res.json({

            server:
                "ONLINE",

            serverType:
                "Node.js Cluster Worker",

            workerId:
                workerId,

            processId:
                workerPid,

            architecture:
                "Event-Driven",

            loadBalancing:
                "Node.js Cluster",

            uptimeSeconds:
                uptime,

            activeConnections:
                activeConnections,

            totalFiles:
                files.length,

            totalStorageBytes:
                totalStorage,

            totalUploads:
                totalUploads,

            totalDownloads:
                totalDownloads,

            totalShares:
                totalShares,

            totalModifications:
                totalModifications,

            totalUploadBytes:
                totalUploadBytes,

            totalDownloadBytes:
                totalDownloadBytes,

            uploadSpeedMBps:
                uploadSpeed

        });

    }
);


// ==========================================================
// SERVER FAILURE / HEALTH CHECK
// ==========================================================

app.get(
    "/health",
    (req, res) => {

        eventBus.emit(
            "serverStatus",
            {
                status:
                    "ONLINE"
            }
        );

        res.json({

            status:
                "ONLINE",

            worker:
                workerId,

            pid:
                workerPid,

            time:
                new Date().toISOString()

        });

    }
);


// ==========================================================
// SERVER START
// ==========================================================

server.listen(
    PORT,
    () => {

        console.log(
            `Worker ${workerId} running on http://localhost:${PORT}`
        );

        console.log(
            `PID: ${workerPid}`
        );

        console.log(
            "Event-driven architecture enabled"
        );

        console.log(
            "Load balancing enabled"
        );

    }
);